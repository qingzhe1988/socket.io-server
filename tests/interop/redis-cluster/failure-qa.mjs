#!/usr/bin/env node
import { spawn } from "node:child_process";
import { readFileSync, writeFileSync } from "node:fs";
import net from "node:net";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import process from "node:process";
import {
  INTEROP_DIR,
  RedisAdmin,
  RESULTS_FILE,
  assertRedisReachable,
  getRedisConfig,
  tailText,
} from "./runtime.mjs";

const here = dirname(fileURLToPath(import.meta.url));
const runAllPath = join(here, "run-all.mjs");
const QA_RESULTS_FILE = join(INTEROP_DIR, ".tmp", "redis-cluster-failure-qa.json");
const FAULT_RESULTS_FILE = join(INTEROP_DIR, ".tmp", "redis-cluster-fault-results.json");

function getClosedPort() {
  return new Promise((resolve, reject) => {
    const server = net.createServer();
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const port = server.address().port;
      server.close((error) => {
        if (error) {
          reject(error);
        } else {
          resolve(port);
        }
      });
    });
  });
}

function runHarness(env, timeoutMs) {
  return new Promise((resolve) => {
    const child = spawn(process.execPath, [runAllPath], {
      cwd: INTEROP_DIR,
      env: { ...process.env, ...env },
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    let timedOut = false;
    let forceKillTimer = null;
    const timer = setTimeout(() => {
      timedOut = true;
      try {
        child.kill("SIGTERM");
      } catch {
        // ignore
      }
      forceKillTimer = setTimeout(() => {
        try {
          child.kill("SIGKILL");
        } catch {
          // ignore
        }
      }, 2000);
    }, timeoutMs);
    child.stdout.on("data", (chunk) => {
      stdout = tailText(stdout, chunk.toString());
    });
    child.stderr.on("data", (chunk) => {
      stderr = tailText(stderr, chunk.toString());
    });
    child.once("exit", (code, signal) => {
      clearTimeout(timer);
      if (forceKillTimer) {
        clearTimeout(forceKillTimer);
      }
      resolve({ code, signal, timedOut, stdout, stderr });
    });
    child.once("error", (error) => {
      clearTimeout(timer);
      if (forceKillTimer) {
        clearTimeout(forceKillTimer);
      }
      resolve({ code: null, signal: null, timedOut, stdout, stderr: stderr + String(error) });
    });
  });
}

function pidAlive(pid) {
  if (!pid) {
    return false;
  }
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return error.code === "EPERM";
  }
}

function readResults() {
  return JSON.parse(readFileSync(RESULTS_FILE, "utf8"));
}

async function main() {
  const startedAt = Date.now();
  const qa = {
    todo: 29,
    startedAt: new Date(startedAt).toISOString(),
    redisDown: null,
    peerStopResponding: null,
    cleanupVerification: null,
  };
  let failed = null;
  const require = (condition, message) => {
    if (!condition) {
      throw new Error(message);
    }
  };

  try {
    // Fault A: Redis unreachable (no server listening on the chosen port).
    const closedPort = await getClosedPort();
    const redisDownRun = await runHarness(
      {
        SOCKETIO_TEST_REDIS_HOST: "127.0.0.1",
        SOCKETIO_TEST_REDIS_PORT: String(closedPort),
        SOCKETIO_REDIS_CLUSTER_FAULT: "",
        SOCKETIO_REDIS_CLUSTER_KEEP_GOING: "",
      },
      20000,
    );
    const redisDownOutput = `${redisDownRun.stdout}\n${redisDownRun.stderr}`;
    require(!redisDownRun.timedOut, `redis-down run timed out instead of failing fast: ${redisDownOutput}`);
    require(redisDownRun.code !== 0, `redis-down run unexpectedly exited 0: ${redisDownOutput}`);
    require(/Redis is not reachable/i.test(redisDownOutput), `redis-down output missing clear error: ${redisDownOutput}`);
    require(redisDownOutput.includes("redis-up.sh"), "redis-down output missing redis-up.sh remediation hint");
    const redisDownResults = readResults();
    require(Boolean(redisDownResults.error), "redis-down results missing error field");
    require(/Redis is not reachable/i.test(redisDownResults.error), `unexpected redis-down error: ${redisDownResults.error}`);
    require(
      (redisDownResults.cleanup?.processes || []).length === 0,
      `redis-down should not spawn child processes: ${JSON.stringify(redisDownResults.cleanup)}`,
    );
    qa.redisDown = {
      port: closedPort,
      exitCode: redisDownRun.code,
      timedOut: redisDownRun.timedOut,
      error: redisDownResults.error,
      cleanup: redisDownResults.cleanup,
      outputTail: redisDownOutput.slice(-1500),
      ok: true,
    };

    // Fault B: a real cluster cell with a peer frozen (stopped responding).
    const redis = getRedisConfig();
    await assertRedisReachable(redis);
    const peerFaultRun = await runHarness(
      {
        SOCKETIO_REDIS_CLUSTER_FAULT: "peer-stop-responding",
        SOCKETIO_REDIS_CLUSTER_REQUESTS_TIMEOUT: "600",
        SOCKETIO_REDIS_CLUSTER_KEEP_GOING: "",
      },
      40000,
    );
    const peerFaultOutput = `${peerFaultRun.stdout}\n${peerFaultRun.stderr}`;
    require(!peerFaultRun.timedOut, `peer-stop-responding run timed out instead of failing bounded: ${peerFaultOutput}`);
    require(peerFaultRun.code !== 0, `peer-stop-responding run unexpectedly exited 0: ${peerFaultOutput}`);
    require(
      /peer_stop_responding_timeout|peer-stop-responding/i.test(peerFaultOutput),
      `peer-stop-responding output missing fault/timeout diagnostics: ${peerFaultOutput}`,
    );
    const peerFaultResults = readResults();
    writeFileSync(FAULT_RESULTS_FILE, JSON.stringify(peerFaultResults, null, 2) + "\n");
    const matrixResult = (peerFaultResults.scenarios || []).find((scenario) => scenario.name === "matrix");
    require(Boolean(matrixResult), "peer-stop-responding results missing matrix scenario");
    require(matrixResult.ok === false, "peer-stop-responding matrix scenario should fail");
    const failedCheck = (matrixResult.checks || []).find((check) => !check.ok);
    require(Boolean(failedCheck), "peer-stop-responding matrix scenario missing failed check");
    require(
      /peer_stop_responding_timeout|timed out|timeout/i.test(`${failedCheck.name} ${failedCheck.error}`),
      `failed check does not describe timeout: ${JSON.stringify(failedCheck)}`,
    );
    require(peerFaultResults.cleanup?.allExited === true, "peer-stop-responding cleanup.allExited is not true");
    require(
      (peerFaultResults.cleanup?.activePids || []).length === 0,
      `peer-stop-responding left active pids: ${JSON.stringify(peerFaultResults.cleanup?.activePids)}`,
    );
    require(peerFaultResults.cleanup?.tempDirRemoved === true, "peer-stop-responding temp dir was not removed");
    const processes = peerFaultResults.cleanup?.processes || [];
    require(processes.length >= 2, `expected spawned processes in cleanup report, got ${JSON.stringify(processes)}`);
    for (const entry of processes) {
      require(entry.exited === true, `spawned process did not exit: ${JSON.stringify(entry)}`);
      require(!pidAlive(entry.pid), `spawned process pid ${entry.pid} is still alive (${entry.name})`);
    }
    const frozenPeer = processes.find((entry) => entry.name.startsWith("node-peer:"));
    require(Boolean(frozenPeer), "cleanup report missing node-peer process");
    require(frozenPeer.signal === "SIGKILL", `frozen peer should be SIGKILLed, got ${JSON.stringify(frozenPeer)}`);

    const admin = await new RedisAdmin(redis).connect();
    try {
      const requestChannel = "socket.io-request#/#";
      const numSub = await admin.numSub(requestChannel);
      const channels = await admin.channels("socket.io*");
      const numPat = await admin.numPat();
      require(numSub === 0, `Redis request channel still has ${numSub} subscribers after fault cleanup`);
      require(channels.length === 0, `Redis channels left behind after fault cleanup: ${JSON.stringify(channels)}`);
      require(numPat === 0, `Redis patterns left behind after fault cleanup: numpat=${numPat}`);
      qa.cleanupVerification = { numSub, channels, numPat, ok: true };
    } finally {
      await admin.close();
    }

    qa.peerStopResponding = {
      exitCode: peerFaultRun.code,
      timedOut: peerFaultRun.timedOut,
      failedCheck,
      cleanup: peerFaultResults.cleanup,
      resultsCopy: FAULT_RESULTS_FILE,
      outputTail: peerFaultOutput.slice(-1800),
      ok: true,
    };
  } catch (error) {
    failed = error?.message || String(error);
    console.error(`failure-qa: FAILED: ${failed}`);
  }

  qa.finishedAt = new Date().toISOString();
  qa.durationMs = Date.now() - startedAt;
  qa.ok = failed === null;
  if (failed) {
    qa.error = failed;
  }
  writeFileSync(QA_RESULTS_FILE, JSON.stringify(qa, null, 2) + "\n");
  console.log(`failure-qa: ${qa.ok ? "PASS" : "FAIL"} (${qa.durationMs}ms)`);
  console.log(`failure-qa results: ${QA_RESULTS_FILE}`);
  process.exitCode = qa.ok ? 0 : 1;
}

main().catch((error) => {
  console.error(`failure-qa: unexpected failure: ${error?.stack || error}`);
  process.exitCode = 1;
});
