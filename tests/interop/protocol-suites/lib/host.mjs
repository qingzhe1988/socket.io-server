import { spawn } from "node:child_process";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";

import { REPO_ROOT, formatHostForUrl } from "./config.mjs";
import { sleep, tail, trackChild, waitForPortReleased } from "./process-utils.mjs";

async function fetchHealth(readyUrl) {
  const healthUrl = `${readyUrl.replace(/\/$/, "")}/health`;
  let response;
  try {
    response = await fetch(healthUrl, { signal: AbortSignal.timeout(5000) });
  } catch (error) {
    throw new Error(`GET ${healthUrl} failed: ${error.message}`);
  }
  const body = await response.text();
  if (!response.ok) {
    throw new Error(`GET ${healthUrl} returned HTTP ${response.status}: ${body}`);
  }
  try {
    return JSON.parse(body);
  } catch (error) {
    throw new Error(`GET ${healthUrl} returned invalid JSON (${error.message}): ${body}`);
  }
}

export function writeHostLogs(host, suite, runDir) {
  mkdirSync(runDir, { recursive: true });
  const stdoutPath = join(runDir, `${suite.id}-testhost.stdout.log`);
  const stderrPath = join(runDir, `${suite.id}-testhost.stderr.log`);
  writeFileSync(stdoutPath, host.stdout);
  writeFileSync(stderrPath, host.stderr);
  return { stdout: stdoutPath, stderr: stderrPath };
}

export async function startTestHost(suite, config, dll, readyFile, runDir) {
  const urls = `http://${formatHostForUrl(config.host)}:${config.port}`;
  const args = [
    dll,
    "--mode",
    suite.mode,
    "--urls",
    urls,
    "--ready-file",
    readyFile,
  ];
  const child = spawn(config.dotnetBin, args, {
    cwd: REPO_ROOT,
    stdio: ["ignore", "pipe", "pipe"],
  });
  trackChild(child);

  let stdout = "";
  let stderr = "";
  let spawnError = null;
  let exitInfo = null;
  child.stdout.on("data", (chunk) => {
    stdout += chunk.toString();
  });
  child.stderr.on("data", (chunk) => {
    stderr += chunk.toString();
  });
  const exitPromise = new Promise((resolve) => {
    child.once("exit", (code, signal) => {
      exitInfo = { code, signal };
      resolve(exitInfo);
    });
    child.once("error", (error) => {
      spawnError = error;
      resolve({ code: null, signal: null, error });
    });
  });

  const host = {
    child,
    pid: child.pid ?? null,
    exitPromise,
    get exitInfo() {
      return exitInfo;
    },
    get spawnError() {
      return spawnError;
    },
    get stdout() {
      return stdout;
    },
    get stderr() {
      return stderr;
    },
    readyUrl: "",
    health: null,
  };

  const fail = async (message) => {
    if (host.child.exitCode === null && host.child.signalCode === null && !host.spawnError) {
      try {
        host.child.kill("SIGTERM");
      } catch {
        // Already exited.
      }
      const exited = await Promise.race([
        host.exitPromise.then(() => true),
        sleep(config.hostStopTimeoutMs).then(() => false),
      ]);
      if (!exited) {
        try {
          host.child.kill("SIGKILL");
        } catch {
          // Already exited.
        }
        await Promise.race([host.exitPromise, sleep(2000)]);
      }
    }
    writeHostLogs(host, suite, runDir);
    throw new Error(
      `${message} TestHost stdout: ${tail(stdout)} TestHost stderr: ${tail(stderr)}`,
    );
  };

  const deadline = Date.now() + config.readyTimeoutMs;
  let readyUrl = "";
  while (Date.now() <= deadline) {
    if (spawnError) {
      await fail(`Could not start TestHost (${config.dotnetBin}): ${spawnError.message}.`);
    }
    if (exitInfo) {
      await fail(
        `TestHost exited before becoming ready (exit ${exitInfo.code}, signal ${exitInfo.signal ?? "none"}).`,
      );
    }
    if (existsSync(readyFile)) {
      const content = readFileSync(readyFile, "utf8").trim();
      if (content) {
        let parsed;
        try {
          parsed = new URL(content);
        } catch {
          await fail(`TestHost ready file did not contain an absolute URL: '${content}'.`);
        }
        if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
          await fail(`TestHost ready URL has unsupported scheme: '${content}'.`);
        }
        readyUrl = content;
        break;
      }
    }
    await sleep(25);
  }

  if (!readyUrl) {
    await fail(`TestHost did not become ready within ${config.readyTimeoutMs}ms.`);
  }

  const readyPort = Number.parseInt(new URL(readyUrl).port, 10);
  if (readyPort !== config.port) {
    await fail(
      `TestHost bound port ${readyPort} but requested port ${config.port} (ready URL '${readyUrl}').`,
    );
  }

  let health;
  try {
    health = await fetchHealth(readyUrl);
  } catch (error) {
    await fail(`TestHost health check failed: ${error.message}`);
  }
  if (health.status !== "ok" || health.mode !== suite.mode) {
    await fail(
      `TestHost health check reported unexpected state (expected mode '${suite.mode}'): ${JSON.stringify(health)}`,
    );
  }

  host.readyUrl = readyUrl;
  host.health = health;
  return host;
}

export async function stopTestHost(host, config) {
  if (!host) {
    return { hostStarted: false };
  }
  const started = Date.now();
  const wasRunning =
    !host.spawnError && host.child.exitCode === null && host.child.signalCode === null;
  const stop = {
    hostStarted: true,
    pid: host.pid,
    wasRunning,
    sigtermSent: false,
    sigkillSent: false,
    exitCode: null,
    signal: null,
    exited: false,
  };

  if (wasRunning) {
    stop.sigtermSent = true;
    try {
      host.child.kill("SIGTERM");
    } catch {
      // Already exited.
    }
  }

  let exited = await Promise.race([
    host.exitPromise.then(() => true),
    sleep(config.hostStopTimeoutMs).then(() => false),
  ]);
  if (!exited && wasRunning) {
    stop.sigkillSent = true;
    try {
      host.child.kill("SIGKILL");
    } catch {
      // Already exited.
    }
    exited = await Promise.race([
      host.exitPromise.then(() => true),
      sleep(2000).then(() => false),
    ]);
  }

  if (host.exitInfo) {
    stop.exitCode = host.exitInfo.code;
    stop.signal = host.exitInfo.signal;
  } else {
    stop.exitCode = host.child.exitCode;
    stop.signal = host.child.signalCode;
  }
  stop.exited = exited;
  stop.stopDurationMs = Date.now() - started;

  const releaseWait = await waitForPortReleased(config.host, config.port);
  stop.portReleased = releaseWait.released;
  stop.portReleaseWaitMs = releaseWait.elapsedMs;
  return stop;
}
