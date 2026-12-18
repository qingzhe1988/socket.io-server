#!/usr/bin/env node
import { existsSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import process from "node:process";
import {
  RESULTS_FILE,
  ScenarioContext,
  assertRedisReachable,
  getRedisConfig,
  resetResultsDirectory,
  writeResults,
} from "./runtime.mjs";
import {
  createRunTempDir,
  ensureTestHostBuilt,
  getActiveChildPids,
  getProcessHistory,
  removeTempDir,
  shutdownAllChildren,
} from "./process.mjs";
import { runScenario as runMatrix } from "./matrix.mjs";
import { runScenario as runRawWire } from "./raw-wire.mjs";
import { runScenario as runChannelRouting } from "./channel-routing.mjs";
import { runScenario as runKeys } from "./keys.mjs";
import { runScenario as runKeyPrefix } from "./keyprefix.mjs";
import { runScenario as runBinary } from "./binary.mjs";
import { runScenario as runServerCount } from "./server-count.mjs";
import { runScenario as runReconnectClose } from "./reconnect-close.mjs";

const here = dirname(fileURLToPath(import.meta.url));
const scriptPath = join(here, "run-all.mjs");

const SCENARIOS = [
  { name: "matrix", run: runMatrix, needsFault: true },
  { name: "raw-wire", run: runRawWire },
  { name: "channel-routing", run: runChannelRouting },
  { name: "keys", run: runKeys },
  { name: "keyprefix", run: runKeyPrefix },
  { name: "binary", run: runBinary },
  { name: "server-count", run: runServerCount },
  { name: "reconnect-close", run: runReconnectClose },
];

function parseArgs(argv) {
  let only = null;
  for (let index = 0; index < argv.length; index++) {
    const arg = argv[index];
    if (arg === "--only") {
      only = argv[++index] || null;
    } else if (arg.startsWith("--only=")) {
      only = arg.slice("--only=".length) || null;
    } else if (arg === "--help" || arg === "-h") {
      console.log(`Usage: node ${scriptPath} [--only <scenario>]`);
      process.exit(0);
    } else {
      throw new Error(`Unknown argument '${arg}'. Use --only <scenario> or no arguments.`);
    }
  }
  return { only };
}

function summarize(scenarios, matrixSummary) {
  const checks = scenarios.flatMap((scenario) => scenario.checks || []);
  return {
    scenariosTotal: scenarios.length,
    scenariosPassed: scenarios.filter((scenario) => scenario.ok).length,
    scenariosFailed: scenarios.filter((scenario) => !scenario.ok).length,
    checksTotal: checks.length,
    checksPassed: checks.filter((check) => check.ok).length,
    checksFailed: checks.filter((check) => !check.ok).length,
    matrixCellsTotal: matrixSummary?.totalCells ?? 0,
    matrixCellsPassed: matrixSummary?.cellsPassed ?? 0,
    matrixCellsFailed: matrixSummary?.cellsFailed ?? 0,
    skipped: [],
  };
}

async function main() {
  const args = parseArgs(process.argv.slice(2));
  const fault = process.env.SOCKETIO_REDIS_CLUSTER_FAULT || null;
  let redis;
  let tmpDir = null;
  const startedAt = Date.now();
  const startedAtIso = new Date(startedAt).toISOString();
  const results = {
    meta: {
      todo: 29,
      command: `node ${scriptPath}${process.argv.slice(2).length ? " " + process.argv.slice(2).join(" ") : ""}`,
      nodeVersion: process.version,
      platform: process.platform,
      nodeVersions: ["4.6.1", "4.8.1", "4.8.4"],
      adapterVersions: ["8.1.0", "8.3.0"],
      redis: null,
      fault,
      startedAt: startedAtIso,
    },
    summary: null,
    scenarios: [],
    cleanup: null,
  };
  let exitCode = 0;
  try {
    redis = getRedisConfig();
    results.meta.redis = redis;
    await assertRedisReachable(redis);
    ensureTestHostBuilt();
    resetResultsDirectory();
    tmpDir = createRunTempDir();

    let requestsTimeout = Number(process.env.SOCKETIO_REDIS_CLUSTER_REQUESTS_TIMEOUT || 3000);
    if (!Number.isFinite(requestsTimeout) || requestsTimeout <= 0) {
      requestsTimeout = 3000;
    }
    if (fault === "peer-stop-responding" && !process.env.SOCKETIO_REDIS_CLUSTER_REQUESTS_TIMEOUT) {
      requestsTimeout = 600;
    }
    const keepGoing = process.env.SOCKETIO_REDIS_CLUSTER_KEEP_GOING === "1";

    const selected = args.only
      ? SCENARIOS.filter((scenario) => scenario.name === args.only)
      : SCENARIOS;
    if (args.only && selected.length === 0) {
      throw new Error(`Unknown scenario '${args.only}'. Known: ${SCENARIOS.map((s) => s.name).join(", ")}`);
    }

    for (const scenario of selected) {
      console.log(`\n=== scenario: ${scenario.name} ===`);
      const scenarioStarted = Date.now();
      let result;
      try {
        result = await scenario.run({
          redis,
          tmpDir,
          requestsTimeout,
          fault: scenario.needsFault ? fault : null,
        });
      } catch (error) {
        const fallback = new ScenarioContext(scenario.name);
        result = fallback.result(error);
      }
      if (!result.name) {
        result.name = scenario.name;
      }
      result.durationMs = Date.now() - scenarioStarted;
      results.scenarios.push(result);
      console.log(
        `=== scenario ${scenario.name}: ${result.ok ? "PASS" : "FAIL"} (${result.durationMs}ms)` +
          (result.ok ? "" : `: ${result.error || "see failed checks"}`) +
          " ===",
      );
      if (!result.ok && !keepGoing) {
        exitCode = 1;
        break;
      }
      if (!result.ok) {
        exitCode = 1;
      }
    }
  } catch (error) {
    exitCode = 1;
    results.error = error?.message || String(error);
    console.error(`redis-cluster: ${results.error}`);
  } finally {
    let processCleanup = [];
    try {
      processCleanup = await shutdownAllChildren({ graceMs: 2000 });
    } catch (error) {
      results.cleanupError = error?.message || String(error);
    }
    if (tmpDir) {
      removeTempDir(tmpDir);
    }
    const history = getProcessHistory();
    const activePids = getActiveChildPids();
    const tempDirRemoved = tmpDir ? !existsSync(tmpDir) : true;
    results.cleanup = {
      tempDirRemoved,
      activePids,
      allExited: history.every((entry) => entry.exited),
      processes: history,
      shutdownProcesses: processCleanup,
    };
    const matrixResult = results.scenarios.find((scenario) => scenario.name === "matrix");
    results.summary = summarize(results.scenarios, matrixResult?.matrix);
    results.meta.finishedAt = new Date().toISOString();
    results.meta.durationMs = Date.now() - startedAt;
    results.meta.resultsFile = RESULTS_FILE;
    try {
      writeResults(results);
    } catch (error) {
      console.error(`redis-cluster: failed to write results: ${error?.message || error}`);
      exitCode = 1;
    }
  }

  if (results.error) {
    console.error(`redis-cluster: FAILED: ${results.error}`);
  }
  if (results.summary) {
    console.log(
      `\nredis-cluster summary: scenarios ${results.summary.scenariosPassed}/${results.summary.scenariosTotal} passed, ` +
        `checks ${results.summary.checksPassed}/${results.summary.checksTotal} passed, ` +
        `matrix cells ${results.summary.matrixCellsPassed}/${results.summary.matrixCellsTotal} passed, ` +
        `skipped=${results.summary.skipped.length}, cleanup.allExited=${results.cleanup?.allExited}, ` +
        `tempDirRemoved=${results.cleanup?.tempDirRemoved}`,
    );
  }
  console.log(`redis-cluster results: ${RESULTS_FILE}`);
  process.exitCode = exitCode;
}

main().catch(async (error) => {
  console.error(`redis-cluster: unexpected failure: ${error?.stack || error}`);
  try {
    await shutdownAllChildren({ graceMs: 1000 });
  } catch {
    // ignore
  }
  process.exitCode = 1;
});
