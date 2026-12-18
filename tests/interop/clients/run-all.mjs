#!/usr/bin/env node
import { loadClients, loadFixture } from "./clients.mjs";
import { TestHost, REPO_ROOT, ensureDotnetPrereq, stopAllTestHosts } from "./testhost.mjs";
import { closeAllActiveSockets } from "./helpers.mjs";
import { RESULTS_PATH, buildResults, createRecorder, writeResults } from "./results.mjs";
import { run as runTransports } from "./scenario-transports.mjs";
import { run as runRouter } from "./scenario-router.mjs";
import { run as runGatewayDevice } from "./scenario-gateway-device.mjs";
import { run as runGatewayApi } from "./scenario-gateway-api.mjs";
import { run as runRegistry } from "./scenario-registry.mjs";
import { run as runRpc } from "./scenario-rpc.mjs";
import { run as runTerminal } from "./scenario-terminal.mjs";
import { run as runTunnel } from "./scenario-tunnel.mjs";
import { run as runProtocol } from "./scenario-protocol.mjs";
import { run as runEngineIo } from "./scenario-engineio.mjs";
import { run as runBoundary } from "./scenario-boundary.mjs";

const SCENARIOS = [
  ["transports", runTransports],
  ["router", runRouter],
  ["gateway-device", runGatewayDevice],
  ["gateway-api", runGatewayApi],
  ["registry", runRegistry],
  ["rpc", runRpc],
  ["terminal", runTerminal],
  ["tunnel", runTunnel],
  ["protocol", runProtocol],
  ["engineio", runEngineIo],
  ["boundary", runBoundary],
];

const scenarioOrder = [];
const recorder = createRecorder();
let cleanupState = null;
let cleanupPromise = null;
let clientManifest = [];

function recordFailure(meta, error) {
  recorder.addFailure(meta, error);
}

async function cleanupAll() {
  if (cleanupState) return cleanupState;
  if (!cleanupPromise) {
    cleanupPromise = (async () => {
      const sockets = await closeAllActiveSockets();
      const testHosts = await stopAllTestHosts();
      cleanupState = { sockets, testHosts };
      return cleanupState;
    })();
  }
  return cleanupPromise;
}

function currentResults(extra = {}) {
  return buildResults({
    records: recorder.records,
    failures: recorder.failures,
    scenarioOrder,
    cleanup: cleanupState,
    clients: clientManifest,
    extra,
    worktree: REPO_ROOT,
  });
}

function manifestFor(clientsData) {
  return [
    ...clientsData.socketClients.map((client) => ({
      name: client.name,
      version: client.version,
      alias: client.alias,
      reference: client.reference,
    })),
    ...clientsData.engineClients.map((client) => ({
      name: client.name,
      version: client.version,
      alias: client.alias,
      reference: client.reference,
    })),
  ];
}

function checkCleanup(cleanup) {
  for (const stop of cleanup.testHosts) {
    const clean =
      stop.hostExited === true &&
      stop.exitCode === 0 &&
      stop.forcedKill === false &&
      stop.portClosed === true &&
      stop.readyFileRemoved === true;
    if (!clean) {
      recordFailure(
        {
          scenario: "cleanup",
          client: `testhost:${stop.mode}`,
          clientName: "testhost",
          clientVersion: stop.mode,
          test: "clean-stop-and-port-release",
          path: "",
          transport: "",
        },
        new Error(`TestHost cleanup not clean: ${JSON.stringify(stop)}`),
      );
    }
  }
  if (cleanup.sockets.remaining !== 0) {
    recordFailure(
      {
        scenario: "cleanup",
        client: "sockets",
        clientName: "sockets",
        clientVersion: "-",
        test: "all-client-sockets-closed",
        path: "",
        transport: "",
      },
      new Error(`Client sockets still active after cleanup: ${cleanup.sockets.remaining}`),
    );
  }
}

async function startHosts() {
  const hosts = {};
  try {
    for (const [key, mode] of [
      ["all", "all"],
      ["terminal", "terminal"],
      ["electric", "electric"],
    ]) {
      const host = await TestHost.start(mode);
      const health = await host.getJson("/health");
      if (health.status !== "ok" || health.mode !== mode) {
        throw new Error(`TestHost ${mode} health check failed: ${JSON.stringify(health)}`);
      }
      hosts[key] = host;
    }
    return hosts;
  } catch (error) {
    await cleanupAll();
    throw error;
  }
}

async function main() {
  ensureDotnetPrereq();
  const clientsData = await loadClients();
  const fixture = loadFixture();
  clientManifest = manifestFor(clientsData);
  const hosts = await startHosts();
  const context = {
    clients: clientsData.socketClients,
    reference: clientsData.referenceClient,
    engineClient: clientsData.engineClient,
    fixture,
    hosts,
    test: recorder.test,
  };

  for (const [name, run] of SCENARIOS) {
    scenarioOrder.push(name);
    try {
      await run(context);
    } catch (error) {
      recordFailure(
        {
          scenario: name,
          client: "scenario",
          clientName: "scenario",
          clientVersion: "-",
          test: "scenario-fatal",
          path: "",
          transport: "",
        },
        error,
      );
    }
  }

  const cleanup = await cleanupAll();
  checkCleanup(cleanup);
  const results = currentResults();
  writeResults(results);
  process.stdout.write(
    `${JSON.stringify(
      {
        ok: results.ok,
        results: RESULTS_PATH,
        scenarios: results.summary.scenarios,
        clientVersions: results.summary.clientVersions,
        auxiliarySubjects: results.summary.auxiliarySubjects,
        tests: results.summary.tests,
        passed: results.summary.passed,
        failed: results.summary.failed,
        cleanup: results.cleanup,
      },
      null,
      2,
    )}\n`,
  );
  if (!results.ok) process.exitCode = 1;
}

let signalHandled = false;
for (const [signal, code] of [
  ["SIGINT", 130],
  ["SIGTERM", 143],
]) {
  process.once(signal, async () => {
    if (signalHandled) return;
    signalHandled = true;
    process.stderr.write(`Interrupted by ${signal}; cleaning up TestHost processes and sockets.\n`);
    try {
      await cleanupAll();
    } catch (error) {
      process.stderr.write(`Cleanup error after ${signal}: ${error?.stack ?? error}\n`);
    }
    try {
      const results = currentResults({ interruptedBy: signal });
      results.ok = false;
      writeResults(results);
    } catch {
      // Best-effort results write on signal interruption.
    }
    process.exit(code);
  });
}

main().catch(async (error) => {
  process.stderr.write(`ERROR: ${error?.stack ?? error}\n`);
  try {
    await cleanupAll();
  } catch {
    // Best-effort cleanup on fatal startup error.
  }
  try {
    const results = buildResults({
      records: recorder.records,
      failures: recorder.failures,
      scenarioOrder,
      cleanup: cleanupState,
      clients: clientManifest,
      extra: { fatalError: error?.message ?? String(error) },
      worktree: REPO_ROOT,
      okOverride: false,
    });
    writeResults(results);
  } catch {
    // Best-effort results write on fatal error.
  }
  process.exit(1);
});
