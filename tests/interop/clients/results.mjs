import fs from "node:fs";
import path from "node:path";
import { INTEROP_DIR } from "./clients.mjs";

export const RESULTS_PATH = path.join(INTEROP_DIR, ".tmp", "clients-results.json");

export function createRecorder() {
  const records = [];
  const failures = [];

  function addRecord(record) {
    records.push(record);
    if (!record.ok) failures.push(record);
  }

  function addFailure(meta, error) {
    const record = {
      scenario: meta.scenario,
      client: meta.client,
      clientName: meta.clientName,
      clientVersion: meta.clientVersion,
      test: meta.test,
      path: meta.path ?? "",
      transport: meta.transport ?? "",
      ok: false,
      durationMs: 0,
      error: error?.message ?? String(error),
    };
    addRecord(record);
    const location = `${record.path || "-"}/${record.transport || "-"}`;
    process.stderr.write(
      `FAIL scenario=${record.scenario} client=${record.client} version=${record.clientVersion} ` +
        `path/transport=${location} test=${record.test}: ${record.error}\n`,
    );
  }

  async function test(meta, fn) {
    const startedAt = Date.now();
    try {
      const detail = await fn();
      addRecord({
        scenario: meta.scenario,
        client: meta.client,
        clientName: meta.clientName,
        clientVersion: meta.clientVersion,
        test: meta.test,
        path: meta.path ?? "",
        transport: meta.transport ?? "",
        ok: true,
        durationMs: Date.now() - startedAt,
        detail: detail ?? null,
      });
    } catch (error) {
      const record = {
        scenario: meta.scenario,
        client: meta.client,
        clientName: meta.clientName,
        clientVersion: meta.clientVersion,
        test: meta.test,
        path: meta.path ?? "",
        transport: meta.transport ?? "",
        ok: false,
        durationMs: Date.now() - startedAt,
        error: error?.message ?? String(error),
      };
      addRecord(record);
      const location = `${record.path || "-"}/${record.transport || "-"}`;
      process.stderr.write(
        `FAIL scenario=${record.scenario} client=${record.client} version=${record.clientVersion} ` +
          `path/transport=${location} test=${record.test}: ${record.error}\n`,
      );
    }
  }

  return { records, failures, addFailure, test };
}

export function buildResults({
  records,
  failures,
  scenarioOrder,
  cleanup,
  clients = [],
  extra = {},
  worktree,
  okOverride,
}) {
  const scenarios = {};
  const coverageSets = {};
  for (const record of records) {
    if (!scenarios[record.scenario]) scenarios[record.scenario] = {};
    if (!scenarios[record.scenario][record.client]) scenarios[record.scenario][record.client] = [];
    scenarios[record.scenario][record.client].push({
      test: record.test,
      path: record.path,
      transport: record.transport,
      ok: record.ok,
      durationMs: record.durationMs,
      ...(record.error ? { error: record.error } : {}),
      ...(record.detail !== undefined && record.detail !== null ? { detail: record.detail } : {}),
    });
    if (!coverageSets[record.client]) coverageSets[record.client] = new Set();
    coverageSets[record.client].add(record.scenario);
  }
  const coverage = Object.fromEntries(
    Object.entries(coverageSets)
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([client, scenarioNames]) => [client, [...scenarioNames].sort()]),
  );
  const pinnedLabels = new Set(clients.map((client) => `${client.name}@${client.version}`));
  const auxiliarySubjects = Object.keys(coverage).filter((label) => !pinnedLabels.has(label));
  const passed = records.filter((record) => record.ok).length;
  const failed = records.length - passed;
  return {
    ok: failed === 0 && okOverride !== false,
    generator: "tests/interop/clients/run-all.mjs",
    node: process.version,
    worktree,
    fixture: {
      path: "tests/interop/fixtures/node-behavior.json",
      asserted: [
        "engineIo.maxPayloadBoundaries.live",
        "engineIo.maxPayloadBoundaries.values (262144/1e8/104857600/Infinity)",
        "engineIo.openHandshake.values",
      ],
    },
    clients,
    scenarioOrder,
    coverage,
    scenarios,
    summary: {
      scenarios: new Set(records.map((record) => record.scenario)).size,
      clientVersions: pinnedLabels.size,
      auxiliarySubjects: auxiliarySubjects.length,
      tests: records.length,
      passed,
      failed,
      failures: failures.map((record) => ({
        scenario: record.scenario,
        client: record.client,
        clientVersion: record.clientVersion,
        path: record.path,
        transport: record.transport,
        test: record.test,
        error: record.error,
      })),
    },
    cleanup: cleanup ?? null,
    ...extra,
  };
}

export function writeResults(result) {
  fs.mkdirSync(path.dirname(RESULTS_PATH), { recursive: true });
  fs.writeFileSync(RESULTS_PATH, `${JSON.stringify(result, null, 2)}\n`, "utf8");
}
