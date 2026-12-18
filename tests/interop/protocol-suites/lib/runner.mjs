import { mkdirSync, writeFileSync } from "node:fs";
import { dirname } from "node:path";

import { PROVENANCE, SUITES } from "./config.mjs";
import { executeSuiteAttempt } from "./suite-attempt.mjs";

export { installSignalHandlers } from "./process-utils.mjs";

// The upstream suites assert heartbeat timeout and post-upgrade rejection with
// exact real-time sleeps/orderings (pingInterval 300 + pingTimeout 200 = 500ms).
// Under heavy host load those boundary assertions can race. A single transparent
// retry is allowed only when every failure in the attempt is one of these tests;
// all attempts are recorded in the results JSON.
const KNOWN_TIMING_SENSITIVE_TESTS = {
  eio: new Set([
    "Engine.IO protocol heartbeat HTTP long-polling closes the session upon ping timeout",
    "Engine.IO protocol heartbeat WebSocket closes the session upon ping timeout",
  ]),
  sio: new Set([
    "Engine.IO protocol heartbeat HTTP long-polling should close the session upon ping timeout",
    "Engine.IO protocol heartbeat WebSocket should close the session upon ping timeout",
    "Engine.IO protocol upgrade should ignore HTTP requests with same sid after upgrade",
    "Engine.IO protocol upgrade should ignore WebSocket connection with same sid after upgrade",
  ]),
};

function isRetryableTimingFailure(suiteKey, result) {
  if (!result || result.ok || result.error) {
    return false;
  }
  if (result.pending !== 0 || result.total !== result.expectedTests) {
    return false;
  }
  if (!result.failures || result.failures.length === 0) {
    return false;
  }
  const known = KNOWN_TIMING_SENSITIVE_TESTS[suiteKey];
  if (!known || known.size === 0) {
    return false;
  }
  return result.failures.every((failure) => known.has(failure.fullTitle));
}

function summarizeAttempt(attemptNumber, item) {
  return {
    attempt: attemptNumber,
    ok: item.ok,
    passed: item.passed,
    failed: item.failed,
    pending: item.pending,
    total: item.total,
    failures: (item.failures || []).map((failure) => ({
      fullTitle: failure.fullTitle,
      message: failure.error?.message ?? "",
    })),
    cleanup: item.cleanup,
    mocha: item.mocha
      ? { exitCode: item.mocha.exitCode, durationMs: item.mocha.durationMs }
      : null,
  };
}

export async function runSuite(suiteKey, config) {
  const first = await executeSuiteAttempt(suiteKey, config);
  if (config.suiteRetries < 1 || !isRetryableTimingFailure(suiteKey, first)) {
    return first;
  }

  console.error(
    `[${SUITES[suiteKey].id}] timing-boundary failure(s) on attempt 1 (${first.failures
      .map((failure) => failure.fullTitle)
      .join(" | ")}); retrying the suite once.`,
  );
  const second = await executeSuiteAttempt(suiteKey, config);
  second.retried = true;
  second.attempts = [summarizeAttempt(1, first), summarizeAttempt(2, second)];
  second.retryReason = `Known timing-sensitive assertion failure(s) on attempt 1: ${first.failures
    .map((failure) => failure.fullTitle)
    .join(" | ")}`;
  return second;
}

export function buildEnvelope(results, config) {
  const summary = {
    suiteCount: results.length,
    expectedTotal: results.reduce((sum, item) => sum + item.expectedTests, 0),
    total: results.reduce((sum, item) => sum + item.total, 0),
    passed: results.reduce((sum, item) => sum + item.passed, 0),
    failed: results.reduce((sum, item) => sum + item.failed, 0),
    pending: results.reduce((sum, item) => sum + item.pending, 0),
    skipped: results.reduce((sum, item) => sum + item.skipped, 0),
    ok: results.every((item) => item.ok),
  };
  return {
    schemaVersion: 1,
    kind: "socketio-protocol-suites",
    generatedAt: new Date().toISOString(),
    provenance: {
      repository: PROVENANCE.repository,
      commit: PROVENANCE.commit,
    },
    configuration: {
      host: config.host,
      port: config.port,
      suiteTargetOverride: config.targetOverride || null,
      resultsDir: config.resultsDir,
      mochaTimeoutMs: config.mochaTimeoutMs,
      suiteRetries: config.suiteRetries,
    },
    suites: results,
    skipList: results.flatMap((item) =>
      item.skipList.map((entry) => ({
        suite: item.suite,
        fullTitle: entry.fullTitle,
        reason: entry.reason,
      })),
    ),
    summary,
  };
}

export function writeResults(resultsFile, envelope) {
  mkdirSync(dirname(resultsFile), { recursive: true });
  writeFileSync(resultsFile, `${JSON.stringify(envelope, null, 2)}\n`);
}

export function printSummary(envelope, resultsFile) {
  for (const item of envelope.suites) {
    const status = item.ok ? "PASS" : "FAIL";
    console.log(
      `[${item.suite}] ${status}: passed ${item.passed}/${item.expectedTests}` +
        ` failed ${item.failed} pending ${item.pending} total ${item.total}` +
        (item.mocha ? ` duration ${item.mocha.durationMs}ms` : ""),
    );
    if (item.retried) {
      console.log(`  retried: 1 timing-boundary retry (see attempts in results JSON)`);
    }
    if (item.cleanup?.hostStarted) {
      console.log(
        `  cleanup: pid=${item.cleanup.pid} exit=${item.cleanup.exitCode}` +
          ` signal=${item.cleanup.signal ?? "none"} portReleased=${item.cleanup.portReleased}`,
      );
    }
    for (const issue of item.issues || []) {
      console.error(`  ISSUE: ${issue}`);
    }
    for (const failure of item.failures || []) {
      console.error(`  FAILED TEST: ${failure.fullTitle}`);
      const message = (failure.error?.message || "").split("\n")[0];
      if (message) {
        console.error(`    ${message}`);
      }
    }
  }
  console.log(
    `Summary: ${envelope.summary.passed}/${envelope.summary.expectedTotal} passed,` +
      ` ${envelope.summary.failed} failed, ${envelope.summary.pending} pending,` +
      ` ${envelope.summary.skipped} explicit skipped, ok=${envelope.summary.ok}`,
  );
  console.log(`Results JSON: ${resultsFile}`);
}
