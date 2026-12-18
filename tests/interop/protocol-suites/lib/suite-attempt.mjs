import { mkdirSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { SUITES, formatHostForUrl, verifyDependencies } from "./config.mjs";
import { startTestHost, stopTestHost, writeHostLogs } from "./host.mjs";
import { verifySuiteIntegrity } from "./integrity.mjs";
import { buildTestList, runMocha } from "./mocha.mjs";
import { assertPortFree } from "./process-utils.mjs";
import { ensureTestHostDll } from "./testhost-build.mjs";

export async function executeSuiteAttempt(suiteKey, config) {
  const suite = SUITES[suiteKey];
  if (!suite) {
    throw new Error(`Unknown protocol suite '${suiteKey}'.`);
  }
  const runDir = config.resultsDir;
  mkdirSync(runDir, { recursive: true });

  const result = {
    key: suiteKey,
    suite: suite.id,
    label: suite.label,
    mode: suite.mode,
    expectedTests: suite.expectedTests,
    expectedPassed: suite.expectedTests - suite.skipList.length,
    skipList: suite.skipList,
    ok: false,
    issues: [],
    passed: 0,
    failed: 0,
    pending: 0,
    skipped: 0,
    total: 0,
    tests: [],
    failures: [],
    skippedTests: [],
    artifacts: {},
    cleanup: { hostStarted: false },
  };

  let host = null;
  let readyFile = "";
  let mochaRun = null;
  let targetUrl = "";

  try {
    verifyDependencies();
    result.provenance = verifySuiteIntegrity(suiteKey);
    const dll = await ensureTestHostDll(config);
    result.configuration = {
      host: config.host,
      port: config.port,
      testHostUrl: `http://${formatHostForUrl(config.host)}:${config.port}`,
      testHostDll: dll,
      mochaTimeoutMs: config.mochaTimeoutMs,
      readyTimeoutMs: config.readyTimeoutMs,
      suiteTimeoutMs: config.suiteTimeoutMs,
      mochaVersion: "9.2.1",
      node: process.version,
    };

    await assertPortFree(config.host, config.port);

    readyFile = join(
      tmpdir(),
      `socketio-${suiteKey}-${process.pid}-${Date.now()}-${Math.random().toString(16).slice(2)}.ready`,
    );
    host = await startTestHost(suite, config, dll, readyFile, runDir);
    targetUrl = config.targetOverride || host.readyUrl;
    result.host = {
      pid: host.pid,
      readyUrl: host.readyUrl,
      health: host.health,
      targetUrl,
      targetOverride: Boolean(config.targetOverride),
    };

    mochaRun = await runMocha(suite, suiteKey, targetUrl, config, runDir);
    result.artifacts = {
      ...mochaRun.logs,
      hostStdout: join(runDir, `${suite.id}-testhost.stdout.log`),
      hostStderr: join(runDir, `${suite.id}-testhost.stderr.log`),
    };

    const mochaResult = mochaRun.mochaResult;
    const tests = buildTestList(mochaResult);
    const failures = (mochaResult.failures || []).map((test) => ({
      fullTitle: test.fullTitle || test.title || "",
      title: test.title || "",
      error: {
        message: test.err?.message ?? "",
        stack: test.err?.stack ?? null,
      },
    }));
    const pendingTests = (mochaResult.pending || []).map((test) => ({
      fullTitle: test.fullTitle || test.title || "",
      title: test.title || "",
    }));

    const skipByTitle = new Map(suite.skipList.map((entry) => [entry.fullTitle, entry]));
    const allowedPending = [];
    const unexpectedPending = [];
    for (const pendingTest of pendingTests) {
      const allowed = skipByTitle.get(pendingTest.fullTitle);
      if (allowed) {
        allowedPending.push({
          ...pendingTest,
          reason: allowed.reason,
        });
      } else {
        unexpectedPending.push(pendingTest);
      }
    }

    result.total = tests.length;
    result.passed = (mochaResult.passes || []).length;
    result.failed = failures.length;
    result.pending = pendingTests.length;
    result.skipped = allowedPending.length;
    result.skippedTests = allowedPending;
    result.tests = tests;
    result.failures = failures;
    result.mocha = {
      exitCode: mochaRun.exitCode,
      signal: mochaRun.signal,
      durationMs: mochaRun.durationMs,
      stats: mochaResult.stats ?? null,
    };

    if (mochaRun.exitCode !== 0) {
      result.issues.push(
        `Mocha exited with code ${mochaRun.exitCode}${mochaRun.signal ? ` (signal ${mochaRun.signal})` : ""}.`,
      );
    }
    if (result.failed > 0) {
      result.issues.push(
        `${result.failed} test(s) failed: ${failures.map((f) => f.fullTitle).join(" | ")}`,
      );
    }
    if (unexpectedPending.length > 0) {
      result.issues.push(
        `Unexpected pending/skipped test(s) without explicit skip entry: ${unexpectedPending.map((t) => t.fullTitle).join(" | ")}`,
      );
    }
    if (result.total !== suite.expectedTests) {
      result.issues.push(
        `Expected ${suite.expectedTests} tests but Mocha loaded ${result.total}.`,
      );
    }
    if (result.passed !== result.expectedPassed) {
      result.issues.push(
        `Expected ${result.expectedPassed} passing tests but ${result.passed} passed.`,
      );
    }
    result.ok =
      mochaRun.exitCode === 0 &&
      result.failed === 0 &&
      unexpectedPending.length === 0 &&
      result.total === suite.expectedTests &&
      result.passed === result.expectedPassed;
  } catch (error) {
    result.error = error.message;
    result.issues.push(error.message);
    result.ok = false;
  } finally {
    if (host) {
      const stop = await stopTestHost(host, config);
      result.cleanup = stop;
      result.artifacts.hostStdout = join(runDir, `${suite.id}-testhost.stdout.log`);
      result.artifacts.hostStderr = join(runDir, `${suite.id}-testhost.stderr.log`);
      writeHostLogs(host, suite, runDir);
      if (!stop.exited) {
        result.ok = false;
        result.issues.push(`TestHost pid ${host.pid} did not exit during cleanup.`);
      }
      if (!stop.portReleased) {
        result.ok = false;
        result.issues.push(
          `TestHost port ${config.host}:${config.port} was still accepting connections after cleanup.`,
        );
      }
    }
    if (readyFile) {
      rmSync(readyFile, { force: true });
    }
  }

  return result;
}
