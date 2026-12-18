#!/usr/bin/env node
import { existsSync, mkdirSync, readFileSync, rmSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { runAllGatewayConfigs } from "./configs.mjs";
import {
  ensureTestHostBuilt,
  findRepoRoot,
  INTEROP_DIR,
  startPageServer,
} from "./harness.mjs";
import {
  createReport,
  loadPlaywright,
  STICKY_SESSION_NOTE,
  writeReport,
} from "./reporting.mjs";
import { createRuntime } from "./run-context.mjs";

const HERE = dirname(fileURLToPath(import.meta.url));
const FIXTURE_PATH = join(INTEROP_DIR, "fixtures", "node-behavior.json");
const BUNDLE_PATH = join(
  INTEROP_DIR,
  "node_modules",
  "socket.io-client-4-8-4",
  "dist",
  "socket.io.js",
);
const RESULTS_PATH =
  process.env.SOCKETIO_BROWSER_RESULTS ||
  join(INTEROP_DIR, ".tmp", "browser-results.json");

const report = createReport();

async function main() {
  const root = findRepoRoot(HERE);
  const tmpRoot = join(INTEROP_DIR, ".tmp");
  mkdirSync(tmpRoot, { recursive: true });
  const runTmpDir = join(tmpRoot, `browser-${process.pid}-${Date.now()}`);
  mkdirSync(runTmpDir, { recursive: true });
  const cleanup = report.cleanup;
  cleanup.tempDir = runTmpDir;
  cleanup.contextsClosed = 0;
  cleanup.testHostsStopped = 0;
  cleanup.pageServersClosed = 0;

  const fixture = JSON.parse(readFileSync(FIXTURE_PATH, "utf8"));
  const corsFixture = fixture.socketIo.cors;
  if (
    !corsFixture ||
    !corsFixture.originFalse ||
    !corsFixture.wildcardWithCredentials ||
    !corsFixture.originArrayWithCredentials
  ) {
    throw new Error("fixture node-behavior.json is missing socketIo.cors entries");
  }
  if (!existsSync(BUNDLE_PATH)) {
    throw new Error(
      `missing socket.io-client browser bundle at ${BUNDLE_PATH}. Run: npm ci --prefix tests/interop`,
    );
  }

  let browser = null;
  let allowedServer = null;
  let blockedServer = null;

  try {
    const playwright = await loadPlaywright(report, INTEROP_DIR);
    const dll = ensureTestHostBuilt(root);
    allowedServer = await startPageServer(BUNDLE_PATH);
    blockedServer = await startPageServer(BUNDLE_PATH);
    try {
      browser = await playwright.chromium.launch({ headless: true });
    } catch (error) {
      throw new Error(
        `Playwright Chromium launch failed (${error.message}). Run: tests/interop/node_modules/.bin/playwright install chromium`,
      );
    }
    report.browserUserAgent = await (async () => {
      const context = await browser.newContext();
      try {
        const page = await context.newPage();
        return await page.evaluate(() => navigator.userAgent);
      } finally {
        await context.close();
        cleanup.contextsClosed += 1;
      }
    })();

    const runtime = createRuntime({
      report,
      root,
      dll,
      playwright,
      browser,
      allowedServer,
      blockedServer,
      tmpDir: runTmpDir,
      fixture: corsFixture,
      cleanup,
    });
    await runAllGatewayConfigs(runtime, corsFixture, allowedServer);
  } catch (error) {
    const message = error?.message || String(error);
    report.failures.push({ scenario: "harness", error: message });
    report.scenarios.push({
      name: "harness",
      ok: false,
      assertions: 0,
      durationMs: 0,
      error: message,
    });
    console.error(`browser interop prerequisite/harness error: ${message}`);
  } finally {
    if (browser) {
      try {
        await browser.close();
        cleanup.browserClosed = true;
      } catch (error) {
        cleanup.browserClosed = false;
        report.failures.push({ scenario: "cleanup.browser", error: error.message });
      }
    } else {
      cleanup.browserClosed = true;
    }
    const expectedPageServers = Number(Boolean(allowedServer)) + Number(Boolean(blockedServer));
    for (const server of [allowedServer, blockedServer]) {
      if (server) {
        try {
          await server.close();
          cleanup.pageServersClosed += 1;
        } catch (error) {
          report.failures.push({ scenario: "cleanup.pageServer", error: error.message });
        }
      }
    }
    try {
      rmSync(runTmpDir, { recursive: true, force: true });
      cleanup.tempDirRemoved = !existsSync(runTmpDir);
    } catch (error) {
      cleanup.tempDirRemoved = false;
      report.failures.push({ scenario: "cleanup.tempDir", error: error.message });
    }
    const cleanupOk =
      cleanup.browserClosed === true &&
      cleanup.pageServersClosed === expectedPageServers &&
      cleanup.tempDirRemoved === true &&
      report.testHosts.every((host) => host.portClosed === true);
    if (!cleanupOk) {
      report.failures.push({
        scenario: "cleanup",
        error: `cleanup verification failed: ${JSON.stringify(cleanup)}`,
      });
    }
    report.ok = report.failures.length === 0;
    report.stickySessionNote = STICKY_SESSION_NOTE;
    writeReport(report, RESULTS_PATH);

    const passed = report.scenarios.filter((scenario) => scenario.ok).length;
    process.stdout.write(
      `${JSON.stringify(
        {
          ok: report.ok,
          scenarios: report.scenarios.length,
          passed,
          failed: report.scenarios.length - passed,
          headersEvidence: report.headersEvidence.length,
          playwrightVersion: report.playwrightVersion,
          results: RESULTS_PATH,
          cleanup,
        },
        null,
        2,
      )}\n`,
    );
    if (!report.ok) {
      for (const failure of report.failures) {
        console.error(`FAIL ${failure.scenario}: ${failure.error}`);
      }
      process.exitCode = 1;
    }
  }
}

main().catch((error) => {
  const message = error?.message || String(error);
  report.failures.push({ scenario: "fatal", error: message });
  report.ok = false;
  report.scenarios.push({
    name: "fatal",
    ok: false,
    assertions: 0,
    durationMs: 0,
    error: message,
  });
  try {
    writeReport(report, RESULTS_PATH);
  } catch {
    // Report write failure must not hide the fatal error.
  }
  console.error(`browser interop fatal error: ${message}`);
  process.exitCode = 1;
});
