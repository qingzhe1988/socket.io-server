import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";

export const STICKY_SESSION_NOTE =
  "Multi-node polling deployments require sticky sessions; README documentation remains Todo 36.";

export function createReport() {
  return {
    ok: false,
    generatedAt: new Date().toISOString(),
    suite: "todo-33-browser-cors",
    nodeVersion: process.version,
    playwrightVersion: null,
    chromiumExecutable: null,
    fixture: "tests/interop/fixtures/node-behavior.json#socketIo.cors",
    notes: [
      STICKY_SESSION_NOTE,
      "Only loopback origins are used; socket.io-client browser bundle is served from local pinned node_modules (socket.io-client@4.8.4).",
      "CORS fixture assertions use Playwright APIRequest and Chromium CDP captured network responses; no external sites or CDNs.",
    ],
    configs: [],
    scenarios: [],
    headersEvidence: [],
    testHosts: [],
    cleanup: {},
    failures: [],
  };
}

export function writeReport(report, resultsPath) {
  mkdirSync(dirname(resultsPath), { recursive: true });
  writeFileSync(resultsPath, `${JSON.stringify(report, null, 2)}\n`);
}

export async function loadPlaywright(report, interopDir) {
  let playwright;
  try {
    playwright = await import("@playwright/test");
  } catch (error) {
    throw new Error(
      `missing @playwright/test dependency (${error.message}). Run: npm ci --prefix tests/interop`,
    );
  }
  const packagePath = join(interopDir, "node_modules", "@playwright", "test", "package.json");
  if (!existsSync(packagePath)) {
    throw new Error(
      "missing @playwright/test package at tests/interop/node_modules. Run: npm ci --prefix tests/interop",
    );
  }
  const packageJson = JSON.parse(readFileSync(packagePath, "utf8"));
  report.playwrightVersion = packageJson.version;
  if (packageJson.version !== "1.54.1") {
    throw new Error(
      `expected @playwright/test@1.54.1, found ${packageJson.version}. Run: npm ci --prefix tests/interop`,
    );
  }
  const executable = playwright.chromium.executablePath();
  report.chromiumExecutable = executable;
  if (!executable || !existsSync(executable)) {
    throw new Error(
      `Playwright Chromium executable not found at ${executable || "unknown"}. ` +
        "Run: tests/interop/node_modules/.bin/playwright install chromium",
    );
  }
  return playwright;
}
