#!/usr/bin/env node
import { spawnSync } from "node:child_process";
import { existsSync, readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import process from "node:process";

const INTEROP_DIR = dirname(fileURLToPath(import.meta.url));
const NODE_MODULES_DIR = join(INTEROP_DIR, "node_modules");
const DOCKER_BIN = process.env.SOCKETIO_DOCKER_BIN || "docker";
const DOTNET_BIN = process.env.SOCKETIO_DOTNET_BIN || "dotnet";
const REDIS_IMAGE = "redis:7.4-alpine";
const PROVENANCE_COMMIT = "c239eb5d8945cee40a696a26e4aca00016f9565f";
const MIN_NODE_MAJOR = 20;
const MIN_NPM_MAJOR = 9;
const MIN_DOTNET_MAJOR = 10;

const PINNED_ALIASES = {
  "@playwright/test": { package: "@playwright/test", version: "1.54.1" },
  "engine.io-client-6-6-9": { package: "engine.io-client", version: "6.6.9" },
  "ioredis-5-3-1": { package: "ioredis", version: "5.3.1" },
  "socket.io-4-6-1": { package: "socket.io", version: "4.6.1" },
  "socket.io-4-8-1": { package: "socket.io", version: "4.8.1" },
  "socket.io-4-8-4": { package: "socket.io", version: "4.8.4" },
  "socket.io-client-4-4-1": { package: "socket.io-client", version: "4.4.1" },
  "socket.io-client-4-6-0": { package: "socket.io-client", version: "4.6.0" },
  "socket.io-client-4-6-1": { package: "socket.io-client", version: "4.6.1" },
  "socket.io-client-4-6-2": { package: "socket.io-client", version: "4.6.2" },
  "socket.io-client-4-7-0": { package: "socket.io-client", version: "4.7.0" },
  "socket.io-client-4-7-2": { package: "socket.io-client", version: "4.7.2" },
  "socket.io-client-4-8-1": { package: "socket.io-client", version: "4.8.1" },
  "socket.io-client-4-8-3": { package: "socket.io-client", version: "4.8.3" },
  "socket.io-client-4-8-4": { package: "socket.io-client", version: "4.8.4" },
  "socket.io-redis-adapter-8-1-0": {
    package: "@socket.io/redis-adapter",
    version: "8.1.0",
  },
  "socket.io-redis-adapter-8-3-0": {
    package: "@socket.io/redis-adapter",
    version: "8.3.0",
  },
};

const SUITE_DEPENDENCIES = {
  chai: "4.3.6",
  "chai-string": "1.5.0",
  mocha: "9.2.1",
  "node-fetch": "3.2.0",
  prettier: "2.5.1",
  ws: "8.21.0",
};

const REQUIRED_SUITE_FILES = [
  {
    path: "protocol-suites/PROVENANCE.md",
    expectedTests: null,
  },
  {
    path: "protocol-suites/socket.io-protocol/v5-test-suite/test-suite.js",
    expectedTests: 32,
  },
  {
    path: "protocol-suites/socket.io-protocol/v5-test-suite/node-imports.js",
    expectedTests: null,
  },
  {
    path: "protocol-suites/socket.io-protocol/v5-test-suite/package.json",
    expectedTests: null,
  },
  {
    path: "protocol-suites/engine.io-protocol/v4-test-suite/test-suite.js",
    expectedTests: 25,
  },
  {
    path: "protocol-suites/engine.io-protocol/v4-test-suite/node-imports.js",
    expectedTests: null,
  },
  {
    path: "protocol-suites/engine.io-protocol/v4-test-suite/package.json",
    expectedTests: null,
  },
];

const checks = [];
const missing = [];
const environment = {
  node: process.version,
  npm: null,
  dotnet: null,
  dockerCli: null,
  dockerServer: null,
  redisImage: REDIS_IMAGE,
  redisPort: null,
  playwright: null,
  chromium: null,
};

function addCheck(name, ok, detail, missingEntry = ok ? null : name) {
  checks.push({ name, ok, detail });
  if (!ok && missingEntry && !missing.includes(missingEntry)) {
    missing.push(missingEntry);
  }
}

function runCommand(command, args, timeoutMs = 15000) {
  const result = spawnSync(command, args, {
    encoding: "utf8",
    timeout: timeoutMs,
    killSignal: "SIGKILL",
    stdio: ["ignore", "pipe", "pipe"],
  });
  const stdout = result.stdout || "";
  const stderr = result.stderr || "";
  const timedOut = Boolean(result.error && result.error.code === "ETIMEDOUT");
  let error = null;
  if (result.error) {
    error = timedOut
      ? `timed out after ${timeoutMs}ms`
      : result.error.message;
  } else if (result.status !== 0) {
    error = `exit ${result.status}`;
  }
  return {
    ok: result.error == null && result.status === 0,
    status: result.status,
    error,
    timedOut,
    stdout,
    stderr,
    output: `${stdout}${stderr}`.trim(),
  };
}

function readInstalledPackage(installPath) {
  const packageJsonPath = join(NODE_MODULES_DIR, installPath, "package.json");
  if (!existsSync(packageJsonPath)) {
    return { exists: false, path: packageJsonPath };
  }
  try {
    const parsed = JSON.parse(readFileSync(packageJsonPath, "utf8"));
    return {
      exists: true,
      name: parsed.name,
      version: parsed.version,
      path: packageJsonPath,
    };
  } catch (error) {
    return { exists: true, error: error.message, path: packageJsonPath };
  }
}

function majorOf(versionText) {
  const match = /(?:^|v)(\d+)\./.exec(versionText || "");
  return match ? Number.parseInt(match[1], 10) : Number.NaN;
}

const nodeMajor = Number.parseInt(process.versions.node.split(".")[0], 10);
addCheck(
  "node",
  nodeMajor >= MIN_NODE_MAJOR,
  `${process.version} (requires >= ${MIN_NODE_MAJOR})`,
);

const npmResult = runCommand("npm", ["--version"], 10000);
const npmVersion = npmResult.ok ? npmResult.stdout.trim().split(/\s+/).pop() : null;
environment.npm = npmVersion;
addCheck(
  "npm",
  npmResult.ok && majorOf(npmVersion) >= MIN_NPM_MAJOR,
  npmResult.ok
    ? `${npmVersion} (requires >= ${MIN_NPM_MAJOR})`
    : `unavailable: ${npmResult.error}${npmResult.stderr.trim() ? ` (${npmResult.stderr.trim()})` : ""}`,
);

const dotnetResult = runCommand(DOTNET_BIN, ["--version"], 15000);
const dotnetVersion = dotnetResult.ok ? dotnetResult.stdout.trim() : null;
environment.dotnet = dotnetVersion;
addCheck(
  "dotnet",
  dotnetResult.ok && majorOf(dotnetVersion) >= MIN_DOTNET_MAJOR,
  dotnetResult.ok
    ? `${dotnetVersion} (requires >= ${MIN_DOTNET_MAJOR})`
    : `unavailable via '${DOTNET_BIN} --version': ${dotnetResult.error}${dotnetResult.output ? ` (${dotnetResult.output})` : ""}`,
);

const dockerCliResult = runCommand(DOCKER_BIN, ["--version"], 10000);
environment.dockerCli = dockerCliResult.ok
  ? dockerCliResult.stdout.trim().split("\n")[0]
  : null;
addCheck(
  "docker-cli",
  dockerCliResult.ok,
  dockerCliResult.ok
    ? dockerCliResult.stdout.trim().split("\n")[0]
    : `Docker CLI '${DOCKER_BIN}' unavailable: ${dockerCliResult.error}${dockerCliResult.output ? ` (${dockerCliResult.output})` : ""}. Install Docker or start Docker Desktop.`,
);

let dockerDaemonOk = false;
if (dockerCliResult.ok) {
  const dockerInfoResult = runCommand(
    DOCKER_BIN,
    ["info", "--format", "{{.ServerVersion}}"],
    15000,
  );
  dockerDaemonOk = dockerInfoResult.ok;
  environment.dockerServer = dockerInfoResult.ok
    ? dockerInfoResult.stdout.trim()
    : null;
  addCheck(
    "docker-daemon",
    dockerInfoResult.ok,
    dockerInfoResult.ok
      ? `Docker daemon reachable (server ${dockerInfoResult.stdout.trim()})`
      : `Docker daemon unavailable ('${DOCKER_BIN} info' ${dockerInfoResult.error}${dockerInfoResult.output ? `: ${dockerInfoResult.output}` : ""}). Start Docker Desktop and retry.`,
  );
} else {
  addCheck(
    "docker-daemon",
    false,
    "not checked: Docker CLI unavailable",
    null,
  );
}

const rawRedisPort = process.env.SOCKETIO_TEST_REDIS_PORT ?? "6399";
let redisPort = null;
let portProblem = null;
if (!/^\d+$/.test(rawRedisPort)) {
  portProblem = `invalid SOCKETIO_TEST_REDIS_PORT='${rawRedisPort}': expected an integer in 1-65535`;
} else {
  const parsedPort = Number.parseInt(rawRedisPort, 10);
  if (parsedPort < 1 || parsedPort > 65535) {
    portProblem = `invalid SOCKETIO_TEST_REDIS_PORT='${rawRedisPort}': expected an integer in 1-65535`;
  } else {
    redisPort = parsedPort;
    environment.redisPort = redisPort;
  }
}
addCheck(
  "redis-port",
  portProblem === null,
  portProblem ?? `SOCKETIO_TEST_REDIS_PORT=${redisPort} (container socketio-test-redis-${redisPort})`,
  portProblem === null ? null : "SOCKETIO_TEST_REDIS_PORT",
);

if (dockerDaemonOk) {
  const imageResult = runCommand(
    DOCKER_BIN,
    ["image", "inspect", REDIS_IMAGE, "--format", "{{.Id}}"],
    15000,
  );
  addCheck(
    "redis-image",
    imageResult.ok,
    imageResult.ok
      ? `pinned image ${REDIS_IMAGE} present (${imageResult.stdout.trim().slice(0, 19)})`
      : `pinned image ${REDIS_IMAGE} is not available locally; run bash tests/interop/scripts/redis-up.sh (pulls it) or '${DOCKER_BIN} pull ${REDIS_IMAGE}'`,
  );
} else {
  addCheck(
    "redis-image",
    false,
    "not checked: Docker daemon unavailable",
    null,
  );
}

const suiteFileProblems = [];
for (const suiteFile of REQUIRED_SUITE_FILES) {
  const absolutePath = join(INTEROP_DIR, suiteFile.path);
  if (!existsSync(absolutePath)) {
    suiteFileProblems.push(`missing ${suiteFile.path}`);
    continue;
  }
  if (suiteFile.expectedTests !== null) {
    const source = readFileSync(absolutePath, "utf8");
    const count = (source.match(/^\s*it\(/gm) || []).length;
    if (count !== suiteFile.expectedTests) {
      suiteFileProblems.push(
        `${suiteFile.path} has ${count} tests, expected ${suiteFile.expectedTests}`,
      );
    }
  }
  if (suiteFile.path.endsWith("PROVENANCE.md")) {
    const provenance = readFileSync(absolutePath, "utf8");
    if (!provenance.includes(PROVENANCE_COMMIT)) {
      suiteFileProblems.push(
        `PROVENANCE.md does not reference commit ${PROVENANCE_COMMIT}`,
      );
    }
  }
}
addCheck(
  "protocol-suite-files",
  suiteFileProblems.length === 0,
  suiteFileProblems.length === 0
    ? "vendored Socket.IO v5 (32 tests) and Engine.IO v4 (25 tests) suites present with provenance commit"
    : suiteFileProblems.join("; "),
);

const aliasProblems = [];
const resolvedAliases = {};
for (const [aliasKey, expected] of Object.entries(PINNED_ALIASES)) {
  const installed = readInstalledPackage(aliasKey);
  const matches =
    installed.exists &&
    installed.name === expected.package &&
    installed.version === expected.version;
  resolvedAliases[aliasKey] = matches
    ? installed.version
    : installed.exists
      ? {
          expected: `${expected.package}@${expected.version}`,
          found: `${installed.name || "unknown"}@${installed.version || installed.error || "unknown"}`,
        }
      : "missing";
  if (!matches) {
    aliasProblems.push(
      `${aliasKey}: expected ${expected.package}@${expected.version}, found ${installed.exists ? `${installed.name}@${installed.version}` : "missing"}`,
    );
    if (!missing.includes(`pinned-aliases:${aliasKey}`)) {
      missing.push(`pinned-aliases:${aliasKey}`);
    }
  }
}
environment.aliases = resolvedAliases;
addCheck(
  "pinned-aliases",
  aliasProblems.length === 0,
  aliasProblems.length === 0
    ? `${Object.keys(PINNED_ALIASES).length} pinned packages match exact versions`
    : `missing or mismatched: ${aliasProblems.join("; ")}`,
  null,
);

const suiteDepProblems = [];
for (const [dependencyName, expectedVersion] of Object.entries(
  SUITE_DEPENDENCIES,
)) {
  const installed = readInstalledPackage(dependencyName);
  const matches = installed.exists && installed.version === expectedVersion;
  if (!matches) {
    const detail = installed.exists
      ? `expected ${expectedVersion}, found ${installed.version}`
      : "missing";
    suiteDepProblems.push(`${dependencyName}: ${detail}`);
    if (!missing.includes(`suite-deps:${dependencyName}`)) {
      missing.push(`suite-deps:${dependencyName}`);
    }
  }
}

if (suiteDepProblems.length === 0) {
  for (const moduleName of ["chai", "chai-string", "node-fetch", "ws"]) {
    try {
      await import(moduleName);
    } catch (error) {
      suiteDepProblems.push(
        `${moduleName}: failed to load (${error.message}); run npm ci --prefix tests/interop`,
      );
      if (!missing.includes(`suite-deps:${moduleName}`)) {
        missing.push(`suite-deps:${moduleName}`);
      }
    }
  }
  const mochaCli = join(NODE_MODULES_DIR, "mocha", "bin", "mocha");
  if (!existsSync(mochaCli)) {
    suiteDepProblems.push(`mocha: CLI not found at ${mochaCli}`);
    if (!missing.includes("suite-deps:mocha")) {
      missing.push("suite-deps:mocha");
    }
  } else {
    const mochaResult = runCommand(process.execPath, [mochaCli, "--version"], 15000);
    if (!mochaResult.ok || mochaResult.stdout.trim() !== SUITE_DEPENDENCIES.mocha) {
      suiteDepProblems.push(
        `mocha: CLI --version returned '${mochaResult.stdout.trim() || mochaResult.error}'`,
      );
      if (!missing.includes("suite-deps:mocha")) {
        missing.push("suite-deps:mocha");
      }
    }
  }
  for (const relativeSuiteDir of [
    "protocol-suites/socket.io-protocol/v5-test-suite",
    "protocol-suites/engine.io-protocol/v4-test-suite",
  ]) {
    const nodeImportsPath = join(
      INTEROP_DIR,
      relativeSuiteDir,
      "node-imports.js",
    );
    if (!existsSync(nodeImportsPath)) {
      continue;
    }
    const nodeImportsUrl = pathToFileURL(nodeImportsPath).href;
    const importResult = runCommand(
      process.execPath,
      [
        "--input-type=module",
        "--eval",
        `await import(${JSON.stringify(nodeImportsUrl)});`,
      ],
      15000,
    );
    if (!importResult.ok) {
      suiteDepProblems.push(
        `${relativeSuiteDir}/node-imports.js failed to load: ${importResult.output || importResult.error}`,
      );
      if (!missing.includes(`suite-deps:${relativeSuiteDir}`)) {
        missing.push(`suite-deps:${relativeSuiteDir}`);
      }
    }
  }
}
addCheck(
  "suite-deps",
  suiteDepProblems.length === 0,
  suiteDepProblems.length === 0
    ? `suite dependencies pinned and loadable (${Object.entries(SUITE_DEPENDENCIES)
        .map(([name, version]) => `${name}@${version}`)
        .join(", ")}); both suite node-imports load`
    : `missing or broken: ${suiteDepProblems.join("; ")}. Run npm ci --prefix tests/interop.`,
  null,
);

const playwrightPackage = readInstalledPackage("@playwright/test");
environment.playwright = playwrightPackage.exists
  ? playwrightPackage.version
  : null;
const playwrightPackageOk =
  playwrightPackage.exists &&
  playwrightPackage.name === "@playwright/test" &&
  playwrightPackage.version === "1.54.1";
addCheck(
  "playwright-package",
  playwrightPackageOk,
  playwrightPackageOk
    ? "@playwright/test@1.54.1 installed"
    : "expected @playwright/test@1.54.1; run npm ci --prefix tests/interop",
);

if (playwrightPackageOk) {
  let chromiumExecutable = null;
  let chromiumError = null;
  try {
    const playwright = await import("@playwright/test");
    chromiumExecutable = playwright.chromium.executablePath();
  } catch (error) {
    chromiumError = error.message;
  }
  environment.chromium = chromiumExecutable;
  const chromiumOk =
    chromiumExecutable !== null && existsSync(chromiumExecutable);
  addCheck(
    "playwright-chromium",
    chromiumOk,
    chromiumOk
      ? `Chromium executable present at ${chromiumExecutable}`
      : chromiumError
        ? `failed to resolve Chromium: ${chromiumError}`
        : `Chromium executable missing at ${chromiumExecutable || "unknown"}; run tests/interop/node_modules/.bin/playwright install chromium`,
  );
} else {
  addCheck(
    "playwright-chromium",
    false,
    "not checked: @playwright/test package missing",
    null,
  );
}

const report = {
  ok: missing.length === 0,
  generatedAt: new Date().toISOString(),
  nodeVersion: process.version,
  minVersions: {
    node: MIN_NODE_MAJOR,
    npm: MIN_NPM_MAJOR,
    dotnet: MIN_DOTNET_MAJOR,
  },
  environment,
  checks,
  missing,
};

process.stdout.write(`${JSON.stringify(report, null, 2)}\n`);

if (!report.ok) {
  process.stderr.write(
    `verify-prereqs: missing prerequisites: ${missing.join(", ")}\n`,
  );
  process.exit(1);
}
