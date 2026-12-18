import { existsSync, readFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const LIB_DIR = dirname(fileURLToPath(import.meta.url));

export const PROTOCOL_SUITES_DIR = resolve(LIB_DIR, "..");
export const INTEROP_DIR = resolve(PROTOCOL_SUITES_DIR, "..");
export const REPO_ROOT = resolve(INTEROP_DIR, "..", "..");
export const NODE_MODULES_DIR = join(INTEROP_DIR, "node_modules");
export const MOCHA_BIN = join(NODE_MODULES_DIR, "mocha", "bin", "mocha");
export const SUITE_ENTRY = join(LIB_DIR, "suite-entry.mjs");

export const PROVENANCE = {
  repository: "https://github.com/socketio/socket.io",
  commit: "c239eb5d8945cee40a696a26e4aca00016f9565f",
};

export const SUITES = {
  eio: {
    id: "engine.io-v4",
    label: "Engine.IO v4",
    mode: "eio-protocol-suite",
    dir: join(PROTOCOL_SUITES_DIR, "engine.io-protocol", "v4-test-suite"),
    expectedTests: 25,
    expectedHashes: {
      "test-suite.js":
        "3f4b32add9837659dcf48af0bb5b8b203b636784d856134046d85f391b15bc88",
      "node-imports.js":
        "b58b920155ab14c14c78594f457cc8bc8e201f4e7c4400a53d78d483541cfbf7",
    },
    skipList: [],
  },
  sio: {
    id: "socket.io-v5",
    label: "Socket.IO v5",
    mode: "sio-protocol-suite",
    dir: join(PROTOCOL_SUITES_DIR, "socket.io-protocol", "v5-test-suite"),
    expectedTests: 32,
    expectedHashes: {
      "test-suite.js":
        "79d6cebaec1e367da5c441e67d4364686bc26937698f644194ddc9e34456dd11",
      "node-imports.js":
        "b58b920155ab14c14c78594f457cc8bc8e201f4e7c4400a53d78d483541cfbf7",
    },
    skipList: [],
  },
};

const PINNED_SUITE_PACKAGES = {
  mocha: "9.2.1",
  chai: "4.3.6",
  "chai-string": "1.5.0",
  "node-fetch": "3.2.0",
  "ws": "8.21.0",
};

function parsePositiveInt(value, name, fallback) {
  if (value === undefined || value === "") {
    return fallback;
  }
  if (!/^\d+$/.test(value)) {
    throw new Error(`${name} must be a positive integer (received '${value}').`);
  }
  const parsed = Number.parseInt(value, 10);
  if (parsed <= 0) {
    throw new Error(`${name} must be a positive integer (received '${value}').`);
  }
  return parsed;
}

function parseNonNegativeInt(value, name, fallback) {
  if (value === undefined || value === "") {
    return fallback;
  }
  if (!/^\d+$/.test(value)) {
    throw new Error(`${name} must be a non-negative integer (received '${value}').`);
  }
  return Number.parseInt(value, 10);
}

function parsePort(value, name, fallback) {
  if (value === undefined || value === "") {
    return fallback;
  }
  if (!/^\d+$/.test(value)) {
    throw new Error(`${name} must be an integer between 1 and 65535 (received '${value}').`);
  }
  const parsed = Number.parseInt(value, 10);
  if (parsed < 1 || parsed > 65535) {
    throw new Error(`${name} must be an integer between 1 and 65535 (received '${value}').`);
  }
  return parsed;
}

export function readConfig() {
  const host = process.env.SOCKETIO_PROTOCOL_HOST || "127.0.0.1";
  const port = parsePort(process.env.SOCKETIO_PROTOCOL_PORT, "SOCKETIO_PROTOCOL_PORT", 3000);
  const targetOverride = process.env.SOCKETIO_PROTOCOL_SUITE_TARGET_URL || "";
  if (targetOverride) {
    let parsed;
    try {
      parsed = new URL(targetOverride);
    } catch {
      throw new Error(
        `SOCKETIO_PROTOCOL_SUITE_TARGET_URL must be an absolute http:// or https:// URL (received '${targetOverride}').`,
      );
    }
    if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
      throw new Error(
        `SOCKETIO_PROTOCOL_SUITE_TARGET_URL must use http:// or https:// (received '${targetOverride}').`,
      );
    }
  }

  const resultsDirRaw = process.env.SOCKETIO_PROTOCOL_RESULTS_DIR || join("tests", "interop", ".tmp", "protocol-suites");
  const resultsDir = resolve(REPO_ROOT, resultsDirRaw);
  const configuration = process.env.SOCKETIO_TESTHOST_CONFIGURATION || "Debug";
  const testhostDllOverride = process.env.SOCKETIO_TESTHOST_DLL || "";
  const dotnetBin = process.env.SOCKETIO_DOTNET_BIN || "dotnet";

  return {
    host,
    port,
    targetOverride,
    resultsDir,
    configuration,
    testhostDllOverride,
    dotnetBin,
    mochaTimeoutMs: parsePositiveInt(
      process.env.SOCKETIO_PROTOCOL_MOCHA_TIMEOUT_MS,
      "SOCKETIO_PROTOCOL_MOCHA_TIMEOUT_MS",
      10000,
    ),
    readyTimeoutMs: parsePositiveInt(
      process.env.SOCKETIO_PROTOCOL_READY_TIMEOUT_MS,
      "SOCKETIO_PROTOCOL_READY_TIMEOUT_MS",
      20000,
    ),
    suiteTimeoutMs: parsePositiveInt(
      process.env.SOCKETIO_PROTOCOL_SUITE_TIMEOUT_MS,
      "SOCKETIO_PROTOCOL_SUITE_TIMEOUT_MS",
      120000,
    ),
    hostStopTimeoutMs: parsePositiveInt(
      process.env.SOCKETIO_PROTOCOL_HOST_STOP_TIMEOUT_MS,
      "SOCKETIO_PROTOCOL_HOST_STOP_TIMEOUT_MS",
      5000,
    ),
    suiteRetries: parseNonNegativeInt(
      process.env.SOCKETIO_PROTOCOL_SUITE_RETRIES,
      "SOCKETIO_PROTOCOL_SUITE_RETRIES",
      1,
    ),
  };
}

export function formatHostForUrl(host) {
  return host.includes(":") && !host.startsWith("[") ? `[${host}]` : host;
}

export function verifyDependencies() {
  if (!existsSync(NODE_MODULES_DIR)) {
    throw new Error(
      `Missing ${NODE_MODULES_DIR}. Install pinned interop dependencies with 'npm ci --prefix tests/interop' (the runner never installs or deletes them).`,
    );
  }
  for (const [name, expectedVersion] of Object.entries(PINNED_SUITE_PACKAGES)) {
    const packageJsonPath = join(NODE_MODULES_DIR, name, "package.json");
    if (!existsSync(packageJsonPath)) {
      throw new Error(
        `Missing pinned dependency '${name}' in ${NODE_MODULES_DIR}. Run 'npm ci --prefix tests/interop'.`,
      );
    }
    let installed;
    try {
      installed = JSON.parse(readFileSync(packageJsonPath, "utf8")).version;
    } catch (error) {
      throw new Error(`Cannot read ${packageJsonPath}: ${error.message}`);
    }
    if (installed !== expectedVersion) {
      throw new Error(
        `Pinned suite dependency '${name}' must be ${expectedVersion} but ${installed} is installed in tests/interop/node_modules.`,
      );
    }
  }
  if (!existsSync(MOCHA_BIN)) {
    throw new Error(`Missing Mocha binary at ${MOCHA_BIN}. Run 'npm ci --prefix tests/interop'.`);
  }
}
