import { existsSync, mkdirSync, rmSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { createRequire } from "node:module";
import process from "node:process";

export const HERE = dirname(fileURLToPath(import.meta.url));
export const INTEROP_DIR = resolve(HERE, "..");
export const REPO_ROOT = resolve(INTEROP_DIR, "..", "..");
export const TMP_ROOT = join(INTEROP_DIR, ".tmp", "redis-cluster-runs");
export const RESULTS_DIR = join(INTEROP_DIR, ".tmp", "redis-cluster-results");
export const RESULTS_FILE = join(INTEROP_DIR, ".tmp", "redis-cluster-results.json");
export const DEFAULT_KEY = "socket.io";

export const requireFromInterop = createRequire(join(INTEROP_DIR, "package.json"));

export function sleep(ms) {
  return new Promise((resolvePromise) => setTimeout(resolvePromise, ms));
}

export function tailText(current, chunk, maxLength = 40000) {
  const next = current + chunk;
  return next.length > maxLength ? next.slice(next.length - maxLength) : next;
}

export async function waitFor(check, { timeoutMs = 5000, intervalMs = 25, label = "condition", describe } = {}) {
  const deadline = Date.now() + timeoutMs;
  let lastError = null;
  let lastValue = undefined;
  while (Date.now() <= deadline) {
    try {
      const value = await check();
      lastValue = value;
      if (value) {
        return value;
      }
    } catch (error) {
      lastError = error;
    }
    await sleep(intervalMs);
  }

  let detail = "";
  if (describe) {
    try {
      detail = `; state=${JSON.stringify(describe())}`;
    } catch {
      detail = "";
    }
  } else if (lastValue !== undefined) {
    detail = `; last=${JSON.stringify(lastValue)}`;
  }
  if (lastError) {
    detail += `; lastError=${lastError.message}`;
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for ${label}${detail}`);
}

export async function httpJson(baseUrl, path, { method = "GET", body, timeoutMs = 6000 } = {}) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const response = await fetch(baseUrl + path, {
      method,
      headers: body === undefined ? undefined : { "content-type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body),
      signal: controller.signal,
    });
    const text = await response.text();
    let json = null;
    if (text.length > 0) {
      try {
        json = JSON.parse(text);
      } catch {
        json = null;
      }
    }
    return { status: response.status, ok: response.ok, text, json };
  } catch (error) {
    if (error?.name === "AbortError") {
      throw new Error(`HTTP ${method} ${path} timed out after ${timeoutMs}ms`);
    }
    throw new Error(`HTTP ${method} ${path} failed: ${error?.message || error}`);
  } finally {
    clearTimeout(timer);
  }
}

export async function requestJson(baseUrl, path, options = {}) {
  const result = await httpJson(baseUrl, path, options);
  if (!result.ok) {
    throw new Error(
      `HTTP ${options.method || "GET"} ${path} returned ${result.status}: ${result.text || "<empty>"}`,
    );
  }
  if (result.json === null) {
    throw new Error(`HTTP ${options.method || "GET"} ${path} returned non-JSON body: ${result.text}`);
  }
  return result.json;
}

export function getRedisConfig(env = process.env) {
  let host = env.SOCKETIO_TEST_REDIS_HOST || "127.0.0.1";
  let rawPort = env.SOCKETIO_TEST_REDIS_PORT;
  if (!rawPort && env.SOCKETIO_TEST_REDIS_URL) {
    let url;
    try {
      url = new URL(env.SOCKETIO_TEST_REDIS_URL);
    } catch {
      throw new Error(`Invalid SOCKETIO_TEST_REDIS_URL='${env.SOCKETIO_TEST_REDIS_URL}'`);
    }
    host = url.hostname || host;
    rawPort = url.port || "6379";
  }
  if (!rawPort) {
    rawPort = "6399";
  }
  if (!/^\d+$/.test(String(rawPort))) {
    throw new Error(`Invalid Redis port '${rawPort}': expected an integer in 1-65535`);
  }
  const port = Number(rawPort);
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    throw new Error(`Invalid Redis port '${rawPort}': expected an integer in 1-65535`);
  }
  return { host, port };
}

function createRedisClient(config, options = {}) {
  const Redis = requireFromInterop("ioredis-5-3-1");
  const client = new Redis({
    host: config.host,
    port: config.port,
    lazyConnect: true,
    connectTimeout: 2000,
    maxRetriesPerRequest: 1,
    enableOfflineQueue: false,
    retryStrategy: () => null,
    ...options,
  });
  client.on("error", () => {});
  return client;
}

export async function assertRedisReachable(config) {
  let client;
  try {
    client = createRedisClient(config);
    await client.connect();
    const pong = await client.ping();
    if (pong !== "PONG") {
      throw new Error(`unexpected PING reply '${pong}'`);
    }
  } catch (error) {
    throw new Error(
      `Redis is not reachable at ${config.host}:${config.port}: ${error?.message || error}. ` +
        "Start Redis with SOCKETIO_TEST_REDIS_PORT=<port> bash tests/interop/scripts/redis-up.sh and retry.",
    );
  } finally {
    if (client) {
      try {
        client.disconnect();
      } catch {
        // ignore
      }
    }
  }
}

export class RedisAdmin {
  constructor(config) {
    this.config = config;
    this.client = createRedisClient(config);
  }

  async connect() {
    await this.client.connect();
    await this.client.ping();
    return this;
  }

  async close() {
    try {
      this.client.disconnect();
    } catch {
      // ignore
    }
    this.client = null;
  }

  async call(...args) {
    return this.client.call(...args);
  }

  async numSub(channel) {
    const result = await this.call("PUBSUB", "NUMSUB", channel);
    if (!Array.isArray(result) || result.length < 2) {
      throw new Error(`Unexpected PUBSUB NUMSUB result for '${channel}': ${JSON.stringify(result)}`);
    }
    return Number(result[1]);
  }

  async channels(pattern = "*") {
    const result = await this.call("PUBSUB", "CHANNELS", pattern);
    return Array.isArray(result) ? result.map(String) : [];
  }

  async numPat() {
    const result = await this.call("PUBSUB", "NUMPAT");
    return Number(result);
  }

  async publish(channel, payload) {
    return this.client.publish(channel, payload);
  }
}

export class ScenarioContext {
  constructor(name) {
    this.name = name;
    this.checks = [];
    this.extra = {};
    this.startedAt = Date.now();
  }

  setExtra(key, value) {
    this.extra[key] = value;
  }

  async check(name, fn) {
    const started = Date.now();
    try {
      const detail = await fn();
      const entry = { name, ok: true, durationMs: Date.now() - started };
      if (detail !== undefined) {
        entry.detail = detail;
      }
      this.checks.push(entry);
      console.log(`  PASS ${name}`);
      return detail;
    } catch (error) {
      const entry = {
        name,
        ok: false,
        durationMs: Date.now() - started,
        error: error?.message || String(error),
      };
      if (error?.stack) {
        entry.stack = String(error.stack).split("\n").slice(0, 8).join("\n");
      }
      this.checks.push(entry);
      console.log(`  FAIL ${name}: ${entry.error}`);
      throw error;
    }
  }

  result(error = null) {
    const result = {
      name: this.name,
      ok: error === null && this.checks.every((check) => check.ok),
      durationMs: Date.now() - this.startedAt,
      ...this.extra,
      checks: this.checks,
    };
    if (error) {
      result.error = error?.message || String(error);
    }
    return result;
  }
}

export function resetResultsDirectory() {
  rmSync(RESULTS_DIR, { recursive: true, force: true });
  mkdirSync(RESULTS_DIR, { recursive: true });
}

export function writeResults(results) {
  mkdirSync(dirname(RESULTS_FILE), { recursive: true });
  mkdirSync(RESULTS_DIR, { recursive: true });
  writeFileSync(RESULTS_FILE, JSON.stringify(results, null, 2) + "\n");
  for (const scenario of results.scenarios || []) {
    writeFileSync(join(RESULTS_DIR, `${scenario.name}.json`), JSON.stringify(scenario, null, 2) + "\n");
  }
  return { aggregate: RESULTS_FILE, directory: RESULTS_DIR, written: existsSync(RESULTS_FILE) };
}
