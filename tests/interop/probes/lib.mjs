// allow: SIZE_OK — shared probe/verification utilities (env package resolution with harness aliases, source-line citation resolver, stable JSON writer and runtime helpers); all exports are consumed by the probe scripts.
import fs from "node:fs";
import path from "node:path";
import crypto from "node:crypto";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";

export const PROBE_DIR = path.dirname(fileURLToPath(import.meta.url));
export const INTEROP_DIR = path.resolve(PROBE_DIR, "..");
export const FIXTURES_DIR = path.join(INTEROP_DIR, "fixtures");
export const NODE_BEHAVIOR_FIXTURE = path.join(FIXTURES_DIR, "node-behavior.json");
export const NOTEPACK_REDIS_FIXTURE = path.join(FIXTURES_DIR, "notepack-redis-wire.json");

export const DEFAULT_REF_ROOT = "/Users/thinkraz/WebstormProjects/registry-queeny-app/node_modules";
export const DEFAULT_REF_ROOT_810 = "/Users/thinkraz/WebstormProjects/lakutata-component-tunnel/node_modules";

export function getRefRoot() {
  return resolveRoot("SOCKETIO_NODE_REF_ROOT", DEFAULT_REF_ROOT);
}

export function getRefRoot810() {
  return resolveRoot("SOCKETIO_NODE_REF_ROOT_810", DEFAULT_REF_ROOT_810);
}

function resolveRoot(envName, fallback) {
  const root = path.resolve(process.env[envName] || fallback);
  if (!fs.existsSync(root) || !fs.statSync(root).isDirectory()) {
    throw new Error(
      `${envName} points to a missing directory: ${root}. Set ${envName} to a node_modules directory containing the reference packages.`
    );
  }
  return root;
}

const KNOWN_PACKAGES = new Set([
  "socket.io",
  "engine.io",
  "socket.io-client",
  "socket.io-parser",
  "engine.io-parser",
  "ws",
  "@socket.io/redis-adapter",
  "notepack.io",
]);

const packageDirCache = new Map();

function existingPackageDir(candidate) {
  if (fs.existsSync(path.join(candidate, "package.json"))) return candidate;
  return null;
}

function findPackageRootFromResolved(resolvedFile, name) {
  let current = path.dirname(resolvedFile);
  for (let depth = 0; depth < 12; depth += 1) {
    const manifest = path.join(current, "package.json");
    if (fs.existsSync(manifest)) {
      try {
        const pkg = JSON.parse(fs.readFileSync(manifest, "utf8"));
        if (pkg.name === name && typeof pkg.version === "string") return current;
      } catch {
        // keep walking
      }
    }
    const parent = path.dirname(current);
    if (parent === current) break;
    current = parent;
  }
  return null;
}

function resolveFrom(parentDir, name) {
  if (!parentDir || !fs.existsSync(parentDir)) return null;
  try {
    const resolver = createRequire(path.join(parentDir, "package.json"));
    const resolved = resolver.resolve(name);
    return findPackageRootFromResolved(resolved, name);
  } catch {
    return null;
  }
}

function redisAdapterCandidates(root) {
  const root810 = process.env.SOCKETIO_NODE_REF_ROOT_810
    ? path.resolve(process.env.SOCKETIO_NODE_REF_ROOT_810)
    : null;
  if (root810 && path.resolve(root) === root810) {
    return [
      "socket.io-redis-adapter-8-1-0",
      "socket.io-redis-adapter-8-3-0",
      "@socket.io/redis-adapter",
    ];
  }
  return [
    "@socket.io/redis-adapter",
    "socket.io-redis-adapter-8-3-0",
    "socket.io-redis-adapter-8-1-0",
  ];
}

function resolvePackageDirUncached(root, name) {
  const direct = (candidateName) => {
    const candidate = existingPackageDir(path.join(root, ...candidateName.split("/")));
    return candidate;
  };

  switch (name) {
    case "socket.io":
      return direct("socket.io") || direct("socket.io-4-8-4") || resolveFrom(root, "socket.io");
    case "socket.io-client":
      return (
        direct("socket.io-client") ||
        direct("socket.io-client-4-8-4") ||
        resolveFrom(root, "socket.io-client")
      );
    case "@socket.io/redis-adapter": {
      for (const candidate of redisAdapterCandidates(root)) {
        const found = direct(candidate);
        if (found) return found;
      }
      return resolveFrom(root, "@socket.io/redis-adapter");
    }
    case "engine.io":
      return (
        resolveFrom(resolvePackageDirUncached(root, "socket.io"), "engine.io") ||
        direct("engine.io")
      );
    case "engine.io-parser":
      return (
        resolveFrom(resolvePackageDirUncached(root, "engine.io"), "engine.io-parser") ||
        direct("engine.io-parser") ||
        resolveFrom(root, "engine.io-parser")
      );
    case "socket.io-parser":
      return (
        resolveFrom(resolvePackageDirUncached(root, "socket.io"), "socket.io-parser") ||
        direct("socket.io-parser") ||
        resolveFrom(root, "socket.io-parser")
      );
    case "ws":
      return (
        resolveFrom(resolvePackageDirUncached(root, "socket.io"), "ws") ||
        direct("ws") ||
        resolveFrom(root, "ws")
      );
    case "notepack.io":
      return (
        resolveFrom(resolvePackageDirUncached(root, "@socket.io/redis-adapter"), "notepack.io") ||
        direct("notepack.io") ||
        resolveFrom(root, "notepack.io")
      );
    default:
      return direct(name) || resolveFrom(root, name);
  }
}

export function packageDir(root, name) {
  const resolvedRoot = path.resolve(root);
  const cacheKey = `${resolvedRoot}::${name}`;
  if (packageDirCache.has(cacheKey)) return packageDirCache.get(cacheKey);
  const resolved = resolvePackageDirUncached(resolvedRoot, name);
  if (!resolved) {
    throw new Error(
      `Cannot resolve package "${name}" from ${resolvedRoot}. Set SOCKETIO_NODE_REF_ROOT (and SOCKETIO_NODE_REF_ROOT_810 for redis-adapter 8.1.0).`
    );
  }
  packageDirCache.set(cacheKey, resolved);
  return resolved;
}

export function requireFrom(root, spec) {
  const req = createRequire(path.join(root, "__probe__.cjs"));
  try {
    if (KNOWN_PACKAGES.has(spec)) {
      return req(packageDir(root, spec));
    }
    return req(spec);
  } catch (error) {
    throw new Error(
      `Cannot resolve "${spec}" from ${root} (set SOCKETIO_NODE_REF_ROOT / SOCKETIO_NODE_REF_ROOT_810): ${error.message}`
    );
  }
}

export function packageVersion(root, name) {
  const file = path.join(packageDir(root, name), "package.json");
  if (!fs.existsSync(file)) {
    throw new Error(`Missing package.json for ${name} under ${root}`);
  }
  return JSON.parse(fs.readFileSync(file, "utf8")).version;
}

const fileLinesCache = new Map();

function linesFor(file) {
  if (!fileLinesCache.has(file)) {
    fileLinesCache.set(file, fs.readFileSync(file, "utf8").split(/\r?\n/));
  }
  return fileLinesCache.get(file);
}

export function citation({ root, pkg, version, rel, needle, endNeedle, label }) {
  const base = root ? packageDir(root, pkg) : pkg;
  const displayPkg = label || `${pkg}@${version}`;
  const file = path.join(base, rel);
  const lines = linesFor(file);
  const start = lines.findIndex((line) => line.includes(needle));
  if (start === -1) {
    throw new Error(`Citation needle not found in ${file}: ${needle}`);
  }
  let end = start;
  if (endNeedle) {
    const found = lines.findIndex((line, index) => index >= start && line.includes(endNeedle));
    if (found === -1) {
      throw new Error(`Citation end needle not found in ${file}: ${endNeedle}`);
    }
    end = found;
  }
  const range = start === end ? `${start + 1}` : `${start + 1}-${end + 1}`;
  return `${displayPkg}:${rel}:${range}`;
}

export function citeAll(specs) {
  return specs.map((spec) => citation(spec));
}

function stableNormalize(value) {
  if (Array.isArray(value)) {
    return value.map((item) => (item === undefined ? null : stableNormalize(item)));
  }
  if (value && typeof value === "object") {
    if (typeof value.toJSON === "function") {
      return stableNormalize(value.toJSON());
    }
    const out = {};
    for (const key of Object.keys(value).sort()) {
      const item = value[key];
      if (item !== undefined) {
        out[key] = stableNormalize(item);
      }
    }
    return out;
  }
  return value;
}

export function stableStringify(value) {
  return `${JSON.stringify(stableNormalize(value), null, 2)}\n`;
}

export function writeFixture(file, value) {
  fs.mkdirSync(path.dirname(file), { recursive: true });
  fs.writeFileSync(file, stableStringify(value), "utf8");
}

export function sha256File(file) {
  return crypto.createHash("sha256").update(fs.readFileSync(file)).digest("hex");
}

export function sha256Hex(value) {
  return crypto.createHash("sha256").update(value).digest("hex");
}

export function hex(value) {
  return Buffer.from(value).toString("hex");
}

export function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export function withTimeout(promise, ms, label) {
  let timer;
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`Timed out after ${ms}ms: ${label}`)), ms);
  });
  return Promise.race([promise, timeout]).finally(() => clearTimeout(timer));
}

export async function waitFor(predicate, { timeout = 3000, interval = 10, label = "condition" } = {}) {
  const started = Date.now();
  for (;;) {
    const value = await predicate();
    if (value) return value;
    if (Date.now() - started > timeout) {
      throw new Error(`Timed out after ${timeout}ms waiting for ${label}`);
    }
    await sleep(interval);
  }
}

export function listenHttpServer(server) {
  return new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      server.removeListener("error", reject);
      resolve(server.address().port);
    });
  });
}

export function closeHttpServer(server, sockets = []) {
  for (const socket of sockets) {
    try {
      socket.destroy();
    } catch {
      // ignore already-closed sockets
    }
  }
  return new Promise((resolve) => {
    if (!server.listening) return resolve();
    server.close(() => resolve());
    if (typeof server.closeAllConnections === "function") {
      server.closeAllConnections();
    }
  });
}

export function errorShape(error) {
  if (!error) return null;
  return {
    name: error.name || null,
    message: error.message || String(error),
    isError: error instanceof Error,
    code: error.code === undefined ? null : error.code,
  };
}

export function sortedUnique(values) {
  return [...new Set(values)].sort();
}
