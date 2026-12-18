import { spawn, spawnSync } from "node:child_process";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  statSync,
} from "node:fs";
import { dirname, join, relative } from "node:path";
import process from "node:process";
import {
  HERE,
  INTEROP_DIR,
  REPO_ROOT,
  TMP_ROOT,
  httpJson,
  requestJson,
  sleep,
  tailText,
  waitFor,
} from "./runtime.mjs";

const DOTNET_BIN = process.env.SOCKETIO_DOTNET_BIN || "dotnet";
const TESTHOST_DIR = join(REPO_ROOT, "tests", "SocketIoServer.TestHost");
const TESTHOST_CSPROJ = join(TESTHOST_DIR, "SocketIoServer.TestHost.csproj");
const TESTHOST_DLL = join(TESTHOST_DIR, "bin", "Debug", "net10.0", "SocketIoServer.TestHost.dll");
export const NODE_PEER_SCRIPT = join(HERE, "node-peer.mjs");

const activeChildren = new Map();
const spawnHistory = [];
let cleanupHandlersInstalled = false;

function installCleanupHandlers() {
  if (cleanupHandlersInstalled) {
    return;
  }
  cleanupHandlersInstalled = true;
  process.on("exit", () => {
    for (const rec of activeChildren.values()) {
      try {
        rec.child.kill("SIGKILL");
      } catch {
        // ignore
      }
    }
  });
  const handleSignal = (signal) => {
    void shutdownAllChildren({ graceMs: 1000 }).finally(() => {
      process.exit(signal === "SIGINT" ? 130 : 143);
    });
  };
  process.on("SIGINT", () => handleSignal("SIGINT"));
  process.on("SIGTERM", () => handleSignal("SIGTERM"));
}

export function createRunTempDir() {
  mkdirSync(TMP_ROOT, { recursive: true });
  return mkdtempSync(join(TMP_ROOT, "run-"));
}

export function removeTempDir(directory) {
  try {
    rmSync(directory, { recursive: true, force: true });
  } catch {
    // ignore
  }
}

export function spawnTracked(name, command, args, { env = {}, cwd = REPO_ROOT } = {}) {
  installCleanupHandlers();
  const child = spawn(command, args, {
    cwd,
    env: { ...process.env, ...env },
    stdio: ["ignore", "pipe", "pipe"],
  });
  const rec = {
    name,
    command,
    args,
    pid: child.pid ?? null,
    child,
    exited: false,
    exitCode: null,
    signal: null,
    spawnError: null,
    stdout: "",
    stderr: "",
    startedAt: Date.now(),
  };
  child.stdout?.on("data", (chunk) => {
    rec.stdout = tailText(rec.stdout, chunk.toString());
  });
  child.stderr?.on("data", (chunk) => {
    rec.stderr = tailText(rec.stderr, chunk.toString());
  });
  rec.exitPromise = new Promise((resolve) => {
    child.once("exit", (code, signal) => {
      rec.exited = true;
      rec.exitCode = code;
      rec.signal = signal;
      if (rec.pid !== null) {
        activeChildren.delete(rec.pid);
      }
      resolve({ code, signal });
    });
    child.once("error", (error) => {
      rec.exited = true;
      rec.spawnError = String(error?.message || error);
      if (rec.pid !== null) {
        activeChildren.delete(rec.pid);
      }
      resolve({ error });
    });
  });
  if (rec.pid !== null) {
    activeChildren.set(rec.pid, rec);
  }
  spawnHistory.push(rec);
  return rec;
}

export function processLogs(rec) {
  const parts = [];
  if (rec.spawnError) {
    parts.push(`spawnError=${rec.spawnError}`);
  }
  if (rec.stdout) {
    parts.push(`stdout:\n${rec.stdout.trim()}`);
  }
  if (rec.stderr) {
    parts.push(`stderr:\n${rec.stderr.trim()}`);
  }
  return parts.join("\n") || "<no output>";
}

export async function stopProcess(rec, { graceMs = 2500 } = {}) {
  if (!rec || rec.exited) {
    return rec;
  }
  if (rec.spawnError) {
    return rec;
  }
  try {
    rec.child.kill("SIGTERM");
  } catch {
    // ignore
  }
  const timedOut = await Promise.race([
    rec.exitPromise.then(() => false),
    sleep(graceMs).then(() => true),
  ]);
  if (timedOut && !rec.exited) {
    try {
      rec.child.kill("SIGKILL");
    } catch {
      // ignore
    }
    await Promise.race([rec.exitPromise, sleep(2000)]);
  }
  return rec;
}

export async function shutdownAllChildren({ graceMs = 2000 } = {}) {
  const records = [...activeChildren.values()];
  await Promise.all(records.map((rec) => stopProcess(rec, { graceMs })));
  activeChildren.clear();
  return records.map(snapshotProcess);
}

export function snapshotProcess(rec) {
  return {
    name: rec.name,
    pid: rec.pid,
    exited: rec.exited,
    exitCode: rec.exitCode,
    signal: rec.signal,
    spawnError: rec.spawnError,
  };
}

export function getProcessHistory() {
  return spawnHistory.map(snapshotProcess);
}

export function getActiveChildPids() {
  return [...activeChildren.keys()];
}

function walkSourceFiles(directory, result = []) {
  for (const entry of readdirSync(directory, { withFileTypes: true })) {
    if (entry.name === "bin" || entry.name === "obj" || entry.name === "node_modules") {
      continue;
    }
    const full = join(directory, entry.name);
    if (entry.isDirectory()) {
      walkSourceFiles(full, result);
    } else if (entry.name.endsWith(".cs") || entry.name.endsWith(".csproj")) {
      result.push(full);
    }
  }
  return result;
}

export function ensureTestHostBuilt() {
  const needsBuild =
    !existsSync(TESTHOST_DLL) ||
    walkSourceFiles(TESTHOST_DIR).some((file) => statSync(file).mtimeMs > statSync(TESTHOST_DLL).mtimeMs);
  if (!needsBuild) {
    return TESTHOST_DLL;
  }
  const build = spawnSync(
    DOTNET_BIN,
    ["build", TESTHOST_CSPROJ, "--nologo", "-v", "quiet"],
    { cwd: REPO_ROOT, encoding: "utf8", timeout: 180000 },
  );
  if (build.error || build.status !== 0 || !existsSync(TESTHOST_DLL)) {
    throw new Error(
      `Failed to build SocketIoServer.TestHost (status=${build.status}, signal=${build.signal}, error=${
        build.error?.message || ""
      }).\nstdout:\n${build.stdout || ""}\nstderr:\n${build.stderr || ""}`,
    );
  }
  return TESTHOST_DLL;
}

async function waitForFile(filePath, { rec, timeoutMs = 20000, label }) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (rec.exited) {
      throw new Error(
        `${rec.name} exited before ready (code=${rec.exitCode}, signal=${rec.signal}).\n${processLogs(rec)}`,
      );
    }
    if (existsSync(filePath)) {
      const text = readFileSync(filePath, "utf8").trim();
      if (text.length > 0) {
        return text;
      }
    }
    await sleep(25);
  }
  throw new Error(
    `Timed out after ${timeoutMs}ms waiting for ${label || rec.name} ready file '${filePath}'.\n${processLogs(rec)}`,
  );
}

export async function startTestHost({
  mode = "gateway-device",
  redis,
  key = "socket.io",
  specific = false,
  requestsTimeout,
  tmpDir,
  extraArgs = [],
} = {}) {
  const dll = ensureTestHostBuilt();
  const readyFile = join(tmpDir, `testhost-${mode}-${process.pid}-${Date.now()}-${Math.random().toString(16).slice(2)}.ready`);
  const args = [dll, "--urls", "http://127.0.0.1:0", "--mode", mode, "--ready-file", readyFile];
  if (redis) {
    args.push("--redis-host", redis.host, "--redis-port", String(redis.port), "--redis-key", key);
    if (specific) {
      args.push("--redis-specific-response");
    }
    if (requestsTimeout !== undefined && requestsTimeout !== null) {
      args.push("--redis-requests-timeout", String(requestsTimeout));
    }
  }
  args.push(...extraArgs);
  const rec = spawnTracked(`testhost:${mode}`, DOTNET_BIN, args, { cwd: REPO_ROOT });
  try {
    const text = await waitForFile(readyFile, { rec, timeoutMs: 20000, label: "TestHost" });
    let url;
    try {
      url = new URL(text);
    } catch {
      throw new Error(`TestHost ready file contains invalid URL '${text}'.\n${processLogs(rec)}`);
    }
    const baseUrl = url.origin;
    const health = await requestJson(baseUrl, "/health", { timeoutMs: 5000 });
    if (health.status !== "ok") {
      throw new Error(`TestHost /health returned unexpected payload: ${JSON.stringify(health)}`);
    }
    const host = {
      baseUrl,
      port: url.port,
      readyFile,
      proc: rec,
      getJson(path, options = {}) {
        return requestJson(baseUrl, path, options);
      },
      postJson(path, body, options = {}) {
        return requestJson(baseUrl, path, { method: "POST", body, ...options });
      },
      deleteJson(path, body, options = {}) {
        return requestJson(baseUrl, path, { method: "DELETE", body, ...options });
      },
      http(path, options = {}) {
        return httpJson(baseUrl, path, options);
      },
      async emit(body, { timeoutMs = 8000 } = {}) {
        const initial = await requestJson(baseUrl, "/control/emit", { method: "POST", body, timeoutMs: 5000 });
        if (!initial.pending) {
          return initial;
        }
        const requestId = initial.requestId;
        return waitFor(
          async () => {
            const current = await requestJson(baseUrl, `/control/emit/${encodeURIComponent(requestId)}`, {
              timeoutMs: 5000,
            });
            return current.pending ? null : current;
          },
          { timeoutMs, label: `TestHost control emit ${requestId}` },
        );
      },
      state() {
        return requestJson(baseUrl, "/control/state", { timeoutMs: 8000 });
      },
      redisState() {
        return requestJson(baseUrl, "/control/redis", { timeoutMs: 4000 });
      },
      waitForState(predicate, options = {}) {
        return waitFor(
          async () => {
            const state = await host.state();
            return predicate(state) ? state : null;
          },
          { label: options.label || "TestHost state", timeoutMs: options.timeoutMs || 6000 },
        );
      },
      async stop({ graceMs = 3000 } = {}) {
        await stopProcess(rec, { graceMs });
        try {
          rmSync(readyFile, { force: true });
        } catch {
          // ignore
        }
        return snapshotProcess(rec);
      },
    };
    return host;
  } catch (error) {
    await stopProcess(rec, { graceMs: 1000 });
    try {
      rmSync(readyFile, { force: true });
    } catch {
      // ignore
    }
    throw error;
  }
}

export async function startNodePeer({
  socketIoAlias,
  adapterAlias,
  redis,
  key = "socket.io",
  specific = false,
  requestsTimeout = 3000,
  keyPrefix = "",
  tmpDir,
  extraArgs = [],
} = {}) {
  const readyFile = join(tmpDir, `node-peer-${Date.now()}-${Math.random().toString(16).slice(2)}.ready`);
  const args = [
    NODE_PEER_SCRIPT,
    "--socketio",
    socketIoAlias,
    "--adapter",
    adapterAlias,
    "--redis-host",
    redis.host,
    "--redis-port",
    String(redis.port),
    "--key",
    key,
    "--requests-timeout",
    String(requestsTimeout),
    "--ready-file",
    readyFile,
  ];
  if (specific) {
    args.push("--specific");
  }
  if (keyPrefix) {
    args.push("--key-prefix", keyPrefix);
  }
  args.push(...extraArgs);
  const rec = spawnTracked(`node-peer:${socketIoAlias}/${adapterAlias}`, process.execPath, args, {
    cwd: INTEROP_DIR,
  });
  try {
    const text = await waitForFile(readyFile, { rec, timeoutMs: 20000, label: "Node peer" });
    let ready;
    try {
      ready = JSON.parse(text);
    } catch {
      throw new Error(`Node peer ready file is not valid JSON: '${text}'.\n${processLogs(rec)}`);
    }
    if (!ready.url || !ready.port) {
      throw new Error(`Node peer ready payload missing url/port: ${text}`);
    }
    const baseUrl = ready.url;
    const initial = await requestJson(baseUrl, "/peer/state", { timeoutMs: 5000 });
    const peer = {
      baseUrl,
      port: ready.port,
      readyFile,
      proc: rec,
      initial,
      getJson(path, options = {}) {
        return requestJson(baseUrl, path, options);
      },
      postJson(path, body = {}, options = {}) {
        return requestJson(baseUrl, path, { method: "POST", body, ...options });
      },
      state() {
        return requestJson(baseUrl, "/peer/state", { timeoutMs: 5000 });
      },
      waitForState(predicate, options = {}) {
        return waitFor(
          async () => {
            const state = await peer.state();
            return predicate(state) ? state : null;
          },
          { label: options.label || "Node peer state", timeoutMs: options.timeoutMs || 6000 },
        );
      },
      freeze() {
        if (!rec.exited) {
          rec.child.kill("SIGSTOP");
        }
      },
      thaw() {
        if (!rec.exited) {
          rec.child.kill("SIGCONT");
        }
      },
      async stop({ graceMs = 2500 } = {}) {
        await stopProcess(rec, { graceMs });
        try {
          rmSync(readyFile, { force: true });
        } catch {
          // ignore
        }
        return snapshotProcess(rec);
      },
    };
    return peer;
  } catch (error) {
    await stopProcess(rec, { graceMs: 1000 });
    try {
      rmSync(readyFile, { force: true });
    } catch {
      // ignore
    }
    throw error;
  }
}

export function relativeToRepo(path) {
  return relative(REPO_ROOT, path);
}
