#!/usr/bin/env node
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { spawn, spawnSync } from "node:child_process";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const interopPackageJson = path.join(root, "tests", "interop", "package.json");
const interopNodeModules = path.join(root, "tests", "interop", "node_modules");
const csharpProject = path.join(root, "benchmarks", "SocketIoServer.BenchServer", "SocketIoServer.BenchServer.csproj");
const csharpDll = path.join(root, "benchmarks", "SocketIoServer.BenchServer", "bin", "Release", "net10.0", "SocketIoServer.BenchServer.dll");
const nodeServerScript = path.join(root, "benchmarks", "node-bench-server.mjs");
const defaultOutput = path.join(root, "benchmarks", "results", "benchmark-latest.json");

if (!fs.existsSync(interopNodeModules)) {
  console.error("Missing tests/interop/node_modules. Run: npm ci --prefix tests/interop");
  process.exit(1);
}

const requireInterop = createRequire(interopPackageJson);
const { io } = requireInterop("socket.io-client-4-8-4");

function readArg(name, fallback) {
  const index = process.argv.indexOf(name);
  return index >= 0 && process.argv[index + 1] ? process.argv[index + 1] : fallback;
}

const TRIALS = Number.parseInt(readArg("--trials", "5"), 10);
if (!Number.isInteger(TRIALS) || TRIALS < 1) {
  console.error("--trials must be a positive integer");
  process.exit(1);
}

const serverSelection = readArg("--server", "both");
if (!["both", "csharp", "node"].includes(serverSelection)) {
  console.error("--server must be one of: both, csharp, node");
  process.exit(1);
}

const outputPath = path.resolve(readArg("--output", defaultOutput));

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const nowMs = () => performance.now();
const buffersEqual = (actual, expected) =>
  Buffer.isBuffer(actual) && Buffer.isBuffer(expected) && actual.equals(expected);
const bytesToMB = (value) => Number((value / (1024 * 1024)).toFixed(3));
const median = (values) => {
  const sorted = [...values].sort((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  return sorted.length % 2 === 0 ? (sorted[mid - 1] + sorted[mid]) / 2 : sorted[mid];
};
const percentile = (sorted, p) => {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1));
  return sorted[idx];
};

function runCapture(command, args, timeout = 60000) {
  const result = spawnSync(command, args, { cwd: root, encoding: "utf8", timeout });
  return {
    status: result.status,
    stdout: (result.stdout || "").trim(),
    stderr: (result.stderr || "").trim(),
  };
}

function buildCSharpServer() {
  const build = spawnSync("dotnet", ["build", csharpProject, "-c", "Release", "--nologo", "-v:q"], {
    cwd: root,
    encoding: "utf8",
    timeout: 180000,
  });
  if (build.status !== 0) {
    throw new Error(`Failed to build C# benchmark server:\n${build.stdout}\n${build.stderr}`);
  }
}

function startServer(kind) {
  const command = kind === "csharp" ? "dotnet" : process.execPath;
  const args = kind === "csharp" ? [csharpDll] : [nodeServerScript];
  const child = spawn(command, args, {
    cwd: root,
    env: { ...process.env, ASPNETCORE_ENVIRONMENT: "Production" },
    stdio: ["ignore", "pipe", "pipe"],
  });

  return new Promise((resolve, reject) => {
    let stdout = "";
    let stderr = "";
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error(`${kind} server did not become ready in time:\n${stdout}\n${stderr}`));
    }, 30000);
    const onData = (chunk) => {
      stdout += chunk.toString();
      const match = stdout.match(/BENCH_READY (\d+)/);
      if (match) {
        clearTimeout(timer);
        resolve({ kind, child, port: Number(match[1]), stdout });
      }
    };
    child.stdout.on("data", onData);
    child.stderr.on("data", (chunk) => {
      stderr += chunk.toString();
    });
    child.once("error", (error) => {
      clearTimeout(timer);
      reject(error);
    });
    child.once("exit", (code, signal) => {
      clearTimeout(timer);
      reject(new Error(`${kind} server exited before ready (code=${code}, signal=${signal}):\n${stdout}\n${stderr}`));
    });
  }).then((server) => {
    server.child.removeAllListeners("exit");
    return server;
  });
}

async function stopServer(server) {
  if (!server || server.child.exitCode !== null) return;
  await new Promise((resolve) => {
    const child = server.child;
    const timeout = setTimeout(() => {
      if (child.exitCode === null) child.kill("SIGKILL");
      resolve();
    }, 5000);
    child.once("exit", () => {
      clearTimeout(timeout);
      resolve();
    });
    child.kill("SIGTERM");
  });
}

function connectClient(port, transport = "websocket") {
  return new Promise((resolve, reject) => {
    const socket = io(`http://127.0.0.1:${port}`, {
      path: "/socket.io/",
      transports: [transport],
      upgrade: false,
      reconnection: false,
      forceNew: true,
      perMessageDeflate: false,
      timeout: 10000,
    });
    const timer = setTimeout(() => {
      socket.close();
      reject(new Error("client connect timeout"));
    }, 10000);
    socket.once("connect", () => {
      clearTimeout(timer);
      resolve(socket);
    });
    socket.once("connect_error", (error) => {
      clearTimeout(timer);
      socket.close();
      reject(error);
    });
  });
}

function emitAck(socket, event, args, timeoutMs = 30000) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`${event} ack timeout`)), timeoutMs);
    socket.emit(event, ...args, (...ackArgs) => {
      clearTimeout(timer);
      resolve(ackArgs);
    });
  });
}

async function closeSockets(sockets) {
  for (const socket of sockets) {
    try {
      socket.disconnect();
    } catch {
      // best-effort cleanup between trials
    }
  }
  if (sockets.length > 0) await sleep(25);
}

async function requestMemory(port, reset) {
  const response = await fetch(
    `http://127.0.0.1:${port}/bench-memory${reset ? "?reset=true" : ""}`,
    { signal: AbortSignal.timeout(5000) },
  );
  if (!response.ok) {
    throw new Error(`bench-memory HTTP ${response.status}`);
  }
  return response.json();
}

async function measureMemory(port, kind, run) {
  const before = await requestMemory(port, true);
  const result = await run();
  const after = await requestMemory(port, false);
  const baselineRssBytes = before.rssBytes ?? 0;
  const peakRssBytes = after.peakRssBytes ?? after.rssBytes ?? baselineRssBytes;
  const memory = {
    rssBaselineMB: bytesToMB(baselineRssBytes),
    rssPeakMB: bytesToMB(peakRssBytes),
    rssDeltaMB: bytesToMB(Math.max(0, peakRssBytes - baselineRssBytes)),
  };
  if (kind === "csharp") {
    memory.gcHeapPeakMB = bytesToMB(after.peakGcHeapBytes ?? after.gcHeapBytes ?? 0);
    memory.allocatedMB = bytesToMB(after.allocatedBytes ?? 0);
    memory.gcCollections = [
      after.gen0Collections ?? 0,
      after.gen1Collections ?? 0,
      after.gen2Collections ?? 0,
    ];
  } else {
    memory.heapUsedPeakMB = bytesToMB(after.peakHeapUsedBytes ?? after.heapUsedBytes ?? 0);
    memory.externalPeakMB = bytesToMB(after.peakExternalBytes ?? after.externalBytes ?? 0);
    memory.arrayBuffersPeakMB = bytesToMB(
      after.peakArrayBuffersBytes ?? after.arrayBuffersBytes ?? 0,
    );
  }
  return { ...result, ...memory, memory: { before, after } };
}

async function handshakeTrial(port, count = 200) {
  let sockets = [];
  try {
    const start = nowMs();
    sockets = await Promise.all(Array.from({ length: count }, () => connectClient(port)));
    const elapsedMs = nowMs() - start;
    return {
      count,
      elapsedMs,
      connectionsPerSec: count / (elapsedMs / 1000),
    };
  } finally {
    await closeSockets(sockets);
  }
}

async function echoLatencyTrial(port, payload, ops = 2000, transport = "websocket") {
  const socket = await connectClient(port, transport);
  try {
    const warmup = transport === "polling" ? 20 : 200;
    for (let i = 0; i < warmup; i += 1) {
      await emitAck(socket, "echo", [payload]);
    }
    const latencies = [];
    const start = nowMs();
    for (let i = 0; i < ops; i += 1) {
      const t0 = nowMs();
      const ack = await emitAck(socket, "echo", [payload]);
      latencies.push(nowMs() - t0);
      if (ack[0] !== payload) throw new Error("echo payload mismatch");
    }
    const elapsedMs = nowMs() - start;
    latencies.sort((a, b) => a - b);
    return {
      ops,
      elapsedMs,
      opsPerSec: ops / (elapsedMs / 1000),
      p50Ms: percentile(latencies, 50),
      p95Ms: percentile(latencies, 95),
      p99Ms: percentile(latencies, 99),
    };
  } finally {
    await closeSockets([socket]);
  }
}

async function echoLoadTrial(
  port,
  {
    clients,
    windowSize,
    totalOps,
    payload,
    compare = (actual, expected) => actual === expected,
  },
) {
  const sockets = await Promise.all(Array.from({ length: clients }, () => connectClient(port)));
  try {
    const perClient = Math.floor(totalOps / clients);
    const actualOps = perClient * clients;
    const latencies = [];
    const start = nowMs();
    await Promise.all(
      sockets.map(
        (socket) =>
          new Promise((resolve, reject) => {
            let sent = 0;
            let done = 0;
            const sendOne = () => {
              if (sent >= perClient) return;
              sent += 1;
              const t0 = nowMs();
              socket.emit("echo", payload, (response) => {
                latencies.push(nowMs() - t0);
                if (!compare(response, payload)) {
                  reject(new Error("echo payload mismatch"));
                  return;
                }
                done += 1;
                if (done === perClient) resolve();
                else sendOne();
              });
            };
            for (let i = 0; i < Math.min(windowSize, perClient); i += 1) sendOne();
          }),
      ),
    );
    const elapsedMs = nowMs() - start;
    latencies.sort((a, b) => a - b);
    return {
      clients,
      windowSize,
      ops: actualOps,
      elapsedMs,
      opsPerSec: actualOps / (elapsedMs / 1000),
      p50Ms: percentile(latencies, 50),
      p95Ms: percentile(latencies, 95),
      p99Ms: percentile(latencies, 99),
    };
  } finally {
    await closeSockets(sockets);
  }
}

function createLatencySampler(limit = 50000) {
  const values = [];
  let seen = 0;
  let seed = 0x9e3779b9;
  const random = () => {
    seed ^= seed << 13;
    seed ^= seed >>> 17;
    seed ^= seed << 5;
    return (seed >>> 0) / 4294967296;
  };
  return {
    add(value) {
      seen += 1;
      if (values.length < limit) {
        values.push(value);
        return;
      }
      const index = Math.floor(random() * seen);
      if (index < limit) values[index] = value;
    },
    summary() {
      const sorted = [...values].sort((a, b) => a - b);
      return {
        p50Ms: percentile(sorted, 50),
        p95Ms: percentile(sorted, 95),
        p99Ms: percentile(sorted, 99),
        samples: sorted.length,
        seen,
      };
    },
  };
}

async function stressEchoTrial(
  port,
  { clients = 64, windowSize = 16, durationMs = 5000, payload = "s".repeat(64) } = {},
) {
  const sockets = await Promise.all(Array.from({ length: clients }, () => connectClient(port)));
  const sampler = createLatencySampler(50000);
  let completed = 0;
  let errors = 0;
  let elapsedMs = 0;
  const started = nowMs();
  const deadline = started + durationMs;
  let safetyTimer = null;
  const safety = new Promise((_, reject) => {
    safetyTimer = setTimeout(
      () => reject(new Error("stress echo timeout")),
      durationMs + 15000,
    );
  });
  try {
    await Promise.race([
      Promise.all(
        sockets.map(
          (socket) =>
            new Promise((resolve) => {
              let inFlight = 0;
              let stopped = false;
              const finishIfIdle = () => {
                if (!stopped && inFlight === 0 && nowMs() >= deadline) {
                  stopped = true;
                  resolve();
                }
              };
              const sendOne = () => {
                if (stopped) return;
                if (nowMs() >= deadline) {
                  finishIfIdle();
                  return;
                }
                inFlight += 1;
                const t0 = nowMs();
                socket.emit("echo", payload, (response) => {
                  inFlight -= 1;
                  completed += 1;
                  sampler.add(nowMs() - t0);
                  if (response !== payload) errors += 1;
                  if (nowMs() >= deadline) {
                    if (inFlight === 0) {
                      stopped = true;
                      resolve();
                    }
                    return;
                  }
                  sendOne();
                });
              };
              for (let i = 0; i < Math.min(windowSize, 64); i += 1) sendOne();
              finishIfIdle();
            }),
        ),
      ),
      safety,
    ]);
    elapsedMs = nowMs() - started;
  } finally {
    clearTimeout(safetyTimer);
    await closeSockets(sockets);
  }

  const latency = sampler.summary();
  return {
    clients,
    windowSize,
    durationMs,
    ops: completed,
    errors,
    elapsedMs,
    opsPerSec: completed / (elapsedMs / 1000),
    ...latency,
  };
}

async function broadcastTrial(port, { clients, messages, payload }) {
  const sockets = await Promise.all(Array.from({ length: clients }, () => connectClient(port)));
  try {
    await Promise.all(sockets.map((socket) => emitAck(socket, "join", ["bench"])));
    let remaining = clients * messages;
    let resolveDelivered;
    let rejectDelivered;
    const delivered = new Promise((resolve, reject) => {
      resolveDelivered = resolve;
      rejectDelivered = reject;
    });
    const timeout = setTimeout(() => rejectDelivered(new Error("broadcast delivery timeout")), 30000);
    sockets.forEach((socket) => {
      socket.on("bench-broadcast", () => {
        remaining -= 1;
        if (remaining === 0) {
          clearTimeout(timeout);
          resolveDelivered();
        }
      });
    });
    const start = nowMs();
    await emitAck(sockets[0], "broadcast", [messages, payload]);
    await delivered;
    const elapsedMs = nowMs() - start;
    const deliveries = clients * messages;
    return {
      clients,
      messages,
      deliveries,
      elapsedMs,
      deliveriesPerSec: deliveries / (elapsedMs / 1000),
    };
  } finally {
    await closeSockets(sockets);
  }
}

function summarize(trials, keys) {
  const summary = {};
  for (const key of keys) {
    const values = trials
      .map((trial) => trial[key])
      .filter((value) => typeof value === "number" && Number.isFinite(value));
    if (values.length > 0) {
      summary[key] = median(values);
    }
  }
  return summary;
}

async function benchmarkServer(kind) {
  const server = await startServer(kind);
  console.log(`[benchmark] ${kind} server ready on 127.0.0.1:${server.port}`);
  try {
    const port = server.port;
    const warmupSockets = await Promise.all(Array.from({ length: 50 }, () => connectClient(port)));
    await closeSockets(warmupSockets);
    await echoLatencyTrial(port, "w".repeat(64), 500);
    await echoLatencyTrial(port, "w".repeat(64), 20, "polling");
    await echoLoadTrial(port, { clients: 16, windowSize: 16, totalOps: 4000, payload: "w".repeat(64) });
    await echoLoadTrial(port, { clients: 1, windowSize: 1, totalOps: 20, payload: "w".repeat(64 * 1024) });
    await echoLoadTrial(port, {
      clients: 1,
      windowSize: 1,
      totalOps: 10,
      payload: Buffer.alloc(64 * 1024, 0x61),
      compare: buffersEqual,
    });
    await broadcastTrial(port, { clients: 32, messages: 50, payload: "w".repeat(32) });
    await stressEchoTrial(port, {
      clients: 8,
      windowSize: 8,
      durationMs: 300,
      payload: "w".repeat(64),
    });

    const runMeasured = (run) => measureMemory(port, kind, run);
    const handshake = [];
    const latency = [];
    const pollingEcho = [];
    const echo64 = [];
    const echo4k = [];
    const echo64k = [];
    const echoBinary64k = [];
    const broadcast = [];
    const stressEcho = [];
    const stressBroadcast = [];

    for (let i = 0; i < TRIALS; i += 1) {
      handshake.push(await runMeasured(() => handshakeTrial(port, 200)));
      latency.push(await runMeasured(() => echoLatencyTrial(port, "x".repeat(64), 2000)));
      pollingEcho.push(
        await runMeasured(() => echoLatencyTrial(port, "x".repeat(64), 500, "polling")),
      );
      echo64.push(
        await runMeasured(() =>
          echoLoadTrial(port, {
            clients: 32,
            windowSize: 32,
            totalOps: 48000,
            payload: "x".repeat(64),
          }),
        ),
      );
      echo4k.push(
        await runMeasured(() =>
          echoLoadTrial(port, {
            clients: 16,
            windowSize: 16,
            totalOps: 8000,
            payload: "y".repeat(4096),
          }),
        ),
      );
      echo64k.push(
        await runMeasured(() =>
          echoLoadTrial(port, {
            clients: 8,
            windowSize: 8,
            totalOps: 800,
            payload: "z".repeat(64 * 1024),
          }),
        ),
      );
      echoBinary64k.push(
        await runMeasured(() =>
          echoLoadTrial(port, {
            clients: 8,
            windowSize: 8,
            totalOps: 400,
            payload: Buffer.alloc(64 * 1024, 0x62),
            compare: buffersEqual,
          }),
        ),
      );
      broadcast.push(
        await runMeasured(() =>
          broadcastTrial(port, {
            clients: 64,
            messages: 200,
            payload: "b".repeat(128),
          }),
        ),
      );
      console.log(`[benchmark] ${kind} trial ${i + 1}/${TRIALS} complete`);
    }

    const stressTrials = Math.min(TRIALS, 3);
    for (let i = 0; i < stressTrials; i += 1) {
      stressEcho.push(
        await runMeasured(() =>
          stressEchoTrial(port, {
            clients: 64,
            windowSize: 16,
            durationMs: 5000,
            payload: "s".repeat(64),
          }),
        ),
      );
      stressBroadcast.push(
        await runMeasured(() =>
          broadcastTrial(port, {
            clients: 128,
            messages: 500,
            payload: "p".repeat(256),
          }),
        ),
      );
      console.log(`[benchmark] ${kind} stress trial ${i + 1}/${stressTrials} complete`);
    }

    const memoryKeys = [
      "rssPeakMB",
      "rssDeltaMB",
      "gcHeapPeakMB",
      "allocatedMB",
      "heapUsedPeakMB",
      "externalPeakMB",
      "arrayBuffersPeakMB",
    ];
    return {
      handshake: {
        trials: handshake,
        summary: summarize(handshake, ["count", "elapsedMs", "connectionsPerSec", ...memoryKeys]),
      },
      echoLatency: {
        trials: latency,
        summary: summarize(latency, ["ops", "elapsedMs", "opsPerSec", "p50Ms", "p95Ms", "p99Ms", ...memoryKeys]),
      },
      pollingEcho: {
        trials: pollingEcho,
        summary: summarize(pollingEcho, ["ops", "elapsedMs", "opsPerSec", "p50Ms", "p95Ms", "p99Ms", ...memoryKeys]),
      },
      echo64B: {
        trials: echo64,
        summary: summarize(echo64, ["clients", "windowSize", "ops", "elapsedMs", "opsPerSec", "p50Ms", "p95Ms", "p99Ms", ...memoryKeys]),
      },
      echo4KiB: {
        trials: echo4k,
        summary: summarize(echo4k, ["clients", "windowSize", "ops", "elapsedMs", "opsPerSec", "p50Ms", "p95Ms", "p99Ms", ...memoryKeys]),
      },
      echo64KiB: {
        trials: echo64k,
        summary: summarize(echo64k, ["clients", "windowSize", "ops", "elapsedMs", "opsPerSec", "p50Ms", "p95Ms", "p99Ms", ...memoryKeys]),
      },
      echoBinary64KiB: {
        trials: echoBinary64k,
        summary: summarize(echoBinary64k, ["clients", "windowSize", "ops", "elapsedMs", "opsPerSec", "p50Ms", "p95Ms", "p99Ms", ...memoryKeys]),
      },
      broadcast: {
        trials: broadcast,
        summary: summarize(broadcast, ["clients", "messages", "deliveries", "elapsedMs", "deliveriesPerSec", ...memoryKeys]),
      },
      stressEcho: {
        trials: stressEcho,
        summary: summarize(stressEcho, ["clients", "windowSize", "durationMs", "ops", "errors", "elapsedMs", "opsPerSec", "p50Ms", "p95Ms", "p99Ms", "seen", ...memoryKeys]),
      },
      stressBroadcast: {
        trials: stressBroadcast,
        summary: summarize(stressBroadcast, ["clients", "messages", "deliveries", "elapsedMs", "deliveriesPerSec", ...memoryKeys]),
      },
    };
  } finally {
    await stopServer(server);
  }
}

function readPackageVersion(name) {
  const file = path.join(interopNodeModules, name, "package.json");
  return JSON.parse(fs.readFileSync(file, "utf8")).version;
}

async function main() {
  for (const name of ["socket.io-4-8-4", "socket.io-client-4-8-4"]) {
    if (!fs.existsSync(path.join(interopNodeModules, name, "package.json"))) {
      throw new Error(`Missing ${name} in tests/interop/node_modules. Run: npm ci --prefix tests/interop`);
    }
  }

  if (serverSelection !== "node") {
    buildCSharpServer();
  }

  const results = {};
  if (serverSelection !== "node") {
    results.csharp = await benchmarkServer("csharp");
  }
  if (serverSelection !== "csharp") {
    results.node = await benchmarkServer("node");
  }

  const gitHead = runCapture("git", ["rev-parse", "--short", "HEAD"]);
  const gitStatus = runCapture("git", ["status", "--porcelain"]);
  const dotnetVersion = runCapture("dotnet", ["--version"]);
  const cpu = os.cpus()[0];
  const report = {
    meta: {
      dateUtc: new Date().toISOString(),
      platform: `${os.platform()} ${os.release()} (${os.arch()})`,
      cpuModel: cpu ? cpu.model.trim() : "unknown",
      cpuCount: os.cpus().length,
      totalMemoryBytes: os.totalmem(),
      nodeVersion: process.version,
      dotnetVersion: dotnetVersion.stdout,
      csharpTargetFramework: "net10.0",
      csharpServer: "SocketIoServer.AspNetCore UseSocketIo (Release)",
      nodeServer: "socket.io-4-8-4 (Node.js)",
      nodeSocketIoVersion: readPackageVersion("socket.io-4-8-4"),
      nodeSocketIoClientVersion: readPackageVersion("socket.io-client-4-8-4"),
      gitBaseCommit: gitHead.stdout,
      gitDirty: gitStatus.stdout.length > 0,
      trials: TRIALS,
      stressTrials: Math.min(TRIALS, 3),
      transport: "websocket (+ pollingEcho over HTTP long-polling)",
      endpoint: "127.0.0.1 (loopback)",
      compression: "disabled (perMessageDeflate/httpCompression false)",
      maxHttpBufferSize: 1_000_000,
      memoryMeasurement:
        "server-side /bench-memory baseline/peak sampling every 50ms: C# Environment.WorkingSet + GC counters; Node process.memoryUsage()",
    },
    workloads: {
      handshake: "200 concurrent WebSocket Socket.IO connections; time from first connect() call until all connected",
      echoLatency: "1 client, 2000 sequential echo ACK round trips, 64-byte string payload",
      pollingEcho: "1 client over HTTP long-polling (upgrade disabled), 500 sequential echo ACK round trips, 64-byte string payload",
      echo64B: "32 clients, window 32 in-flight, 48000 total echo ACK round trips, 64-byte string payload",
      echo4KiB: "16 clients, window 16 in-flight, 8000 total echo ACK round trips, 4 KiB string payload",
      echo64KiB: "8 clients, window 8 in-flight, 800 total echo ACK round trips, 64 KiB string payload",
      echoBinary64KiB: "8 clients, window 8 in-flight, 400 total echo ACK round trips, 64 KiB binary payload",
      broadcast: "64 clients joined room 'bench', 1 trigger emits 200 room broadcasts; time until all 12800 deliveries observed",
      stressEcho: "64 clients, window 16 in-flight, sustained 5-second echo ACK flood, 64-byte string payload; records ops/s, errors and latency samples",
      stressBroadcast: "128 clients joined room 'bench', 1 trigger emits 500 room broadcasts (64000 deliveries), 256-byte payload",
    },
    results,
  };

  fs.mkdirSync(path.dirname(outputPath), { recursive: true });
  fs.writeFileSync(outputPath, `${JSON.stringify(report, null, 2)}\n`, "utf8");

  const memoryText = (summary) =>
    `rssPeak=${summary.rssPeakMB.toFixed(1)} MB (+${summary.rssDeltaMB.toFixed(1)} MB)`;
  const printSummary = (label, data) => {
    console.log(`\n[${label}]`);
    console.log(`handshake: ${data.handshake.summary.connectionsPerSec.toFixed(1)} conn/s (${data.handshake.summary.elapsedMs.toFixed(1)} ms), ${memoryText(data.handshake.summary)}`);
    console.log(`echoLatency: p50=${data.echoLatency.summary.p50Ms.toFixed(3)} ms p95=${data.echoLatency.summary.p95Ms.toFixed(3)} ms p99=${data.echoLatency.summary.p99Ms.toFixed(3)} ms, ${data.echoLatency.summary.opsPerSec.toFixed(0)} ops/s, ${memoryText(data.echoLatency.summary)}`);
    console.log(`pollingEcho: p50=${data.pollingEcho.summary.p50Ms.toFixed(3)} ms p95=${data.pollingEcho.summary.p95Ms.toFixed(3)} ms p99=${data.pollingEcho.summary.p99Ms.toFixed(3)} ms, ${data.pollingEcho.summary.opsPerSec.toFixed(0)} ops/s, ${memoryText(data.pollingEcho.summary)}`);
    console.log(`echo64B: ${data.echo64B.summary.opsPerSec.toFixed(0)} ops/s, p50=${data.echo64B.summary.p50Ms.toFixed(3)} ms p95=${data.echo64B.summary.p95Ms.toFixed(3)} ms p99=${data.echo64B.summary.p99Ms.toFixed(3)} ms, ${memoryText(data.echo64B.summary)}`);
    console.log(`echo4KiB: ${data.echo4KiB.summary.opsPerSec.toFixed(0)} ops/s, p50=${data.echo4KiB.summary.p50Ms.toFixed(3)} ms p95=${data.echo4KiB.summary.p95Ms.toFixed(3)} ms p99=${data.echo4KiB.summary.p99Ms.toFixed(3)} ms, ${memoryText(data.echo4KiB.summary)}`);
    console.log(`echo64KiB: ${data.echo64KiB.summary.opsPerSec.toFixed(0)} ops/s, p50=${data.echo64KiB.summary.p50Ms.toFixed(3)} ms p95=${data.echo64KiB.summary.p95Ms.toFixed(3)} ms p99=${data.echo64KiB.summary.p99Ms.toFixed(3)} ms, ${memoryText(data.echo64KiB.summary)}`);
    console.log(`echoBinary64KiB: ${data.echoBinary64KiB.summary.opsPerSec.toFixed(0)} ops/s, p50=${data.echoBinary64KiB.summary.p50Ms.toFixed(3)} ms p95=${data.echoBinary64KiB.summary.p95Ms.toFixed(3)} ms p99=${data.echoBinary64KiB.summary.p99Ms.toFixed(3)} ms, ${memoryText(data.echoBinary64KiB.summary)}`);
    console.log(`broadcast: ${data.broadcast.summary.deliveriesPerSec.toFixed(0)} deliveries/s (${data.broadcast.summary.elapsedMs.toFixed(1)} ms), ${memoryText(data.broadcast.summary)}`);
    console.log(`stressEcho: ${data.stressEcho.summary.opsPerSec.toFixed(0)} ops/s, errors=${data.stressEcho.summary.errors}, p50=${data.stressEcho.summary.p50Ms.toFixed(3)} ms p95=${data.stressEcho.summary.p95Ms.toFixed(3)} ms p99=${data.stressEcho.summary.p99Ms.toFixed(3)} ms, ${memoryText(data.stressEcho.summary)}`);
    console.log(`stressBroadcast: ${data.stressBroadcast.summary.deliveriesPerSec.toFixed(0)} deliveries/s (${data.stressBroadcast.summary.elapsedMs.toFixed(1)} ms), ${memoryText(data.stressBroadcast.summary)}`);
  };
  if (results.csharp) printSummary("C# (.NET 10)", results.csharp);
  if (results.node) printSummary("Node.js (socket.io 4.8.4)", results.node);
  console.log(`\nResults written to ${outputPath}`);
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
