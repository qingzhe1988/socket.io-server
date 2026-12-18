import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { io } from "socket.io-client-4-8-4";
import { STEP_TIMEOUT_MS, waitFor } from "./tunnel-stream-host.mjs";

const TUNNEL_PATH = "/socket-tunnel";
const CONNECT_TIMEOUT_MS = 4000;

export function buildTunnelAuth(overrides = {}) {
  const fields = {
    id: `client-${randomUUID()}`,
    subdomain: null,
    hostname: "app.internal",
    port: 9443,
    authToken: "local-token",
    tls: true,
    rewriteHost: true,
    allowWildcard: false,
    authorization: { username: "demo", password: "secret" },
    protocol: "https:",
  };
  for (const [key, value] of Object.entries(overrides)) {
    fields[key] = value;
  }
  return fields;
}

export function createTunnelSocket(baseUrl, options = {}) {
  const { label = "tunnel", auth, query, extraHeaders } = options;
  const socket = io(baseUrl, {
    path: TUNNEL_PATH,
    transports: ["websocket"],
    reconnection: false,
    forceNew: true,
    timeout: CONNECT_TIMEOUT_MS,
    ...(auth !== undefined ? { auth } : {}),
    ...(query !== undefined ? { query } : {}),
    ...(extraHeaders !== undefined ? { extraHeaders } : {}),
  });
  const log = [];
  socket.on("connect", () => log.push({ type: "connect", id: socket.id, at: Date.now() }));
  socket.on("open", (info) => log.push({ type: "open", info, at: Date.now() }));
  socket.on("tunnel_error", (message) => log.push({ type: "tunnel_error", message, at: Date.now() }));
  socket.on("disconnect", (reason) => log.push({ type: "disconnect", reason, at: Date.now() }));
  socket.on("connect_error", (error) =>
    log.push({ type: "connect_error", message: error?.message ?? String(error), at: Date.now() })
  );
  return { socket, log, label };
}

export async function waitForTunnelOpen(harness, timeoutMs = STEP_TIMEOUT_MS) {
  await waitFor(
    () =>
      harness.log.some(
        (entry) => entry.type === "open" || entry.type === "tunnel_error" || entry.type === "disconnect"
      ),
    timeoutMs,
    `${harness.label} open/tunnel_error`
  );
  const open = harness.log.find((entry) => entry.type === "open");
  const error = harness.log.find((entry) => entry.type === "tunnel_error");
  if (!open) {
    throw new Error(`${harness.label} did not emit open: ${JSON.stringify(harness.log)}`);
  }
  if (error) {
    throw new Error(`${harness.label} emitted tunnel_error after open: ${error.message}`);
  }
  assert.ok(
    open.info && typeof open.info.subdomain === "string" && typeof open.info.clientDomain === "string",
    `${harness.label} open payload malformed: ${JSON.stringify(open.info)}`
  );
  return open.info;
}

export async function waitForTunnelRejection(harness, expectedMessage, timeoutMs = STEP_TIMEOUT_MS) {
  await waitFor(
    () => harness.log.some((entry) => entry.type === "disconnect"),
    timeoutMs,
    `${harness.label} disconnect`
  );
  const errorIndex = harness.log.findIndex((entry) => entry.type === "tunnel_error");
  const disconnectIndex = harness.log.findIndex((entry) => entry.type === "disconnect");
  assert.ok(errorIndex >= 0, `${harness.label} missing tunnel_error: ${JSON.stringify(harness.log)}`);
  assert.ok(
    errorIndex < disconnectIndex,
    `${harness.label} tunnel_error must precede disconnect: ${JSON.stringify(harness.log)}`
  );
  assert.equal(harness.log[errorIndex].message, expectedMessage, `${harness.label} tunnel_error message`);
  assert.equal(harness.log[disconnectIndex].reason, "io server disconnect", `${harness.label} disconnect reason`);
  assert.ok(!harness.log.some((entry) => entry.type === "open"), `${harness.label} must not emit open`);
  assert.equal(harness.socket.connected, false, `${harness.label} socket should be disconnected`);
  return { message: harness.log[errorIndex].message, reason: harness.log[disconnectIndex].reason };
}

export function emitWithAck(socket, event, args, timeoutMs = 2500) {
  return new Promise((resolve, reject) => {
    let settled = false;
    const timer = setTimeout(() => {
      if (!settled) {
        settled = true;
        reject(new Error(`Ack timeout waiting for ${event} (${timeoutMs}ms)`));
      }
    }, timeoutMs + 250);
    socket.timeout(timeoutMs).emit(event, ...args, (error, ...responses) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      if (error) {
        reject(new Error(`${event} ack failed: ${error.message || error}`));
        return;
      }
      resolve(responses);
    });
  });
}

export function cleanupSocket(socket) {
  try {
    socket.disconnect();
  } catch {}
  try {
    socket.removeAllListeners();
  } catch {}
}

function normalizeChunk(chunk, encoding) {
  if (chunk === null || chunk === undefined) return Buffer.alloc(0);
  if (Buffer.isBuffer(chunk)) return Buffer.from(chunk);
  if (chunk instanceof ArrayBuffer) return Buffer.from(new Uint8Array(chunk));
  if (ArrayBuffer.isView(chunk)) return Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength);
  if (typeof chunk === "string") {
    return Buffer.from(chunk, encoding === "base64" ? "base64" : "utf8");
  }
  if (Array.isArray(chunk)) return Buffer.from(chunk);
  throw new Error(`Unsupported stream chunk type: ${Object.prototype.toString.call(chunk)}`);
}

export class StreamClient {
  constructor(socket, options = {}) {
    this.socket = socket;
    this.withholdAck = options.withholdAck ?? new Set();
    this.openedStreams = new Map();
    this.receivedChunks = new Map();
    this.receivedEnds = [];
    this.ackCount = 0;
    this.withheldAckCount = 0;
    this.remoteErrors = [];
    this._onStream = (...rawArgs) => {
      const [eventName, payload] = rawArgs;
      const streamId = payload && typeof payload === "object" ? payload.$stream : null;
      if (typeof eventName === "string" && typeof streamId === "string") {
        this.openedStreams.set(streamId, eventName);
      }
    };
    this._onWrite = (...rawArgs) => {
      const args = [...rawArgs];
      const ack = typeof args[args.length - 1] === "function" ? args.pop() : null;
      const [streamId, chunk, encoding] = args;
      const bytes = normalizeChunk(chunk, encoding);
      const list = this.receivedChunks.get(streamId) ?? [];
      const record = { streamId, bytes, encoding: encoding ?? null, acked: false, withheld: false };
      list.push(record);
      this.receivedChunks.set(streamId, list);
      if (!ack) return;
      if (this.withholdAck.has(streamId)) {
        record.withheld = true;
        this.withheldAckCount += 1;
        return;
      }
      record.acked = true;
      this.ackCount += 1;
      ack();
    };
    this._onEnd = (streamId) => {
      this.receivedEnds.push(streamId);
    };
    this._onError = (streamId, message) => {
      this.remoteErrors.push({ streamId, message });
    };
    socket.on("$stream", this._onStream);
    socket.on("$stream-write", this._onWrite);
    socket.on("$stream-end", this._onEnd);
    socket.on("$stream-error", this._onError);
  }

  async openClientStream(streamId, eventName = "@SSE") {
    const responses = await emitWithAck(this.socket, "$stream", [eventName, { $stream: streamId }], 2500);
    assert.deepEqual(responses, [], "client $stream open ack args");
  }

  async writeClientStream(streamId, chunk, encoding = "buffer") {
    return emitWithAck(this.socket, "$stream-write", [streamId, chunk, encoding], 2500);
  }

  async readClientStream(streamId, size) {
    return emitWithAck(this.socket, "$stream-read", [streamId, size], 2500);
  }

  async endClientStream(streamId) {
    return emitWithAck(this.socket, "$stream-end", [streamId], 2500);
  }

  async errorClientStream(streamId, message) {
    return emitWithAck(this.socket, "$stream-error", [streamId, message], 2500);
  }

  async waitForChunks(streamId, count, timeoutMs = STEP_TIMEOUT_MS) {
    await waitFor(
      () => (this.receivedChunks.get(streamId)?.length ?? 0) >= count,
      timeoutMs,
      `${streamId} receive ${count} chunks`
    );
    return this.receivedChunks.get(streamId);
  }

  async waitForOpen(streamId, timeoutMs = STEP_TIMEOUT_MS) {
    await waitFor(() => this.openedStreams.has(streamId), timeoutMs, `${streamId} open event`);
    return this.openedStreams.get(streamId);
  }

  async waitForEnd(streamId, timeoutMs = STEP_TIMEOUT_MS) {
    await waitFor(() => this.receivedEnds.includes(streamId), timeoutMs, `${streamId} end event`);
  }

  dispose() {
    this.socket.off("$stream", this._onStream);
    this.socket.off("$stream-write", this._onWrite);
    this.socket.off("$stream-end", this._onEnd);
    this.socket.off("$stream-error", this._onError);
  }
}
