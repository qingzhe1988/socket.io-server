import assert from "node:assert/strict";
import { sleep } from "./runtime.mjs";

export { assert, sleep };

const activeSockets = new Set();
let uniqueCounter = 0;

export function uniqueId(prefix) {
  uniqueCounter += 1;
  const clean = String(prefix).replace(/[^a-zA-Z0-9-]/g, "-").slice(0, 48);
  return `${clean}-${uniqueCounter}`;
}

export function uniqueSubdomain(prefix) {
  uniqueCounter += 1;
  const clean = String(prefix).replace(/[^a-z0-9]/gi, "").toLowerCase();
  return `t${clean}${uniqueCounter.toString(36)}`.padEnd(8, "0").slice(0, 60);
}

export function withTimeout(promise, ms, label) {
  let timer;
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`Timed out after ${ms}ms: ${label}`)), ms);
  });
  const result = Promise.race([Promise.resolve(promise), timeout]).finally(() => clearTimeout(timer));
  result.catch(() => {});
  return result;
}

export async function waitFor(predicate, { timeoutMs = 5000, intervalMs = 20, label = "condition" } = {}) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = await predicate();
    if (value) return value;
    if (Date.now() >= deadline) {
      throw new Error(`Timed out after ${timeoutMs}ms waiting for ${label}`);
    }
    await sleep(intervalMs);
  }
}

export function waitForEvent(socket, event, timeoutMs = 4000) {
  return withTimeout(
    new Promise((resolve) => {
      socket.once(event, (...args) => resolve(args));
    }),
    timeoutMs,
    `event '${event}'`,
  );
}

export function connectClient(io, baseUrl, options = {}, { timeoutMs = 8000, label = "socket.io client" } = {}) {
  const { namespace = "/", setup, ...ioOptions } = options;
  const targetUrl = namespace && namespace !== "/" ? `${baseUrl}${namespace}` : baseUrl;
  const socket = io(targetUrl, {
    reconnection: false,
    forceNew: true,
    timeout: timeoutMs,
    ...ioOptions,
  });
  activeSockets.add(socket);
  if (typeof setup === "function") setup(socket);
  const connection = new Promise((resolve, reject) => {
    let settled = false;
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      closeSocket(socket).finally(() => reject(new Error(`Timeout connecting ${label} within ${timeoutMs}ms`)));
    }, timeoutMs + 1500);
    const cleanup = () => {
      socket.off("connect", onConnect);
      socket.off("connect_error", onError);
    };
    const onConnect = () => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      cleanup();
      resolve(socket);
    };
    const onError = (error) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      cleanup();
      closeSocket(socket).finally(() => reject(new Error(`connect_error: ${error?.message ?? String(error)}`)));
    };
    socket.on("connect", onConnect);
    socket.on("connect_error", onError);
  });
  connection.catch(() => {});
  return connection;
}

export function connectExpectError(io, baseUrl, options = {}, { timeoutMs = 5000 } = {}) {
  const { namespace = "/", ...ioOptions } = options;
  const targetUrl = namespace && namespace !== "/" ? `${baseUrl}${namespace}` : baseUrl;
  const socket = io(targetUrl, {
    reconnection: false,
    forceNew: true,
    timeout: timeoutMs,
    ...ioOptions,
  });
  activeSockets.add(socket);
  const result = new Promise((resolve, reject) => {
    let settled = false;
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      closeSocket(socket).finally(() => reject(new Error(`Timeout waiting for connect_error after ${timeoutMs}ms`)));
    }, timeoutMs + 1500);
    const finish = (handler) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      socket.off("connect", onConnect);
      socket.off("connect_error", onConnectError);
      closeSocket(socket).finally(handler);
    };
    const onConnect = () => finish(() => reject(new Error("Expected connect_error but client connected")));
    const onConnectError = (error) =>
      finish(() => resolve({ message: error?.message ?? String(error), data: error?.data ?? null }));
    socket.on("connect", onConnect);
    socket.on("connect_error", onConnectError);
  });
  result.catch(() => {});
  return result;
}

export function emitWithTimeout(socket, event, args = [], timeoutMs = 2000) {
  const result = new Promise((resolve, reject) => {
    let settled = false;
    const guard = setTimeout(() => {
      if (settled) return;
      settled = true;
      reject(new Error(`No ack callback for event '${event}' within ${timeoutMs + 1500}ms`));
    }, timeoutMs + 1500);
    const callback = (error, ...ackArgs) => {
      if (settled) return;
      settled = true;
      clearTimeout(guard);
      resolve({ error, args: ackArgs });
    };
    try {
      socket.timeout(timeoutMs).emit(event, ...args, callback);
    } catch (error) {
      settled = true;
      clearTimeout(guard);
      reject(error);
    }
  });
  result.catch(() => {});
  return result;
}

export function waitForDisconnect(socket, trigger, timeoutMs = 4000) {
  const result = new Promise((resolve, reject) => {
    let settled = false;
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      socket.off("disconnect", onDisconnect);
      reject(new Error(`Timed out after ${timeoutMs}ms waiting for disconnect`));
    }, timeoutMs);
    const onDisconnect = (reason, description) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve({ reason, description: description ?? null });
    };
    socket.once("disconnect", onDisconnect);
    Promise.resolve()
      .then(() => (typeof trigger === "function" ? trigger() : trigger))
      .catch((error) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        socket.off("disconnect", onDisconnect);
        reject(error);
      });
  });
  result.catch(() => {});
  return result;
}

export function closeSocket(socket) {
  if (!socket) return Promise.resolve();
  activeSockets.delete(socket);
  return new Promise((resolve) => {
    let done = false;
    const finish = () => {
      if (done) return;
      done = true;
      try {
        socket.removeAllListeners();
      } catch {
        // Ignore listener cleanup failures on a closed socket.
      }
      try {
        socket.close();
      } catch {
        // Ignore close failures on a closed socket.
      }
      resolve();
    };
    if (!socket.connected) {
      finish();
      return;
    }
    try {
      socket.once("disconnect", finish);
      socket.disconnect();
    } catch {
      finish();
      return;
    }
    setTimeout(finish, 250);
  });
}

export async function closeAllActiveSockets() {
  const sockets = [...activeSockets];
  await Promise.all(sockets.map((socket) => closeSocket(socket)));
  return { closed: sockets.length, remaining: activeSockets.size };
}

export function clientEngine(socket) {
  return socket?.io?.engine ?? socket?.conn ?? null;
}

export async function waitForTransport(socket, expectedTransport, timeoutMs = 5000) {
  await waitFor(
    () => {
      const name = clientEngine(socket)?.transport?.name;
      return expectedTransport === "polling-to-upgrade" ? name === "websocket" : name === expectedTransport;
    },
    { timeoutMs, intervalMs: 10, label: `transport ${expectedTransport}` },
  );
  return clientEngine(socket).transport.name;
}

export function transportOptions(transport) {
  if (transport === "websocket") return { transports: ["websocket"] };
  if (transport === "polling") return { transports: ["polling"], upgrade: false };
  if (transport === "polling-to-upgrade") return { transports: ["polling", "websocket"], upgrade: true };
  throw new Error(`Unknown transport mode '${transport}'.`);
}

export function base64(value) {
  return Buffer.from(String(value), "utf8").toString("base64");
}

export function toBuffer(value) {
  if (Buffer.isBuffer(value)) return value;
  if (value instanceof ArrayBuffer) return Buffer.from(value);
  if (ArrayBuffer.isView(value)) return Buffer.from(value.buffer, value.byteOffset, value.byteLength);
  return null;
}

export function assertBinaryEqual(actual, expected, message) {
  const buffer = toBuffer(actual);
  assert.ok(buffer, `${message}: expected binary value, received ${typeof actual}`);
  assert.equal(buffer.length, expected.length, `${message}: binary length`);
  assert.ok(buffer.equals(Buffer.from(expected)), `${message}: binary bytes differ`);
}

export function isTimeoutError(error) {
  return error instanceof Error && /timed? ?out/i.test(error.message);
}
