import { requireFromInterop, sleep } from "./runtime.mjs";

const { io } = requireFromInterop("socket.io-client-4-8-4");

export function toBuffer(value) {
  if (Buffer.isBuffer(value)) {
    return value;
  }
  if (value instanceof Uint8Array) {
    return Buffer.from(value);
  }
  if (value instanceof ArrayBuffer) {
    return Buffer.from(value);
  }
  if (value && typeof value === "object" && value.type === "Buffer" && Array.isArray(value.data)) {
    return Buffer.from(value.data);
  }
  throw new Error(`Expected binary value, got ${typeof value}: ${JSON.stringify(value)?.slice(0, 120)}`);
}

export function decodeBase64Markers(value) {
  if (Array.isArray(value)) {
    return value.map(decodeBase64Markers);
  }
  if (value && typeof value === "object") {
    if (typeof value.__base64__ === "string") {
      return Buffer.from(value.__base64__, "base64");
    }
    const result = {};
    for (const [key, nested] of Object.entries(value)) {
      result[key] = decodeBase64Markers(nested);
    }
    return result;
  }
  return value;
}

export function encodeBinaryForJson(value) {
  if (Buffer.isBuffer(value) || value instanceof Uint8Array) {
    return { __base64__: Buffer.from(value).toString("base64") };
  }
  if (Array.isArray(value)) {
    return value.map(encodeBinaryForJson);
  }
  if (value && typeof value === "object") {
    const result = {};
    for (const [key, nested] of Object.entries(value)) {
      result[key] = encodeBinaryForJson(nested);
    }
    return result;
  }
  return value;
}

export async function connectSocket({
  url,
  path = "/socket.io/",
  transports = ["websocket"],
  auth,
  extraHeaders,
  timeoutMs = 10000,
  label = "client",
  query,
} = {}) {
  const socket = io(url, {
    path,
    transports,
    auth,
    extraHeaders,
    query,
    reconnection: false,
    forceNew: true,
    timeout: timeoutMs,
    autoConnect: true,
  });
  socket.label = label;
  try {
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        cleanup();
        reject(new Error(`${label} connect timed out after ${timeoutMs}ms (path=${path}, transports=${transports.join(",")})`));
      }, timeoutMs + 1500);
      const onConnect = () => {
        cleanup();
        resolve();
      };
      const onError = (error) => {
        cleanup();
        reject(
          new Error(
            `${label} connect_error (path=${path}, transports=${transports.join(",")}): ${
              error?.message || error
            }${error?.description ? ` (${error.description})` : ""}`,
          ),
        );
      };
      const cleanup = () => {
        clearTimeout(timer);
        socket.off("connect", onConnect);
        socket.off("connect_error", onError);
      };
      socket.on("connect", onConnect);
      socket.on("connect_error", onError);
    });
    return socket;
  } catch (error) {
    try {
      socket.removeAllListeners();
      socket.close();
    } catch {
      // ignore
    }
    throw error;
  }
}

export function emitAck(socket, event, args = [], timeoutMs = 3000) {
  if (!Array.isArray(args)) {
    args = [args];
  }
  return new Promise((resolve, reject) => {
    let settled = false;
    const outer = setTimeout(() => {
      if (settled) {
        return;
      }
      settled = true;
      reject(new Error(`${socket.label || "socket"} ack callback for '${event}' not invoked within ${timeoutMs}ms`));
    }, timeoutMs + 500);
    try {
      socket.timeout(timeoutMs).emit(event, ...args, (error, ...responses) => {
        if (settled) {
          return;
        }
        settled = true;
        clearTimeout(outer);
        resolve({
          timedOut: Boolean(error),
          error: error ? error.message || String(error) : null,
          args: responses,
          value: responses[0],
        });
      });
    } catch (error) {
      if (!settled) {
        settled = true;
        clearTimeout(outer);
        reject(error);
      }
    }
  });
}

export function waitForEvent(socket, event, { timeoutMs = 4000, predicate, autoAck } = {}) {
  return new Promise((resolve, reject) => {
    let settled = false;
    const timer = setTimeout(() => {
      if (settled) {
        return;
      }
      settled = true;
      socket.off(event, handler);
      reject(new Error(`${socket.label || "socket"} did not receive event '${event}' within ${timeoutMs}ms`));
    }, timeoutMs);
    const handler = (...args) => {
      let payload = args;
      let ack;
      if (typeof args[args.length - 1] === "function") {
        ack = args[args.length - 1];
        payload = args.slice(0, -1);
      }
      try {
        if (predicate && !predicate(payload, ack)) {
          return;
        }
        if (ack && autoAck) {
          const response = typeof autoAck === "function" ? autoAck(payload) : autoAck;
          if (response !== undefined) {
            ack(...(Array.isArray(response) ? response : [response]));
          }
        }
        if (settled) {
          return;
        }
        settled = true;
        clearTimeout(timer);
        socket.off(event, handler);
        resolve({ args: payload, ack });
      } catch (error) {
        settled = true;
        clearTimeout(timer);
        socket.off(event, handler);
        reject(error);
      }
    };
    socket.on(event, handler);
  });
}

export function installEventListener(socket, event, handler) {
  socket.on(event, (...args) => {
    let payload = args;
    let ack;
    if (typeof args[args.length - 1] === "function") {
      ack = args[args.length - 1];
      payload = args.slice(0, -1);
    }
    handler(payload, ack);
  });
}

export function waitForDisconnect(socket, { timeoutMs = 4000 } = {}) {
  return new Promise((resolve, reject) => {
    let settled = false;
    const timer = setTimeout(() => {
      if (!settled) {
        settled = true;
        socket.off("disconnect", onDisconnect);
        reject(new Error(`${socket.label || "socket"} did not disconnect within ${timeoutMs}ms`));
      }
    }, timeoutMs);
    const onDisconnect = (reason, description) => {
      if (settled) {
        return;
      }
      settled = true;
      clearTimeout(timer);
      socket.off("disconnect", onDisconnect);
      resolve({ reason, description });
    };
    socket.on("disconnect", onDisconnect);
  });
}

export async function closeSocket(socket) {
  if (!socket) {
    return;
  }
  try {
    socket.removeAllListeners();
    socket.close();
  } catch {
    // ignore
  }
  await sleep(10);
}

export async function closeSockets(sockets) {
  for (const socket of sockets) {
    await closeSocket(socket);
  }
}

export async function joinRoom(client, room, timeoutMs = 3000) {
  const result = await emitAck(client, "join", [room], timeoutMs);
  if (result.timedOut || result.error) {
    throw new Error(`join('${room}') failed: ${result.error}`);
  }
  const payload = result.value;
  if (!payload || payload.ok !== true) {
    throw new Error(`join('${room}') returned unexpected ack: ${JSON.stringify(payload)}`);
  }
  return payload;
}

export function describeSocketError(error) {
  return error?.message || String(error);
}

