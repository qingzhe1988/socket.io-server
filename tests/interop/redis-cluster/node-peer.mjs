#!/usr/bin/env node
import { createServer } from "node:http";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";
import process from "node:process";

const here = dirname(fileURLToPath(import.meta.url));
const interopRequire = createRequire(join(here, "..", "package.json"));

function parseOptions(argv) {
  const options = {
    socketio: "socket.io-4-8-4",
    adapter: "socket.io-redis-adapter-8-3-0",
    redisHost: "127.0.0.1",
    redisPort: 6399,
    key: "socket.io",
    requestsTimeout: 3000,
    specific: false,
    keyPrefix: "",
    readyFile: null,
  };
  for (let index = 0; index < argv.length; index++) {
    const raw = argv[index];
    const equals = raw.indexOf("=");
    const name = equals > 0 ? raw.slice(0, equals) : raw;
    const inline = equals > 0 ? raw.slice(equals + 1) : undefined;
    const next = () => {
      if (inline !== undefined) {
        return inline;
      }
      index++;
      if (index >= argv.length) {
        throw new Error(`Missing value for ${name}`);
      }
      return argv[index];
    };
    switch (name) {
      case "--socketio":
        options.socketio = next();
        break;
      case "--adapter":
        options.adapter = next();
        break;
      case "--redis-host":
        options.redisHost = next();
        break;
      case "--redis-port":
        options.redisPort = Number(next());
        break;
      case "--key":
        options.key = next();
        break;
      case "--requests-timeout":
        options.requestsTimeout = Number(next());
        break;
      case "--key-prefix":
        options.keyPrefix = next();
        break;
      case "--ready-file":
        options.readyFile = next();
        break;
      case "--specific":
        options.specific = inline === undefined ? true : inline !== "false";
        break;
      default:
        throw new Error(`Unknown option '${raw}'`);
    }
  }
  if (!Number.isInteger(options.redisPort) || options.redisPort < 1 || options.redisPort > 65535) {
    throw new Error(`Invalid --redis-port value '${options.redisPort}'`);
  }
  if (!Number.isInteger(options.requestsTimeout) || options.requestsTimeout <= 0) {
    throw new Error(`Invalid --requests-timeout value '${options.requestsTimeout}'`);
  }
  if (!options.readyFile) {
    throw new Error("--ready-file is required");
  }
  return options;
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function withTimeout(promise, ms, label) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`${label} timed out after ${ms}ms`)), ms);
    Promise.resolve(promise).then(
      (value) => {
        clearTimeout(timer);
        resolve(value);
      },
      (error) => {
        clearTimeout(timer);
        reject(error);
      },
    );
  });
}

function packageVersion(alias) {
  let resolved;
  try {
    resolved = interopRequire.resolve(alias);
  } catch {
    return null;
  }
  let directory = dirname(resolved);
  for (let depth = 0; depth < 6; depth++) {
    const candidate = join(directory, "package.json");
    if (existsSync(candidate)) {
      try {
        return JSON.parse(readFileSync(candidate, "utf8")).version || null;
      } catch {
        return null;
      }
    }
    const parent = dirname(directory);
    if (parent === directory) {
      break;
    }
    directory = parent;
  }
  return null;
}

function decodeBase64Markers(value) {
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

function encodeBinaryForJson(value) {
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

function sanitizeHandshake(handshake) {
  if (!handshake || typeof handshake !== "object") {
    return {};
  }
  const { sessionStore, ...rest } = handshake;
  return encodeBinaryForJson(rest);
}

const options = parseOptions(process.argv.slice(2));
const Redis = interopRequire("ioredis-5-3-1");
const { Server } = interopRequire(options.socketio);
const { createAdapter } = interopRequire(options.adapter);

const lastRedisErrors = [];
const redisOptions = {
  host: options.redisHost,
  port: options.redisPort,
  connectTimeout: 3000,
  maxRetriesPerRequest: 1,
  retryStrategy: (times) => (times > 5 ? null : 100),
};
if (options.keyPrefix) {
  redisOptions.keyPrefix = options.keyPrefix;
}
const pubClient = new Redis(redisOptions);
const subClient = new Redis(redisOptions);
for (const [name, client] of [
  ["pub", pubClient],
  ["sub", subClient],
]) {
  client.on("error", (error) => {
    lastRedisErrors.push(`${name}: ${error?.message || error}`);
    if (lastRedisErrors.length > 20) {
      lastRedisErrors.shift();
    }
  });
}

const serverSideEvents = [];
let adapter;
let io;
let httpServer;
let shuttingDown = false;

function recordServerSideEvent(eventName, args, hasAck) {
  serverSideEvents.push({
    event: eventName,
    args: args.map(encodeBinaryForJson),
    hasAck: Boolean(hasAck),
  });
  if (serverSideEvents.length > 200) {
    serverSideEvents.shift();
  }
}

function registerServerSideEvent(eventName, handler) {
  io.on(eventName, (...rawArgs) => {
    let callback = null;
    const args = [...rawArgs];
    if (typeof args[args.length - 1] === "function") {
      callback = args.pop();
    }
    recordServerSideEvent(eventName, args, callback);
    try {
      handler(args, callback);
    } catch (error) {
      console.error(`[node-peer] server-side handler '${eventName}' failed: ${error?.message || error}`);
    }
  });
}

function encodePacketArgs(args) {
  return args.map(encodeBinaryForJson);
}

function registerServerSideHandlers() {
  registerServerSideEvent("echo", (args, ack) => {
    if (ack) {
      ack(args.length > 0 ? args[0] : null);
    }
  });
  registerServerSideEvent("server.ping", (args, ack) => {
    if (ack) {
      ack(args.length > 0 ? args[0] : "pong");
    }
  });
  const roomCountHandler = (args, ack) => {
    const serial = typeof args[0] === "string" ? args[0] : "";
    const count = serial ? io.of("/").adapter.rooms.get(serial)?.size ?? 0 : 0;
    if (ack) {
      ack(count);
    }
  };
  registerServerSideEvent("device-online-count", roomCountHandler);
  registerServerSideEvent("device.onlineCount", roomCountHandler);
  registerServerSideEvent("ONLINE_CLIENT_SNAPSHOT", (args, ack) => {
    if (ack) {
      ack([]);
    }
  });
  for (const name of ["DEVICE_DATA_ROOM_OWNER", "DEVICE_DATA_ROOM_SNAPSHOT_REQUEST", "DEVICE_DATA_ROOM_SNAPSHOT"]) {
    registerServerSideEvent(name, () => {});
  }
}

async function readJsonBody(request) {
  const chunks = [];
  for await (const chunk of request) {
    chunks.push(chunk);
  }
  const text = Buffer.concat(chunks).toString("utf8").trim();
  if (!text) {
    return {};
  }
  return JSON.parse(text);
}

function sendJson(response, status, payload) {
  const body = JSON.stringify(payload);
  response.writeHead(status, {
    "content-type": "application/json; charset=utf-8",
    "content-length": Buffer.byteLength(body),
  });
  response.end(body);
}

async function handleControl(request, response) {
  const url = new URL(request.url, "http://127.0.0.1");
  const path = url.pathname;
  if (!path.startsWith("/peer/")) {
    sendJson(response, 404, { ok: false, error: `not found: ${path}` });
    return;
  }
  if (request.method === "GET" && path === "/peer/health") {
    sendJson(response, 200, { ok: true, pid: process.pid });
    return;
  }
  if (request.method === "GET" && path === "/peer/state") {
    let serverCount = null;
    let serverCountError = null;
    try {
      serverCount = await adapter.serverCount();
    } catch (error) {
      serverCountError = error?.message || String(error);
    }
    const clients = [...io.of("/").sockets.values()].map((socket) => ({
      id: socket.id,
      rooms: [...socket.rooms],
      data: socket.data,
      handshake: sanitizeHandshake(socket.handshake),
    }));
    const rooms = {};
    for (const [room, ids] of io.of("/").adapter.rooms.entries()) {
      rooms[room] = [...ids];
    }
    sendJson(response, 200, {
      ok: true,
      pid: process.pid,
      socketIoAlias: options.socketio,
      adapterAlias: options.adapter,
      socketIoVersion: packageVersion(options.socketio),
      adapterVersion: packageVersion(options.adapter),
      options: {
        key: options.key,
        publishOnSpecificResponseChannel: adapter.publishOnSpecificResponseChannel,
        requestsTimeout: adapter.requestsTimeout,
        keyPrefix: options.keyPrefix,
      },
      channels: {
        broadcastChannel: adapter.channel,
        broadcastPattern: `${adapter.channel}*`,
        requestChannel: adapter.requestChannel,
        responseChannel: adapter.responseChannel,
        specificResponseChannel: adapter.specificResponseChannel,
        uid: adapter.uid,
      },
      serverCount,
      serverCountError,
      clients,
      rooms,
      serverSideEvents: [...serverSideEvents],
      redisErrors: [...lastRedisErrors],
    });
    return;
  }

  if (request.method !== "POST") {
    sendJson(response, 404, { ok: false, error: `unknown peer endpoint ${request.method} ${path}` });
    return;
  }
  const body = await readJsonBody(request);
  switch (path) {
    case "/peer/broadcast":
    case "/peer/broadcast-with-ack": {
      const room = body.room || body.to || "";
      const except = body.except || "";
      const event = body.event || "event";
      const args = decodeBase64Markers(Array.isArray(body.args) ? body.args : body.args === undefined ? [] : [body.args]);
      let operator = room ? io.to(room) : io;
      if (except) {
        operator = operator.except(except);
      }
      if (body.ack) {
        const timeoutMs = Number(body.timeoutMs ?? 2000);
        const result = await new Promise((resolve) => {
          let settled = false;
          const outer = setTimeout(() => {
            if (!settled) {
              settled = true;
              resolve({ ok: false, error: `broadcast ack callback timed out after ${timeoutMs + 1500}ms` });
            }
          }, timeoutMs + 1500);
          try {
            operator.timeout(timeoutMs).emit(event, ...args, (error, responses) => {
              if (settled) {
                return;
              }
              settled = true;
              clearTimeout(outer);
              resolve({
                ok: !error,
                error: error ? error.message || String(error) : null,
                responses: encodeBinaryForJson(responses ?? []),
              });
            });
          } catch (error) {
            if (!settled) {
              settled = true;
              clearTimeout(outer);
              resolve({ ok: false, error: error?.message || String(error) });
            }
          }
        });
        sendJson(response, 200, result);
      } else {
        operator.emit(event, ...args);
        sendJson(response, 200, { ok: true });
      }
      return;
    }
    case "/peer/server-side-emit": {
      const event = body.event || "event";
      const args = decodeBase64Markers(Array.isArray(body.args) ? body.args : body.args === undefined ? [] : [body.args]);
      if (body.ack) {
        const timeoutMs = Number(body.timeoutMs ?? options.requestsTimeout);
        try {
          const responses = await withTimeout(
            io.serverSideEmitWithAck(event, ...args),
            timeoutMs + 1500,
            `serverSideEmitWithAck('${event}')`,
          );
          sendJson(response, 200, { ok: true, responses: encodeBinaryForJson(responses ?? []) });
        } catch (error) {
          sendJson(response, 200, { ok: false, error: error?.message || String(error) });
        }
      } else {
        io.serverSideEmit(event, ...args);
        sendJson(response, 200, { ok: true });
      }
      return;
    }
    case "/peer/fetch-sockets": {
      const room = body.room;
      try {
        const sockets = room ? await io.in(room).fetchSockets() : await io.fetchSockets();
        sendJson(response, 200, {
          ok: true,
          sockets: sockets.map((socket) => ({
            id: socket.id,
            rooms: [...socket.rooms],
            data: socket.data,
            handshake: sanitizeHandshake(socket.handshake),
            handshakeKeys: Object.keys(socket.handshake || {}),
            hasSessionStore: Boolean(socket.handshake && "sessionStore" in socket.handshake),
          })),
        });
      } catch (error) {
        sendJson(response, 200, { ok: false, error: error?.message || String(error) });
      }
      return;
    }
    case "/peer/all-rooms": {
      try {
        const rooms = await adapter.allRooms();
        sendJson(response, 200, { ok: true, rooms: [...rooms].sort() });
      } catch (error) {
        sendJson(response, 200, { ok: false, error: error?.message || String(error) });
      }
      return;
    }
    case "/peer/disconnect-sockets": {
      const room = body.room || "";
      let operator = room ? io.in(room) : io;
      if (body.except) {
        operator = operator.except(body.except);
      }
      operator.disconnectSockets(Boolean(body.close));
      sendJson(response, 200, { ok: true });
      return;
    }
    case "/peer/sockets-join": {
      const room = body.room || "";
      const targetRooms = Array.isArray(body.rooms) ? body.rooms : [body.rooms];
      let operator = room ? io.in(room) : io;
      if (body.except) {
        operator = operator.except(body.except);
      }
      operator.socketsJoin(targetRooms);
      sendJson(response, 200, { ok: true });
      return;
    }
    case "/peer/sockets-leave": {
      const room = body.room || "";
      const targetRooms = Array.isArray(body.rooms) ? body.rooms : [body.rooms];
      let operator = room ? io.in(room) : io;
      if (body.except) {
        operator = operator.except(body.except);
      }
      operator.socketsLeave(targetRooms);
      sendJson(response, 200, { ok: true });
      return;
    }
    default:
      sendJson(response, 404, { ok: false, error: `unknown peer endpoint ${path}` });
  }
}

async function shutdown(code = 0) {
  if (shuttingDown) {
    return;
  }
  shuttingDown = true;
  try {
    await Promise.race([io.close(), sleep(1500)]);
  } catch {
    // ignore
  }
  try {
    pubClient.disconnect();
    subClient.disconnect();
  } catch {
    // ignore
  }
  try {
    httpServer.close();
  } catch {
    // ignore
  }
  process.exit(code);
}

async function main() {
  try {
    await withTimeout(pubClient.ping(), 5000, "Redis pub PING");
    await withTimeout(subClient.ping(), 5000, "Redis sub PING");
  } catch (error) {
    throw new Error(
      `Node peer cannot reach Redis at ${options.redisHost}:${options.redisPort}: ${error?.message || error}`,
    );
  }

  httpServer = createServer((request, response) => {
    handleControl(request, response).catch((error) => {
      sendJson(response, 500, { ok: false, error: error?.message || String(error) });
    });
  });

  io = new Server(httpServer, {
    path: "/socket.io/",
    transports: ["websocket", "polling"],
    cors: { origin: "*" },
  });
  io.adapter(
    createAdapter(pubClient, subClient, {
      key: options.key,
      requestsTimeout: options.requestsTimeout,
      publishOnSpecificResponseChannel: options.specific,
    }),
  );
  adapter = io.of("/").adapter;

  io.on("connection", async (socket) => {
    try {
      const auth = socket.handshake.auth || {};
      const query = socket.handshake.query || {};
      const sn = typeof auth.sn === "string" ? auth.sn : typeof query.sn === "string" ? query.sn : "";
      const rooms = [];
      if (sn) {
        rooms.push(sn);
      }
      if (typeof auth.room === "string" && auth.room) {
        rooms.push(auth.room);
      }
      if (Array.isArray(auth.rooms)) {
        for (const room of auth.rooms) {
          if (typeof room === "string" && room) {
            rooms.push(room);
          }
        }
      }
      for (const room of new Set(rooms)) {
        await socket.join(room);
      }
      socket.data.serialNumber = sn;
      socket.data.sn = sn;
      socket.data.role = "node-peer";
      socket.data.version = typeof auth.version === "string" ? auth.version : "1.0.0";
    } catch (error) {
      console.error(`[node-peer] connection setup failed: ${error?.message || error}`);
    }
  });
  registerServerSideHandlers();

  await new Promise((resolve, reject) => {
    httpServer.once("error", reject);
    httpServer.listen(0, "127.0.0.1", resolve);
  });
  const address = httpServer.address();
  const url = `http://127.0.0.1:${address.port}`;

  const deadline = Date.now() + 6000;
  let serverCount = -1;
  let lastError = null;
  while (Date.now() < deadline) {
    try {
      serverCount = await adapter.serverCount();
      if (serverCount >= 1) {
        break;
      }
    } catch (error) {
      lastError = error;
    }
    await sleep(50);
  }
  if (serverCount < 1) {
    throw new Error(
      `Node peer adapter subscriptions did not become active within 6000ms (serverCount=${serverCount}${
        lastError ? `, error=${lastError.message}` : ""
      })`,
    );
  }
  await sleep(50);
  const readyPayload = {
    url,
    port: address.port,
    pid: process.pid,
    socketIoAlias: options.socketio,
    adapterAlias: options.adapter,
    serverCount,
  };
  writeFileSync(options.readyFile, JSON.stringify(readyPayload));
  console.log(`PEER_READY ${JSON.stringify(readyPayload)}`);
}

process.on("SIGTERM", () => {
  void shutdown(0);
});
process.on("SIGINT", () => {
  void shutdown(0);
});

main().catch((error) => {
  console.error(`[node-peer] startup failed: ${error?.stack || error}`);
  try {
    pubClient.disconnect();
    subClient.disconnect();
  } catch {
    // ignore
  }
  process.exit(1);
});
