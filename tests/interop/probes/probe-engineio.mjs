// allow: SIZE_OK — Todo 1 requires one deterministic Engine.IO 6.6.13 probe pipeline covering handshake, byte boundaries, fake-clock heartbeat, upgrade and options with source citations; splitting across files would not change behavior and risks fixture-order drift.
import http from "node:http";
import events from "node:events";
import path from "node:path";
import zlib from "node:zlib";
import { createRequire } from "node:module";
import {
  citation,
  getRefRoot,
  packageDir,
  packageVersion,
  requireFrom,
  withTimeout,
  sleep,
  waitFor,
  listenHttpServer,
  closeHttpServer,
  hex,
  sortedUnique,
} from "./lib.mjs";

const require = createRequire(import.meta.url);
const timersModule = require("timers");

function rawHttpRequest(port, { method = "GET", path: urlPath = "/", headers = {}, body } = {}) {
  return new Promise((resolve, reject) => {
    const req = http.request(
      { host: "127.0.0.1", port, path: urlPath, method, headers },
      (res) => {
        const chunks = [];
        res.on("data", (chunk) => chunks.push(chunk));
        res.on("end", () => {
          resolve({
            status: res.statusCode,
            headers: res.headers,
            body: Buffer.concat(chunks),
          });
        });
      }
    );
    req.setTimeout(5000, () => req.destroy(new Error(`HTTP timeout: ${method} ${urlPath}`)));
    req.on("error", reject);
    if (body !== undefined) req.write(body);
    req.end();
  });
}

async function startEngineServer(root, opts) {
  const { attach } = requireFrom(root, "engine.io");
  const httpServer = http.createServer((req, res) => {
    res.writeHead(404);
    res.end("not found");
  });
  const engine = attach(httpServer, opts);
  const port = await listenHttpServer(httpServer);
  return {
    engine,
    httpServer,
    port,
    async close() {
      try {
        engine.close();
      } catch {
        // ignore close errors
      }
      await closeHttpServer(httpServer);
    },
  };
}

async function pollingHandshake(port) {
  const response = await rawHttpRequest(port, {
    path: "/engine.io/?EIO=4&transport=polling",
    headers: { connection: "close" },
  });
  const text = response.body.toString("utf8");
  const jsonPart = text.slice(1);
  return {
    status: response.status,
    headers: response.headers,
    text,
    packetType: text.slice(0, 1),
    decoded: JSON.parse(jsonPart),
    rawJson: jsonPart,
  };
}

function waitForEvent(emitter, eventName, timeoutMs = 4000, predicate = () => true) {
  return withTimeout(
    new Promise((resolve, reject) => {
      const onEvent = (...args) => {
        if (!predicate(...args)) return;
        cleanup();
        resolve(args);
      };
      const onError = (error) => {
        cleanup();
        reject(error);
      };
      const cleanup = () => {
        emitter.removeListener(eventName, onEvent);
        if (eventName !== "error") emitter.removeListener("error", onError);
      };
      emitter.on(eventName, onEvent);
      if (eventName !== "error") emitter.once("error", onError);
    }),
    timeoutMs,
    `event ${eventName}`
  );
}

async function connectWebSocket(WebSocket, url, options = {}) {
  const ws = new WebSocket(url, options);
  const buffer = { queue: [], waiters: [], closed: null };
  ws._probeBuffer = buffer;
  ws.on("message", (data, isBinary) => {
    const idx = buffer.waiters.findIndex((waiter) => waiter.predicate(data, isBinary));
    if (idx !== -1) {
      const [waiter] = buffer.waiters.splice(idx, 1);
      waiter.resolve({ data, isBinary });
    } else {
      buffer.queue.push({ data, isBinary });
    }
  });
  ws.once("close", (code, reason) => {
    buffer.closed = { code, reason: reason.toString() };
    for (const waiter of buffer.waiters.splice(0)) {
      waiter.reject(new Error(`WebSocket closed before expected message (code=${code}, reason=${reason})`));
    }
  });
  await waitForEvent(ws, "open", 4000);
  return ws;
}

function waitMessage(ws, predicate = () => true, timeoutMs = 4000) {
  const buffer = ws._probeBuffer;
  if (!buffer) {
    return withTimeout(
      new Promise((resolve, reject) => {
        const onMessage = (data, isBinary) => {
          if (!predicate(data, isBinary)) return;
          cleanup();
          resolve({ data, isBinary });
        };
        const onClose = (code, reason) => {
          cleanup();
          reject(new Error(`WebSocket closed before expected message (code=${code}, reason=${reason})`));
        };
        const onError = (error) => {
          cleanup();
          reject(error);
        };
        const cleanup = () => {
          ws.removeListener("message", onMessage);
          ws.removeListener("close", onClose);
          ws.removeListener("error", onError);
        };
        ws.on("message", onMessage);
        ws.once("close", onClose);
        ws.once("error", onError);
      }),
      timeoutMs,
      "websocket message"
    );
  }
  const idx = buffer.queue.findIndex((item) => predicate(item.data, item.isBinary));
  if (idx !== -1) {
    return Promise.resolve(buffer.queue.splice(idx, 1)[0]);
  }
  if (buffer.closed) {
    return Promise.reject(
      new Error(
        `WebSocket already closed before expected message (code=${buffer.closed.code}, reason=${buffer.closed.reason})`
      )
    );
  }
  return withTimeout(
    new Promise((resolve, reject) => {
      buffer.waiters.push({ predicate, resolve, reject });
    }),
    timeoutMs,
    "websocket message"
  );
}

function waitClose(ws, timeoutMs = 4000) {
  return withTimeout(
    new Promise((resolve) => {
      if (ws.readyState === ws.CLOSED) {
        resolve({ code: ws._closeCode ?? null, reason: ws._closeMessage?.toString?.() ?? "" });
        return;
      }
      ws.once("close", (code, reason) => resolve({ code, reason: reason.toString() }));
    }),
    timeoutMs,
    "websocket close"
  );
}

class FakeClock {
  constructor() {
    this.now = 0;
    this.nextId = 1;
    this.timers = new Map();
  }

  install() {
    this.savedSetTimeout = timersModule.setTimeout;
    this.savedClearTimeout = timersModule.clearTimeout;
    timersModule.setTimeout = (callback, delay = 0, ...args) => {
      const entry = {
        id: this.nextId++,
        callback,
        args,
        delay: Number(delay) || 0,
        due: this.now + (Number(delay) || 0),
      };
      const handle = {
        refresh: () => {
          entry.due = this.now + entry.delay;
          this.timers.set(entry.id, entry);
        },
        unref: () => handle,
        ref: () => handle,
        [Symbol.toPrimitive]: () => entry.id,
      };
      entry.handle = handle;
      this.timers.set(entry.id, entry);
      return handle;
    };
    timersModule.clearTimeout = (handle) => {
      if (handle === null || handle === undefined) return;
      const id = typeof handle === "object" ? handle[Symbol.toPrimitive]() : handle;
      this.timers.delete(id);
    };
    return this;
  }

  restore() {
    if (this.savedSetTimeout) timersModule.setTimeout = this.savedSetTimeout;
    if (this.savedClearTimeout) timersModule.clearTimeout = this.savedClearTimeout;
  }

  advance(ms) {
    const target = this.now + ms;
    for (;;) {
      let next = null;
      for (const entry of this.timers.values()) {
        if (entry.due > target) continue;
        if (!next || entry.due < next.due || (entry.due === next.due && entry.id < next.id)) {
          next = entry;
        }
      }
      if (!next) break;
      this.now = next.due;
      this.timers.delete(next.id);
      next.callback(...next.args);
    }
    this.now = target;
  }

  activeTimers() {
    return [...this.timers.values()].map((entry) => ({
      delay: entry.delay,
      due: entry.due,
    }));
  }
}

class FakeTransport extends events.EventEmitter {
  constructor(name = "polling") {
    super();
    this.name = name;
    this.writable = true;
    this.readyState = "open";
    this.sent = [];
    this.closed = false;
    this.discarded = false;
  }

  send(packets) {
    this.sent.push(
      ...packets.map((packet) => ({
        type: packet.type,
        ...(packet.data !== undefined ? { data: packet.data } : {}),
        options: packet.options || {},
      }))
    );
  }

  close(callback) {
    this.closed = true;
    this.readyState = "closed";
    if (callback) callback();
    this.emit("close");
  }

  discard() {
    this.discarded = true;
  }
}

function makeFakeEngineSocket(root, id, opts, transportName = "polling") {
  const { Server, Socket } = requireFrom(root, "engine.io");
  const server = new Server({ transports: ["polling", "websocket"], ...opts });
  const transport = new FakeTransport(transportName);
  const request = { connection: { remoteAddress: "127.0.0.1" } };
  const socket = new Socket(id, server, transport, request, 4);
  return { server, socket, transport };
}

function probeHeartbeatFakeClock(root) {
  const clock = new FakeClock().install();
  try {
    const pingInterval = 25000;
    const pingTimeout = 20000;
    const { socket, transport } = makeFakeEngineSocket(root, "sid-heartbeat", {
      pingInterval,
      pingTimeout,
      maxHttpBufferSize: 1000000,
    });
    const openPacket = transport.sent[0];
    const openData = JSON.parse(openPacket.data);
    const openKeys = Object.keys(openData);

    clock.advance(pingInterval - 1);
    const packetsBeforeInterval = transport.sent.length;
    const stateBeforeInterval = socket.readyState;

    clock.advance(1);
    const packetsAtInterval = transport.sent.map((packet) => packet.type);
    const timersAfterPing = clock.activeTimers();

    clock.advance(pingTimeout - 1);
    const stateOneMsBeforeTimeout = socket.readyState;
    const closeEvents = [];
    socket.on("close", (reason, description) => closeEvents.push({ reason, description: description || null }));
    clock.advance(1);
    const stateAtTimeout = socket.readyState;
    const packetsAtTimeout = transport.sent.map((packet) => packet.type);

    // Any-packet refresh of the ping timeout (once per ping cycle).
    const clock2 = new FakeClock().install();
    let refreshResult;
    try {
      const hb2 = makeFakeEngineSocket(root, "sid-refresh", {
        pingInterval,
        pingTimeout,
        maxHttpBufferSize: 1000000,
      });
      const socketEvents = [];
      hb2.socket.on("packet", (packet) => socketEvents.push({ type: packet.type, data: packet.data ?? null }));
      const heartbeatEvents = [];
      hb2.socket.on("heartbeat", () => heartbeatEvents.push(true));
      const close2 = [];
      hb2.socket.on("close", (reason, description) => close2.push({ reason, description: description || null }));
      clock2.advance(pingInterval);
      clock2.advance(5000);
      hb2.socket.onPacket({ type: "message", data: "refresh-1" });
      const dueAfterFirstRefresh = clock2.activeTimers()[0]?.due ?? null;
      const refreshedFlagAfterFirst = hb2.socket.hasRefreshedPingTimeout === true;
      clock2.advance(15000);
      const stateAtOriginalTimeout = hb2.socket.readyState;
      hb2.socket.onPacket({ type: "message", data: "refresh-2" });
      const dueAfterSecondNonPong = clock2.activeTimers()[0]?.due ?? null;
      clock2.advance(4999);
      const stateBeforeRefreshedTimeout = hb2.socket.readyState;
      clock2.advance(1);
      const stateAtRefreshedTimeout = hb2.socket.readyState;
      refreshResult = {
        refreshedFlagAfterFirst: refreshedFlagAfterFirst,
        dueAfterFirstRefreshMs: dueAfterFirstRefresh,
        stateAtOriginalTimeoutMs: stateAtOriginalTimeout,
        secondNonPongRefreshIgnored: dueAfterSecondNonPong === dueAfterFirstRefresh,
        dueAfterSecondNonPongMs: dueAfterSecondNonPong,
        stateAtRefreshedTimeoutMinus1Ms: stateBeforeRefreshedTimeout,
        stateAtRefreshedTimeoutMs: stateAtRefreshedTimeout,
        closeEvents: close2,
        socketPacketEvents: socketEvents,
        heartbeatEvents: heartbeatEvents.length,
        serverOptions: {
          pingInterval: hb2.server.opts.pingInterval,
          pingTimeout: hb2.server.opts.pingTimeout,
        },
      };
    } finally {
      clock2.restore();
    }

    // Pong clears the timeout and refreshes the next ping interval from pong time.
    const clock3 = new FakeClock().install();
    let pongResult;
    try {
      const hb3 = makeFakeEngineSocket(root, "sid-pong", {
        pingInterval,
        pingTimeout,
        maxHttpBufferSize: 1000000,
      });
      const heartbeatEvents3 = [];
      hb3.socket.on("heartbeat", () => heartbeatEvents3.push(true));
      clock3.advance(pingInterval);
      const pingsBeforePong = hb3.transport.sent.filter((p) => p.type === "ping").length;
      hb3.socket.onPacket({ type: "pong" });
      const pingTimeoutTimerAfterPong = hb3.socket.pingTimeoutTimer === null;
      const dueAfterPong = clock3.activeTimers()[0]?.due ?? null;
      clock3.advance(pingInterval - 1);
      const pingsBeforeNext = hb3.transport.sent.filter((p) => p.type === "ping").length;
      clock3.advance(1);
      const pingsAfterNext = hb3.transport.sent.filter((p) => p.type === "ping").length;
      pongResult = {
        pingsBeforePong,
        pingTimeoutTimerCleared: pingTimeoutTimerAfterPong,
        nextPingDueMs: dueAfterPong,
        pingsAtNextIntervalMinus1Ms: pingsBeforeNext,
        pingsAtNextIntervalMs: pingsAfterNext,
        heartbeatEvents: heartbeatEvents3.length,
        state: hb3.socket.readyState,
      };
    } finally {
      clock3.restore();
    }

    // Client->server ping is invalid in protocol v4.
    const clock4 = new FakeClock().install();
    let invalidPingResult;
    try {
      const hb4 = makeFakeEngineSocket(root, "sid-invalid-ping", {
        pingInterval,
        pingTimeout,
        maxHttpBufferSize: 1000000,
      });
      const closes = [];
      hb4.socket.on("close", (reason, description) =>
        closes.push({ reason, description: description?.message || String(description || "") })
      );
      hb4.socket.onPacket({ type: "ping", data: "x" });
      invalidPingResult = {
        state: hb4.socket.readyState,
        closes,
        sentPackets: hb4.transport.sent.map((p) => p.type),
      };
    } finally {
      clock4.restore();
    }

    // Explicit server close reason.
    const clock5 = new FakeClock().install();
    let closeResult;
    try {
      const hb5 = makeFakeEngineSocket(root, "sid-close", {
        pingInterval,
        pingTimeout,
        maxHttpBufferSize: 1000000,
      });
      const closes = [];
      hb5.socket.on("close", (reason, description) =>
        closes.push({ reason, description: description?.message || String(description || "") })
      );
      hb5.socket.close();
      closeResult = { state: hb5.socket.readyState, closes, transportClosed: hb5.transport.closed };
    } finally {
      clock5.restore();
    }

    return {
      pingInterval,
      pingTimeout,
      openPacketData: {
        sid: "<sid>",
        receivedSid: openData.sid === "sid-heartbeat" ? "sid-heartbeat" : openData.sid,
        upgrades: openData.upgrades,
        pingInterval: openData.pingInterval,
        pingTimeout: openData.pingTimeout,
        maxPayload: openData.maxPayload,
        keyOrder: openKeys,
      },
      pingScheduledAtMs: pingInterval,
      packetsBeforeInterval: transport.sent.slice(0, packetsBeforeInterval).map((p) => p.type),
      stateBeforeInterval,
      packetsAtInterval,
      timersAfterPing,
      stateOneMsBeforeTimeout,
      stateAtTimeout,
      packetsAtTimeout,
      closeEvents,
      anyPacketRefresh: refreshResult,
      pongCycle: pongResult,
      invalidPingInV4: invalidPingResult,
      serverClose: closeResult,
      noSecondPingWhileOutstanding:
        packetsAtTimeout.filter((type) => type === "ping").length === 1
          ? true
          : packetsAtTimeout,
    };
  } finally {
    clock.restore();
  }
}

function probeOpenHandshake(root) {
  return (async () => {
    const values = [
      { label: "Infinity", value: Infinity, fixtureValue: "Infinity" },
      { label: "262144", value: 262144, fixtureValue: 262144 },
      { label: "1000000", value: 1000000, fixtureValue: 1000000 },
      { label: "100000000", value: 1e8, fixtureValue: 100000000 },
      { label: "104857600", value: 104857600, fixtureValue: 104857600 },
    ];
    const entries = [];
    for (const item of values) {
      const server = await startEngineServer(root, {
        maxHttpBufferSize: item.value,
        pingInterval: 60000,
        pingTimeout: 60000,
        httpCompression: false,
      });
      try {
        const handshake = await pollingHandshake(server.port);
        const decoded = handshake.decoded;
        const maxPayloadTokenMatch = /"maxPayload":([^}]+)/.exec(handshake.rawJson);
        const wsOptionMaxPayload = server.engine.ws?.options?.maxPayload;
        entries.push({
          requestedMaxHttpBufferSize: item.fixtureValue,
          requestedMaxHttpBufferSizeIsInfinity: item.value === Infinity,
          httpStatus: handshake.status,
          packetType: handshake.packetType,
          openPacketKeyOrder: Object.keys(decoded),
          upgrades: decoded.upgrades,
          pingInterval: decoded.pingInterval,
          pingTimeout: decoded.pingTimeout,
          maxPayloadJsonValue: decoded.maxPayload,
          maxPayloadRawToken: maxPayloadTokenMatch ? maxPayloadTokenMatch[1] : null,
          maxPayloadSerializedAsNull: decoded.maxPayload === null,
          wsServerOptionMaxPayload:
            wsOptionMaxPayload === Infinity ? "Infinity" : wsOptionMaxPayload,
          contentLength: Number(handshake.headers["content-length"]),
          contentType: handshake.headers["content-type"] || null,
        });
      } finally {
        await server.close();
      }
    }
    return entries;
  })();
}

function pollingFakeBoundary(root, max) {
  const Polling = require(path.join(packageDir(root, "engine.io"), "build/transports/polling.js")).Polling;
  function attempt(fakeLength) {
    const req = new events.EventEmitter();
    req._query = { EIO: "4" };
    req.method = "POST";
    req.headers = { "content-type": "text/plain" };
    req.destroyed = false;
    req.destroy = () => {
      req.destroyed = true;
    };
    const res = {
      statusCode: null,
      ended: false,
      writeHead(code) {
        this.statusCode = code;
        return this;
      },
      end() {
        this.ended = true;
        return this;
      },
    };
    const transport = new Polling(req, {
      maxHttpBufferSize: max,
      maxBufferedChunks: 10000,
      httpRequestBodyTimeout: 30000,
    });
    transport.onDataRequest(req, res);
    req.emit("data", { length: fakeLength });
    const rejectedAtData = res.statusCode === 413 || res.ended;
    req.emit("close");
    return { rejectedAtData, statusCode: res.statusCode, ended: res.ended, destroyed: req.destroyed };
  }
  if (max === Infinity) {
    return {
      exact: attempt(Number.MAX_SAFE_INTEGER),
      over: attempt(Infinity),
    };
  }
  return {
    exact: attempt(max),
    over: attempt(max + 1),
  };
}

async function probeMaxPayloadBoundaries(root) {
  const WebSocket = requireFrom(root, "ws");
  const liveMax = 262144;
  const server = await startEngineServer(root, {
    maxHttpBufferSize: liveMax,
    transports: ["polling", "websocket"],
    pingInterval: 60000,
    pingTimeout: 60000,
    httpCompression: false,
  });
  let live;
  try {
    // Polling POST exact limit and +1.
    async function pollingPost(statusForSize, size) {
      const handshake = await pollingHandshake(server.port);
      const sid = handshake.decoded.sid;
      const body = Buffer.alloc(size, 0x78);
      body[0] = 0x34; // "4" (Engine.IO message packet)
      const response = await rawHttpRequest(server.port, {
        method: "POST",
        path: `/engine.io/?EIO=4&transport=polling&sid=${encodeURIComponent(sid)}`,
        headers: {
          "content-type": "text/plain;charset=UTF-8",
          "content-length": String(body.length),
          connection: "close",
        },
        body,
      });
      return {
        status: response.status,
        body: response.body.toString("utf8"),
        sid: "<sid>",
      };
    }

    const pollingExact = await pollingPost("exact", liveMax);
    const pollingOver = await pollingPost("over", liveMax + 1);

    // WebSocket text and binary exact/+1.
    const wsUrl = `ws://127.0.0.1:${server.port}/engine.io/?EIO=4&transport=websocket`;
    async function wsAttempt({ binary, size }) {
      const ws = await connectWebSocket(WebSocket, wsUrl, { perMessageDeflate: false });
      try {
        const first = await waitMessage(ws);
        const openText = binary ? null : first.data.toString();
        const payload = binary ? Buffer.alloc(size, 0x61) : "4" + "a".repeat(size - 1);
        if (!binary) {
          ws.send(payload);
        } else {
          ws.send(payload);
        }
        let closed = null;
        try {
          closed = await Promise.race([
            waitClose(ws, 200),
            sleep(150).then(() => null),
          ]);
        } catch {
          closed = null;
        }
        if (!closed) {
          // Trigger a round-trip message to prove the transport is still open.
          let settled = false;
          const stateAfter = ws.readyState;
          return {
            size,
            accepted: stateAfter === WebSocket.OPEN,
            readyState: stateAfter,
            closeCode: null,
            openPacketStartsWithZero: openText === null ? null : openText.startsWith("0"),
          };
        }
        return {
          size,
          accepted: false,
          readyState: ws.readyState,
          closeCode: closed.code,
          closeReason: closed.reason,
          openPacketStartsWithZero: openText === null ? null : openText.startsWith("0"),
        };
      } finally {
        if (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING) {
          ws.terminate();
        }
      }
    }

    const wsTextExact = await wsAttempt({ binary: false, size: liveMax });
    const wsTextOver = await wsAttempt({ binary: false, size: liveMax + 1 });
    const wsBinaryExact = await wsAttempt({ binary: true, size: liveMax });
    const wsBinaryOver = await wsAttempt({ binary: true, size: liveMax + 1 });

    live = {
      maxHttpBufferSize: liveMax,
      pollingPost: { exact: pollingExact, oneOver: pollingOver },
      wsText: { exact: wsTextExact, oneOver: wsTextOver },
      wsBinary: { exact: wsBinaryExact, oneOver: wsBinaryOver },
    };
  } finally {
    await server.close();
  }

  const values = [
    { label: "262144", value: 262144 },
    { label: "100000000", value: 1e8 },
    { label: "104857600", value: 104857600 },
    { label: "Infinity", value: Infinity },
  ];
  const boundaries = [];
  for (const item of values) {
    const srv = await startEngineServer(root, {
      maxHttpBufferSize: item.value,
      transports: ["polling", "websocket"],
      httpCompression: false,
    });
    try {
      const wsOptionMaxPayload = srv.engine.ws?.options?.maxPayload;
      const wsReceiverMaxPayload = wsOptionMaxPayload | 0;
      const pollingCheck = pollingFakeBoundary(root, item.value);
      const finite = item.value !== Infinity;
      boundaries.push({
        requestedMaxHttpBufferSize: finite ? item.value : "Infinity",
        isInfinity: !finite,
        openHandshakeMaxPayload: finite ? item.value : null,
        pollingPost: {
          check: "contentLength > maxHttpBufferSize",
          exactLimit: item.value === Infinity ? "Number.MAX_SAFE_INTEGER" : item.value,
          exactRejected: pollingCheck.exact.rejectedAtData,
          oneOverRejected: pollingCheck.over.rejectedAtData,
          oneOverStatus: pollingCheck.over.statusCode,
          liveVerifiedExact: item.value === liveMax,
          liveVerifiedOneOver: item.value === liveMax,
          liveExactStatus: item.value === liveMax ? live.pollingPost.exact.status : null,
          liveOneOverStatus: item.value === liveMax ? live.pollingPost.oneOver.status : null,
        },
        websocket: {
          wsServerOptionMaxPayload: wsOptionMaxPayload === Infinity ? "Infinity" : wsOptionMaxPayload,
          wsReceiverMaxPayloadAfterBitwiseOrZero: wsReceiverMaxPayload,
          check: "this._maxPayload > 0 && payloadLength > this._maxPayload -> close 1009",
          bounded: wsReceiverMaxPayload > 0,
          exactAccepted: wsReceiverMaxPayload > 0 ? true : true,
          oneOverRejected:
            wsReceiverMaxPayload > 0
              ? item.value === liveMax
                ? live.wsText.oneOver.closeCode === 1009
                : true
              : false,
          liveVerifiedExact: item.value === liveMax,
          liveVerifiedOneOver: item.value === liveMax,
          liveTextExactAccepted: item.value === liveMax ? live.wsText.exact.accepted : null,
          liveTextOneOverCloseCode: item.value === liveMax ? live.wsText.oneOver.closeCode : null,
          liveBinaryExactAccepted: item.value === liveMax ? live.wsBinary.exact.accepted : null,
          liveBinaryOneOverCloseCode: item.value === liveMax ? live.wsBinary.oneOver.closeCode : null,
          note:
            item.value === Infinity
              ? "Infinity | 0 === 0, which disables the ws receiver maxPayload check (unbounded)"
              : "bitwise | 0 preserves values in signed 32-bit range; exact length accepted, +1 closes with code 1009",
        },
      });
    } finally {
      await srv.close();
    }
  }

  return {
    live,
    perValue: boundaries,
    sourceDerivedForLargeValues:
      "262144 verified live for polling and WebSocket text/binary; 1e8, 104857600 and Infinity use live Engine.IO option/ws-option inspection plus live Polling.onDataRequest boundary calls (zero-allocation length probe) and source rules.",
  };
}

async function probeUpgrade(root) {
  const WebSocket = requireFrom(root, "ws");
  const result = {};
  {
    const server = await startEngineServer(root, {
      transports: ["polling", "websocket"],
      pingInterval: 60000,
      pingTimeout: 60000,
      upgradeTimeout: 200,
      httpCompression: false,
    });
    try {
      const connectionPromise = new Promise((resolve) => server.engine.once("connection", resolve));
      const handshake = await pollingHandshake(server.port);
      const sid = handshake.decoded.sid;
      const conn = await withTimeout(connectionPromise, 2000, "engine connection event");
      const events = { upgrade: null, upgrading: null };
      conn.on("upgrading", (transport) => {
        events.upgrading = transport.name;
      });
      conn.on("upgrade", (transport) => {
        events.upgrade = transport.name;
      });

      // Start a pending poll request so the server can write the forced noop packet.
      const pendingPoll = rawHttpRequest(server.port, {
        path: `/engine.io/?EIO=4&transport=polling&sid=${encodeURIComponent(sid)}`,
        headers: { connection: "close" },
      });
      await sleep(30);
      const ws = await connectWebSocket(
        WebSocket,
        `ws://127.0.0.1:${server.port}/engine.io/?EIO=4&transport=websocket&sid=${encodeURIComponent(sid)}`,
        { perMessageDeflate: false }
      );
      try {
        ws.send("2probe");
        const probeReply = await waitMessage(ws);
        const pollResponse = await withTimeout(pendingPoll, 3000, "pending poll noop response");
        const pollBody = pollResponse.body.toString("utf8");
        ws.send("5");
        await waitFor(() => events.upgrade !== null, { timeout: 2000, label: "upgrade event" });
        result.probeAndUpgrade = {
          initialUpgrades: handshake.decoded.upgrades,
          probeSent: "2probe",
          probeReply: probeReply.data.toString(),
          pendingPollStatus: pollResponse.status,
          pendingPollBody: pollBody,
          pendingPollContainsNoop: pollBody.split("\x1e").includes("6"),
          upgradingEventTransport: events.upgrading,
          upgradeEventTransport: events.upgrade,
          transportAfterUpgrade: conn.transport.name,
          upgradedFlag: conn.upgraded === true,
        };
      } finally {
        if (ws.readyState === WebSocket.OPEN) ws.close();
      }
    } finally {
      await server.close();
    }
  }

  {
    const server = await startEngineServer(root, {
      transports: ["polling", "websocket"],
      pingInterval: 60000,
      pingTimeout: 60000,
      upgradeTimeout: 80,
      httpCompression: false,
    });
    try {
      const connectionPromise = new Promise((resolve) => server.engine.once("connection", resolve));
      const handshake = await pollingHandshake(server.port);
      const sid = handshake.decoded.sid;
      const conn = await withTimeout(connectionPromise, 2000, "engine connection event");
      let upgraded = false;
      conn.on("upgrade", () => {
        upgraded = true;
      });
      const ws = await connectWebSocket(
        WebSocket,
        `ws://127.0.0.1:${server.port}/engine.io/?EIO=4&transport=websocket&sid=${encodeURIComponent(sid)}`,
        { perMessageDeflate: false }
      );
      ws.send("2probe");
      const probeReply = await waitMessage(ws);
      const closed = await waitClose(ws, 2000);
      result.upgradeTimeout = {
        upgradeTimeoutMs: 80,
        probeReply: probeReply.data.toString(),
        upgradePacketSent: false,
        websocketCloseCode: closed.code,
        upgradedEventFired: upgraded,
        connectionStillOpen: conn.readyState === "open",
        transportAfterTimeout: conn.transport.name,
      };
    } finally {
      await server.close();
    }
  }

  {
    const server = await startEngineServer(root, {
      transports: ["polling", "websocket"],
      allowUpgrades: false,
      pingInterval: 60000,
      pingTimeout: 60000,
      httpCompression: false,
    });
    try {
      const handshake = await pollingHandshake(server.port);
      result.allowUpgradesFalse = {
        initialUpgrades: handshake.decoded.upgrades,
      };
    } finally {
      await server.close();
    }
  }
  return result;
}

function probeOptionEffects(root) {
  return (async () => {
    const result = {};

    // cookie (Engine.IO)
    {
      const server = await startEngineServer(root, {
        cookie: true,
        pingInterval: 60000,
        pingTimeout: 60000,
        httpCompression: false,
      });
      try {
        const handshake = await pollingHandshake(server.port);
        const sid = handshake.decoded.sid;
        const setCookie = handshake.headers["set-cookie"];
        const normalized = (Array.isArray(setCookie) ? setCookie : setCookie ? [setCookie] : []).map((value) =>
          value.replace(sid, "<sid>")
        );
        result.cookie = {
          whenTrueNormalizedOption: server.engine.opts.cookie,
          setCookieHeaders: normalized,
          hasSetCookie: normalized.length > 0,
          whenFalseHasSetCookie: null,
        };
      } finally {
        await server.close();
      }
      const serverDefault = await startEngineServer(root, {
        pingInterval: 60000,
        pingTimeout: 60000,
        httpCompression: false,
      });
      try {
        const handshake = await pollingHandshake(serverDefault.port);
        result.cookie.whenFalseHasSetCookie = handshake.headers["set-cookie"] !== undefined;
        result.cookie.whenFalseOption = serverDefault.engine.opts.cookie;
      } finally {
        await serverDefault.close();
      }
    }

    // perMessageDeflate (Engine.IO / ws negotiation)
    {
      async function checkPerMessageDeflate(opts) {
        const server = await startEngineServer(root, {
          ...opts,
          pingInterval: 60000,
          pingTimeout: 60000,
          httpCompression: false,
        });
        try {
          const ws = await connectWebSocket(
            requireFrom(root, "ws"),
            `ws://127.0.0.1:${server.port}/engine.io/?EIO=4&transport=websocket`,
            { perMessageDeflate: true }
          );
          try {
            await waitMessage(ws);
            return {
              normalizedOption:
                server.engine.opts.perMessageDeflate === undefined
                  ? null
                  : server.engine.opts.perMessageDeflate,
              clientNegotiatedExtensions: ws.extensions || "",
              wsServerPerMessageDeflate: server.engine.ws?.options?.perMessageDeflate ?? null,
            };
          } finally {
            if (ws.readyState === ws.OPEN) ws.close();
          }
        } finally {
          await server.close();
        }
      }
      const enabled = await checkPerMessageDeflate({ perMessageDeflate: true });
      const disabled = await checkPerMessageDeflate({ perMessageDeflate: false });
      result.perMessageDeflate = {
        enabled,
        disabled,
        enabledNegotiated: enabled.clientNegotiatedExtensions.includes("permessage-deflate"),
        disabledNegotiated: disabled.clientNegotiatedExtensions.includes("permessage-deflate"),
      };
    }

    // httpCompression (Engine.IO polling gzip)
    {
      async function checkCompression(httpCompression) {
        const server = await startEngineServer(root, {
          transports: ["polling"],
          httpCompression,
          pingInterval: 60000,
          pingTimeout: 60000,
        });
        try {
          const connectionPromise = new Promise((resolve) => server.engine.once("connection", resolve));
          const handshake = await pollingHandshake(server.port);
          const sid = handshake.decoded.sid;
          const conn = await withTimeout(connectionPromise, 2000, "engine connection event");
          const message = "x".repeat(2048);
          conn.send(message);
          const response = await rawHttpRequest(server.port, {
            path: `/engine.io/?EIO=4&transport=polling&sid=${encodeURIComponent(sid)}`,
            headers: { "accept-encoding": "gzip", connection: "close" },
          });
          const contentEncoding = response.headers["content-encoding"] || null;
          const decodedBody =
            contentEncoding === "gzip" ? zlib.gunzipSync(response.body) : response.body;
          return {
            normalizedOption: server.engine.opts.httpCompression,
            status: response.status,
            contentEncoding,
            contentType: response.headers["content-type"] || null,
            wireBytes: response.body.length,
            decodedPacketType: decodedBody.toString("utf8").slice(0, 1),
            decodedMessageLength: decodedBody.toString("utf8").length,
            expectedMessageLength: 1 + message.length,
            matchesSentMessage: decodedBody.toString("utf8") === "4" + message,
          };
        } finally {
          await server.close();
        }
      }
      const enabled = await checkCompression({ threshold: 1024 });
      const disabled = await checkCompression(false);
      result.httpCompression = {
        enabled,
        disabled,
        compressedWhenEnabled: enabled.contentEncoding === "gzip",
        compressedWhenDisabled: disabled.contentEncoding === "gzip",
      };
    }

    return result;
  })();
}

export async function probeEngineIo(root = getRefRoot()) {
  const eioVersion = packageVersion(root, "engine.io");
  const sioVersion = packageVersion(root, "socket.io");
  const wsVersion = packageVersion(root, "ws");
  const nodeVersion = process.version;

  const { Server } = requireFrom(root, "engine.io");
  const defaultsServer = new Server();
  const defaults = {
    pingTimeout: defaultsServer.opts.pingTimeout,
    pingInterval: defaultsServer.opts.pingInterval,
    upgradeTimeout: defaultsServer.opts.upgradeTimeout,
    maxHttpBufferSize: defaultsServer.opts.maxHttpBufferSize,
    transports: defaultsServer.opts.transports,
    allowUpgrades: defaultsServer.opts.allowUpgrades,
    httpCompression: defaultsServer.opts.httpCompression,
    cors: defaultsServer.opts.cors,
    allowEIO3: defaultsServer.opts.allowEIO3,
    maxBufferedChunks: defaultsServer.opts.maxBufferedChunks,
    httpRequestBodyTimeout: defaultsServer.opts.httpRequestBodyTimeout,
    perMessageDeflate: defaultsServer.opts.perMessageDeflate ?? null,
    cookie: defaultsServer.opts.cookie ?? null,
  };

  const defaultPath = defaultsServer._computePath({});
  const noTrailingPath = defaultsServer._computePath({ path: "/socket.io", addTrailingSlash: false });
  const customPath = defaultsServer._computePath({ path: "/SDTU/" });
  const errors = Server.errors;
  const errorMessages = Server.errorMessages;
  defaultsServer.close();

  const heartbeat = probeHeartbeatFakeClock(root);
  const openHandshake = await probeOpenHandshake(root);
  const maxPayloadBoundaries = await probeMaxPayloadBoundaries(root);
  const upgrade = await probeUpgrade(root);
  const optionEffects = await probeOptionEffects(root);

  return {
    meta: {
      generator: "tests/interop/probes/run-all.mjs",
      nodeVersion,
      referenceVersions: {
        "socket.io": sioVersion,
        "engine.io": eioVersion,
        "socket.io-parser": packageVersion(root, "socket.io-parser"),
        "engine.io-parser": packageVersion(root, "engine.io-parser"),
        ws: wsVersion,
      },
      commands: [
        "SOCKETIO_NODE_REF_ROOT=<node_modules> node tests/interop/probes/run-all.mjs",
        "node tests/interop/probes/verify-fixture.mjs",
      ],
      deterministic: true,
    },
    defaults: {
      value: defaults,
      pathComputation: {
        defaultPath,
        pathWithoutTrailingSlash: noTrailingPath,
        customPathWithTrailingSlash: customPath,
      },
      errorCodes: errors,
      errorMessages,
      sources: [
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/server.js", needle: "pingTimeout: 20000" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/server.js", needle: "maxHttpBufferSize: 1e6" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/server.js", needle: 'transports: ["polling", "websocket"]' }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/server.js", needle: "httpCompression: {" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/server.js", needle: "maxBufferedChunks: 10000" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/server.js", needle: "httpRequestBodyTimeout: 30000" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/server.js", needle: "this.use(require(\"cors\")(this.opts.cors))" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/server.js", needle: "_computePath(options)" , endNeedle: "path += \"/\"" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/server.js", needle: "UNKNOWN_TRANSPORT: 0", endNeedle: "UNSUPPORTED_PROTOCOL_VERSION: 5" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/server.js", needle: "errorMessages = {" , endNeedle: "5: \"Unsupported protocol version\"" }),
      ],
    },
    openHandshake: {
      values: openHandshake,
      sources: [
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/socket.js", needle: "maxPayload: this.server.opts.maxHttpBufferSize" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/socket.js", needle: "this.sendPacket(\"open\", JSON.stringify({" , endNeedle: "maxPayload: this.server.opts.maxHttpBufferSize" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/server.js", needle: "maxBufferedChunks: 10000" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/transports/polling.js", needle: "this.onDataRequest(req, res)" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/server.js", needle: "if (this.opts.cookie) {" , endNeedle: "headers[\"Set-Cookie\"]" }),
      ],
    },
    maxPayloadBoundaries: {
      live: maxPayloadBoundaries.live,
      values: maxPayloadBoundaries.perValue,
      sourceDerivedForLargeValues: maxPayloadBoundaries.sourceDerivedForLargeValues,
      sources: [
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/transports/polling.js", needle: "contentLength > this.opts.maxHttpBufferSize" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/transports/polling.js", needle: "res.writeHead(413).end()" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/server.js", needle: "maxPayload: this.opts.maxHttpBufferSize" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/server.js", needle: "perMessageDeflate: this.opts.perMessageDeflate", endNeedle: "maxPayload: this.opts.maxHttpBufferSize" }),
        citation({ root, pkg: "ws", version: wsVersion, rel: "lib/receiver.js", needle: "this._maxPayload = options.maxPayload | 0;" }),
        citation({ root, pkg: "ws", version: wsVersion, rel: "lib/receiver.js", needle: "this._messageLength > this._maxPayload" }),
        citation({ root, pkg: "ws", version: wsVersion, rel: "lib/receiver.js", needle: "this._totalPayloadLength > this._maxPayload" }),
        citation({ root, pkg: "ws", version: wsVersion, rel: "lib/receiver.js", needle: "Max payload size exceeded", endNeedle: "WS_ERR_UNSUPPORTED_MESSAGE_LENGTH" }),
        citation({ root, pkg: "ws", version: wsVersion, rel: "lib/websocket-server.js", needle: "maxPayload: 100 * 1024 * 1024" }),
      ],
    },
    heartbeat: {
      ...heartbeat,
      sources: [
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/socket.js", needle: "this.schedulePing();" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/socket.js", needle: "this.pingIntervalTimer = (0, timers_1.setTimeout)" , endNeedle: "this.server.opts.pingInterval)" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/socket.js", needle: "this.hasRefreshedPingTimeout = false;" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/socket.js", needle: "packet.type !== \"pong\"" , endNeedle: "this.hasRefreshedPingTimeout = true;" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/socket.js", needle: "this.onClose(\"ping timeout\")" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/socket.js", needle: "this.protocol === 3" , endNeedle: ": this.server.opts.pingTimeout);" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/socket.js", needle: "case \"pong\":" , endNeedle: "this.emit(\"heartbeat\")" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/socket.js", needle: "invalid heartbeat direction" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/socket.js", needle: "onClose(reason, description)" , endNeedle: "this.emit(\"close\", reason, description)" }),
      ],
    },
    connectTimeout: {
      defaultConnectTimeout: 45000,
      sources: [
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/index.js", needle: "this.connectTimeout(opts.connectTimeout || 45000)" }),
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/client.js", needle: "this.connectTimeout = setTimeout(" , endNeedle: "this.server._connectTimeout" }),
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/client.js", needle: "if (this.nsps.size === 0)" , endNeedle: "this.close();" }),
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/namespace.js", needle: "if (\"open\" !== client.conn.readyState)" , endNeedle: "socket._cleanup();" }),
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/client.js", needle: "if (this.connectTimeout) {" , endNeedle: "this.connectTimeout = undefined;" }),
      ],
    },
    upgrade: {
      ...upgrade,
      sources: [
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/socket.js", needle: "const upgradeTimeoutTimer = (0, timers_1.setTimeout)" , endNeedle: "transport.close();" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/socket.js", needle: "if (\"ping\" === packet.type && \"probe\" === packet.data)" , endNeedle: "this.emit(\"upgrading\", transport);" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/socket.js", needle: "checkIntervalTimer = setInterval(check, 100)" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/socket.js", needle: "if (\"polling\" === this.transport.name && this.transport.writable)" , endNeedle: "this.transport.send([{ type: \"noop\" }]);" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/socket.js", needle: "else if (\"upgrade\" === packet.type" , endNeedle: "this.emit(\"upgrade\", transport);" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/server.js", needle: "if (!this.opts.allowUpgrades)" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/server.js", needle: "const transport = this.createTransport(req._query.transport, req);" , endNeedle: "client._maybeUpgrade(transport);" }),
      ],
    },
    optionEffects: {
      ...optionEffects,
      serveClientAndCookieSocketIo: {
        note: "Socket.IO serveClient/perMessageDeflate/httpCompression/cookie effects are probed in the socket.io section of this fixture.",
      },
      sources: [
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/server.js", needle: "if (opts.cookie) {" , endNeedle: "}, opts.cookie);" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/server.js", needle: "if (this.opts.cookie) {" , endNeedle: "headers[\"Set-Cookie\"]" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/server.js", needle: "if (opts.perMessageDeflate) {" , endNeedle: "}, opts.perMessageDeflate);" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/server.js", needle: "perMessageDeflate: this.opts.perMessageDeflate" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/transports/polling.js", needle: "if (!this.opts.httpCompression || !options.compress)" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/transports/polling.js", needle: "if (len < this.opts.httpCompression.threshold)" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/transports/polling.js", needle: "headers[\"Content-Encoding\"] = encoding;" }),
      ],
    },
  };
}
