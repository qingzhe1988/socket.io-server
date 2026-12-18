// allow: SIZE_OK — Todo 1 requires one deterministic Socket.IO 4.8.4 probe pipeline covering acks, serverSideEmit, fetchSockets, CORS, conn.packet, listeners and options with source citations; splitting would only add indirection around sequential live socket scenarios.
import http from "node:http";
import { createRequire } from "node:module";
import {
  citation,
  getRefRoot,
  packageVersion,
  requireFrom,
  withTimeout,
  sleep,
  waitFor,
  listenHttpServer,
  closeHttpServer,
  errorShape,
  sortedUnique,
} from "./lib.mjs";
import { FakeRedisBus } from "./fake-redis.mjs";

const require = createRequire(import.meta.url);

function rawHttpRequest(port, { method = "GET", path: urlPath = "/", headers = {}, body } = {}) {
  return new Promise((resolve, reject) => {
    const req = http.request(
      { host: "127.0.0.1", port, path: urlPath, method, headers },
      (res) => {
        const chunks = [];
        res.on("data", (chunk) => chunks.push(chunk));
        res.on("end", () => {
          resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(chunks) });
        });
      }
    );
    req.setTimeout(5000, () => req.destroy(new Error(`HTTP timeout: ${method} ${urlPath}`)));
    req.on("error", reject);
    if (body !== undefined) req.write(body);
    req.end();
  });
}

function pickHeaders(headers, names) {
  const out = {};
  for (const name of names) {
    if (headers[name] !== undefined) out[name] = headers[name];
  }
  return out;
}

function corsHeaderSubset(headers) {
  const out = {};
  for (const key of Object.keys(headers).sort()) {
    if (
      key.startsWith("access-control-") ||
      key === "vary" ||
      key === "content-type"
    ) {
      out[key] = headers[key];
    }
  }
  return out;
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

async function startIoServer(root, { opts = {}, adapter = null, setup = null } = {}) {
  const { Server } = requireFrom(root, "socket.io");
  const ioClient = requireFrom(root, "socket.io-client");
  const httpServer = http.createServer((req, res) => {
    res.writeHead(404, { "content-type": "text/plain" });
    res.end("not found");
  });
  const serverOpts = { pingInterval: 60000, pingTimeout: 60000, ...opts };
  if (adapter) serverOpts.adapter = adapter;
  const io = new Server(httpServer, serverOpts);
  if (setup) setup(io);
  const port = await listenHttpServer(httpServer);
  const clients = [];
  return {
    io,
    httpServer,
    port,
    ioClient,
    async connect(clientOpts = {}) {
      const socket = ioClient(`http://127.0.0.1:${port}`, {
        transports: ["websocket"],
        reconnection: false,
        forceNew: true,
        ...clientOpts,
      });
      clients.push(socket);
      await new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error("client connect timeout")), 3000);
        socket.once("connect", () => {
          clearTimeout(timer);
          resolve();
        });
        socket.once("connect_error", (error) => {
          clearTimeout(timer);
          reject(error);
        });
      });
      return socket;
    },
    async close() {
      for (const client of clients) {
        try {
          client.disconnect();
          if (typeof client.close === "function") client.close();
        } catch {
          // ignore
        }
      }
      try {
        await withTimeout(Promise.resolve(io.close()), 3000, "io.close");
      } catch {
        try {
          io.engine?.close();
        } catch {
          // ignore
        }
      }
      await closeHttpServer(httpServer);
    },
  };
}

function createRedisAdapter(root, bus, adapterOpts = {}) {
  const { createAdapter } = requireFrom(root, "@socket.io/redis-adapter");
  const pub = bus.createClient();
  const sub = bus.createClient();
  return {
    pub,
    sub,
    factory: createAdapter(pub, sub, { key: "socket.io", requestsTimeout: 150, ...adapterOpts }),
  };
}

async function probeAckSemantics(root) {
  const server = await startIoServer(root, { opts: { pingInterval: 60000, pingTimeout: 60000 } });
  const serverSockets = [];
  server.io.on("connection", (socket) => {
    serverSockets.push(socket);
  });
  try {
    const c1 = await server.connect();
    const c2 = await server.connect();
    await waitFor(() => serverSockets.length === 2, { label: "two server sockets" });
    const s1 = serverSockets[0];

    c1.on("ask", (q, cb) => cb("A1", "A2"));
    c2.on("ask", (q, cb) => cb("A1", "A2"));
    c1.on("broadcast-all", (cb) => cb("ok"));
    c2.on("broadcast-all", (cb) => cb("ok"));
    c1.on("broadcast-partial", (cb) => cb("yes"));
    // c2 intentionally has no listener for broadcast-partial -> no ack.

    const singleSuccess = await withTimeout(
      new Promise((resolve) => {
        s1.timeout(150).emit("ask", "question", (err, ...args) => {
          const acksSizeWhenCallbackInvoked = s1.acks.size;
          setTimeout(() => {
            resolve({
              error: errorShape(err),
              args,
              acksSizeWhenCallbackInvoked,
              acksSizeAfterCallback: s1.acks.size,
            });
          }, 20);
        });
      }),
      2000,
      "single ack success"
    );

    const singleTimeout = await withTimeout(
      new Promise((resolve) => {
        s1.timeout(70).emit("no-such-event", "question", (err, ...args) => {
          resolve({
            error: errorShape(err),
            args,
            argCount: args.length,
            acksSizeAfterTimeout: s1.acks.size,
          });
        });
      }),
      2000,
      "single ack timeout"
    );

    const emitWithAckSuccess = await s1.timeout(150).emitWithAck("ask", "question");
    let emitWithAckTimeout = null;
    try {
      await s1.timeout(70).emitWithAck("no-such-event", "question");
    } catch (error) {
      emitWithAckTimeout = {
        error: errorShape(error),
        acksSizeAfterTimeout: s1.acks.size,
      };
    }

    const retSocketNoAck = s1.emit("ret-check", "x");
    const retSocketWithAck = s1.timeout(100).emit("ask", "ret", () => {});
    await sleep(20);

    let broadcastAllRet = null;
    const broadcastAll = await withTimeout(
      new Promise((resolve) => {
        broadcastAllRet = server.io.timeout(300).emit("broadcast-all", (err, responses) => {
          setTimeout(() => {
            resolve({
              error: errorShape(err),
              responses,
              responsesSorted: [...responses].sort(),
              responseCount: responses.length,
              acksSizes: serverSockets.map((socket) => socket.acks.size),
            });
          }, 20);
        });
      }),
      2500,
      "broadcast ack all"
    );

    let broadcastPartialRet = null;
    const broadcastPartial = await withTimeout(
      new Promise((resolve) => {
        broadcastPartialRet = server.io.timeout(100).emit("broadcast-partial", (err, responses) => {
          resolve({
            error: errorShape(err),
            responses,
            responseCount: responses.length,
            acksSizesAfterTimeout: serverSockets.map((socket) => socket.acks.size),
          });
        });
      }),
      2500,
      "broadcast ack partial"
    );

    const broadcastZero = await withTimeout(
      new Promise((resolve) => {
        server.io.to("nobody").timeout(150).emit("zero-event", (err, responses) => {
          resolve({
            error: errorShape(err),
            responses,
            responseCount: responses.length,
          });
        });
      }),
      2500,
      "broadcast ack zero recipients"
    );

    let broadcastNoAckRet = null;
    let broadcastWithAckRet = null;
    const broadcastRetNoAck = server.io.emit("ret-broadcast", "x");
    const broadcastRetWithAck = await withTimeout(
      new Promise((resolve) => {
        broadcastWithAckRet = server.io.timeout(200).emit("broadcast-all", (err) => {
          resolve(broadcastWithAckRet);
        });
      }),
      2500,
      "broadcast with ack return"
    );
    broadcastNoAckRet = server.io.to("room-x").emit("ret-broadcast", "x");

    return {
      singleSocket: {
        success: singleSuccess,
        timeout: singleTimeout,
        emitWithAckSuccess,
        emitWithAckTimeout,
        emitReturnsTrue: retSocketNoAck === true && retSocketWithAck === true,
      },
      broadcast: {
        allAck: broadcastAll,
        partialAckTimeout: broadcastPartial,
        zeroRecipients: broadcastZero,
        emitReturnsTrue:
          broadcastRetNoAck === true &&
          broadcastRetWithAck === true &&
          broadcastWithAckRet === true,
        emitReturnValues: {
          ioNoAck: broadcastRetNoAck,
          ioWithAck: broadcastWithAckRet,
          operatorNoAck: broadcastNoAckRet,
        },
      },
    };
  } finally {
    await server.close();
  }
}

async function probeListenersAndOnAny(root) {
  const server = await startIoServer(root, { opts: { pingInterval: 60000, pingTimeout: 60000 } });
  let serverSocket;
  server.io.on("connection", (socket) => {
    serverSocket = socket;
  });
  try {
    const client = await server.connect();
    await waitFor(() => Boolean(serverSocket), { label: "server socket" });

    const namedCalls = [];
    function l1(...args) {
      const ack = args.pop();
      namedCalls.push({
        payload: args,
        ackIsFunction: typeof ack === "function",
      });
      if (typeof ack === "function") {
        ack("ok");
        ack("ignored-second-call");
      }
    }
    function l2() {}
    serverSocket.on("ev", l1);
    serverSocket.on("ev", l2);
    const listenersAfterOn = serverSocket.listeners("ev").length;
    const listenersAreSameFunctions =
      serverSocket.listeners("ev")[0] === l1 && serverSocket.listeners("ev")[1] === l2;
    serverSocket.once("once-ev", () => {});
    const listenersOnce = serverSocket.listeners("once-ev").length;
    serverSocket.off("ev", l2);
    const listenersAfterOff = serverSocket.listeners("ev").length;

    let anyArgs = null;
    let anyCallCount = 0;
    serverSocket.onAny((...args) => {
      anyCallCount += 1;
      anyArgs = {
        argCount: args.length,
        eventName: args[0],
        payload: args.slice(1, -1),
        lastArgumentIsFunction: typeof args[args.length - 1] === "function",
      };
    });

    const ackInvocations = [];
    await new Promise((resolve) => {
      client.emit("ev", 1, "two", (...args) => {
        ackInvocations.push(args);
        setTimeout(resolve, 80);
      });
    });
    await waitFor(() => Boolean(anyArgs), { label: "onAny invocation" });

    serverSocket.removeAllListeners("ev");
    const listenersAfterRemoveAllEv = serverSocket.listeners("ev").length;
    serverSocket.on("ev2", l2);
    serverSocket.removeAllListeners();
    const listenersAfterRemoveAllAll = serverSocket.listeners("ev2").length;

    let reservedEventError = null;
    try {
      serverSocket.emit("disconnect");
    } catch (error) {
      reservedEventError = errorShape(error);
    }
    let reservedBroadcastError = null;
    try {
      server.io.emit("connect");
    } catch (error) {
      reservedBroadcastError = errorShape(error);
    }

    return {
      listeners: {
        afterOn: listenersAfterOn,
        listenersAreSameFunctions,
        onceListenerRegistered: listenersOnce,
        afterOff: listenersAfterOff,
        afterRemoveAllListenersEvent: listenersAfterRemoveAllEv,
        afterRemoveAllListenersNoArgs: listenersAfterRemoveAllAll,
      },
      onAny: {
        ...anyArgs,
        callCount: anyCallCount,
        namedListenerCalls: namedCalls,
      },
      ackArgumentPosition: {
        onAnyEventNameIndex: 0,
        onAnyLastArgIsAckFunction: anyArgs.lastArgumentIsFunction,
        onAnyPayloadArgs: anyArgs.payload,
        namedListenerPayloadArgs: namedCalls[0]?.payload ?? null,
        namedListenerLastArgIsAckFunction: namedCalls[0]?.ackIsFunction ?? null,
        ackCallbackResult: ackInvocations[0] ?? null,
        ackInvocationCount: ackInvocations.length,
        doubleAckCallIgnored: ackInvocations.length === 1,
      },
      reservedEvents: {
        socketEmitError: reservedEventError,
        broadcastEmitError: reservedBroadcastError,
      },
    };
  } finally {
    await server.close();
  }
}

async function probeConnPacket(root) {
  const server = await startIoServer(root, {
    opts: { pingInterval: 250, pingTimeout: 2000 },
  });
  const packets = [];
  let serverSocket;
  server.io.on("connection", (socket) => {
    serverSocket = socket;
    socket.conn.on("packet", (packet) => {
      packets.push({
        type: packet.type,
        data: packet.data === undefined ? null : packet.data,
        keys: Object.keys(packet),
      });
    });
  });
  try {
    const client = await server.connect();
    await waitFor(() => Boolean(serverSocket), { label: "server socket" });
    client.emit("probe", "hi");
    await waitFor(() => packets.some((p) => p.type === "message"), {
      timeout: 2000,
      label: "conn packet message",
    });
    await waitFor(() => packets.some((p) => p.type === "pong"), {
      timeout: 2500,
      label: "conn packet pong",
    });
    const messagePacket = packets.find((p) => p.type === "message");
    const pongPacket = packets.find((p) => p.type === "pong");
    return {
      eventName: "packet",
      firstMessagePacket: messagePacket,
      pongPacket,
      observedTypes: sortedUnique(packets.map((p) => p.type)),
      includesIncomingPong: Boolean(pongPacket),
      includesIncomingMessage: Boolean(messagePacket),
      excludesServerPing: !packets.some((p) => p.type === "ping"),
    };
  } finally {
    await server.close();
  }
}

function normalizeQuery(query) {
  const out = {};
  for (const key of Object.keys(query).sort()) out[key] = query[key];
  return out;
}

function normalizeUrl(url, port) {
  if (typeof url !== "string") return url ?? null;
  return url.replace(`127.0.0.1:${port}`, "127.0.0.1:<port>");
}

async function probeFetchSocketsLocal(root) {
  const server = await startIoServer(root, { opts: { pingInterval: 60000, pingTimeout: 60000 } });
  let serverSocket;
  server.io.on("connection", (socket) => {
    serverSocket = socket;
    socket.handshake.sessionStore = { secret: "local-store" };
    socket.data = { role: "local", n: 1 };
    socket.join("roomLocal");
  });
  try {
    const client = await server.connect({ auth: { token: "abc" }, query: { q: "1" } });
    await waitFor(() => Boolean(serverSocket), { label: "local server socket" });
    const fetched = await server.io.fetchSockets();
    await waitFor(() => fetched.length === 1, { label: "one local socket" });
    const entry = fetched[0];
    const handshake = entry.handshake;
    return {
      count: fetched.length,
      isLocalSocket: Boolean(entry.server) && Boolean(entry.client),
      constructorName: entry.constructor?.name || null,
      hasOwnServerProperty: Object.prototype.hasOwnProperty.call(entry, "server"),
      idIsString: typeof entry.id === "string",
      roomsIsSet: entry.rooms instanceof Set,
      roomsNormalized: [...entry.rooms]
        .map((room) => (room === entry.id ? "<localSid>" : room))
        .sort(),
      data: entry.data,
      handshakeKeys: Object.keys(handshake).sort(),
      handshakeHasSessionStore: Object.prototype.hasOwnProperty.call(handshake, "sessionStore"),
      handshakeSessionStore: handshake.sessionStore ?? null,
      handshakeAuth: handshake.auth,
      handshakeQuery: normalizeQuery(handshake.query),
      handshakeUrl: normalizeUrl(handshake.url, server.port),
      handshakeAddress: handshake.address,
      handshakeSecure: handshake.secure,
      handshakeXdomain: handshake.xdomain,
      handshakeIssuedIsNumber: typeof handshake.issued === "number",
      handshakeTimeIsString: typeof handshake.time === "string",
      handshakeHeaderNames: Object.keys(handshake.headers).sort(),
      clientConnected: client.connected,
    };
  } finally {
    await server.close();
  }
}

async function probeFetchSocketsRemoteWithRedis(root) {
  const bus = new FakeRedisBus();
  const adapterA = createRedisAdapter(root, bus, { requestsTimeout: 200 });
  const adapterB = createRedisAdapter(root, bus, { requestsTimeout: 200 });
  const serverA = await startIoServer(root, { adapter: adapterA.factory });
  const serverB = await startIoServer(root, { adapter: adapterB.factory });
  const socketsA = [];
  const socketsB = [];
  serverA.io.on("connection", (socket) => {
    socketsA.push(socket);
    socket.handshake.sessionStore = { secret: "local-store" };
    socket.data = { role: "local", n: 1 };
    socket.join("roomLocal");
  });
  serverB.io.on("connection", (socket) => {
    socketsB.push(socket);
    socket.handshake.sessionStore = { secret: "remote-store" };
    socket.data = { role: "worker", n: 2 };
    socket.join("roomRemote");
  });
  try {
    const clientA = await serverA.connect({ auth: { token: "local" }, query: { q: "1" } });
    const clientB = await serverB.connect({ auth: { token: "remote" }, query: { q: "2" } });
    await waitFor(() => socketsA.length === 1 && socketsB.length === 1, {
      label: "both redis server sockets",
    });

    bus.clearPublished();
    const fetched = await serverA.io.fetchSockets();
    const localEntry = fetched.find((socket) => socket.data?.role === "local");
    const remoteEntry = fetched.find((socket) => socket.data?.role === "worker");
    const remoteSocketId = socketsB[0].id;
    const remoteHandshake = remoteEntry.handshake;

    const publishedDecoded = bus.published.map((msg) => ({
      channel: msg.channel,
      text: msg.payload.toString("utf8"),
    }));
    const remoteFetchResponse = publishedDecoded
      .filter((msg) => msg.channel.startsWith("socket.io-response#/#"))
      .map((msg) => {
        try {
          return JSON.parse(msg.text);
        } catch {
          return null;
        }
      })
      .find((value) => value && Array.isArray(value.sockets) && value.sockets.length === 1);
    const wireSocket = remoteFetchResponse?.sockets?.[0] ?? null;

    // Attach client B listener before remote socket emit.
    const remoteCheckPromise = new Promise((resolve) => {
      clientB.once("remote-check", (...args) => resolve(args));
    });
    const remoteEmitReturn = remoteEntry.emit("remote-check", "payload");
    const remoteCheckArgs = await withTimeout(remoteCheckPromise, 2000, "remote socket emit delivery");

    const inRoom = await serverA.io.in("roomRemote").fetchSockets();

    return {
      local: {
        isLocalSocket: Boolean(localEntry.server) && Boolean(localEntry.client),
        isRemoteSocket: localEntry.constructor?.name === "RemoteSocket",
        handshakeHasSessionStore: Object.prototype.hasOwnProperty.call(
          localEntry.handshake,
          "sessionStore"
        ),
        data: localEntry.data,
      },
      remote: {
        found: Boolean(remoteEntry),
        constructorName: remoteEntry.constructor?.name || null,
        isRemoteSocket: remoteEntry.constructor?.name === "RemoteSocket",
        hasOwnServerProperty: Object.prototype.hasOwnProperty.call(remoteEntry, "server"),
        hasOperator: Boolean(remoteEntry.operator),
        operatorFlags: remoteEntry.operator?.flags || {},
        idIsString: typeof remoteEntry.id === "string",
        idMatchesPeerSocketId: remoteEntry.id === remoteSocketId,
        roomsIsSet: remoteEntry.rooms instanceof Set,
        roomsNormalized: [...remoteEntry.rooms]
          .map((room) => (room === remoteEntry.id ? "<remoteSid>" : room))
          .sort(),
        data: remoteEntry.data,
        handshakeKeys: Object.keys(remoteHandshake).sort(),
        handshakeHasSessionStore: Object.prototype.hasOwnProperty.call(
          remoteHandshake,
          "sessionStore"
        ),
        handshakeAuth: remoteHandshake.auth,
        handshakeQuery: normalizeQuery(remoteHandshake.query),
        handshakeUrl: normalizeUrl(remoteHandshake.url, serverB.port),
        handshakeAddress: remoteHandshake.address,
        handshakeSecure: remoteHandshake.secure,
        handshakeXdomain: remoteHandshake.xdomain,
        handshakeIssuedIsNumber: typeof remoteHandshake.issued === "number",
        handshakeTimeIsString: typeof remoteHandshake.time === "string",
        handshakeHeaderNames: Object.keys(remoteHandshake.headers).sort(),
        hasJoin: typeof remoteEntry.join === "function",
        hasLeave: typeof remoteEntry.leave === "function",
        hasDisconnect: typeof remoteEntry.disconnect === "function",
        hasTimeout: typeof remoteEntry.timeout === "function",
        emitReturnsTrue: remoteEmitReturn === true,
        emittedArgsReceivedByClient: remoteCheckArgs,
      },
      remoteFetchResponseWire: {
        found: Boolean(remoteFetchResponse),
        socketKeys: wireSocket ? Object.keys(wireSocket) : [],
        handshakeKeys: wireSocket?.handshake ? Object.keys(wireSocket.handshake).sort() : [],
        handshakeHasSessionStore: wireSocket?.handshake
          ? Object.prototype.hasOwnProperty.call(wireSocket.handshake, "sessionStore")
          : null,
        handshakeAuth: wireSocket?.handshake?.auth ?? null,
        rooms: Array.isArray(wireSocket?.rooms)
          ? wireSocket.rooms.map((room) => (room === wireSocket.id ? "<remoteSid>" : room)).sort()
          : [],
        data: wireSocket?.data ?? null,
      },
      roomFetch: {
        count: inRoom.length,
        isRemote: inRoom[0]?.constructor?.name === "RemoteSocket",
      },
      clientsConnected: {
        clientA: clientA.connected,
        clientB: clientB.connected,
      },
    };
  } finally {
    await Promise.all([serverA.close(), serverB.close()]);
  }
}

async function probeServerSideEmit(root) {
  async function createCluster(peerCount, { requestsTimeout = 150, handlers = {} } = {}) {
    const bus = new FakeRedisBus();
    const servers = [];
    for (let i = 0; i < peerCount + 1; i += 1) {
      const adapter = createRedisAdapter(root, bus, { requestsTimeout });
      const server = await startIoServer(root, { adapter: adapter.factory });
      servers.push(server);
    }
    return { bus, servers };
  }

  const result = {};

  // Zero peers.
  {
    const { servers } = await createCluster(0);
    try {
      const localCalls = [];
      servers[0].io.on("ping", (...args) => localCalls.push(args));
      const responses = await servers[0].io.serverSideEmitWithAck("ping", "x");
      const callbackForm = await new Promise((resolve) => {
        const ret = servers[0].io.serverSideEmit("ping", "y", (err, responsesCb) =>
          resolve({ ret, err: errorShape(err), responses: responsesCb })
        );
      });
      result.zeroPeers = {
        promiseResponses: responses,
        callbackForm,
        localHandlerCalls: localCalls.length,
      };
    } finally {
      await Promise.all(servers.map((s) => s.close()));
    }
  }

  // One peer + self-exclusion + no-ack serverSideEmit.
  {
    const { servers } = await createCluster(1);
    try {
      const localCalls = [];
      const peerCalls = [];
      servers[0].io.on("ping", (...args) => localCalls.push(args));
      servers[1].io.on("ping", (arg, cb) => {
        peerCalls.push(arg);
        cb(`pong:${arg}`);
      });
      const responses = await servers[0].io.serverSideEmitWithAck("ping", "x");
      const callbackForm = await new Promise((resolve, reject) => {
        try {
          const ret = servers[0].io.serverSideEmit("ping", "x", (err, responsesCb) =>
            resolve({ ret, err: errorShape(err), responses: responsesCb })
          );
          if (ret !== true) reject(new Error(`expected true, got ${ret}`));
        } catch (error) {
          reject(error);
        }
      });
      let notifyRet = null;
      const peerNotify = new Promise((resolve) => {
        servers[1].io.on("notify", (...args) => resolve(args));
      });
      notifyRet = servers[0].io.serverSideEmit("notify", "hello");
      const peerNotifyArgs = await withTimeout(peerNotify, 2000, "peer notify");
      let reservedError = null;
      try {
        servers[0].io.serverSideEmit("connect");
      } catch (error) {
        reservedError = errorShape(error);
      }
      result.onePeer = {
        promiseResponses: responses,
        callbackForm,
        localHandlerCalls: localCalls.length,
        peerHandlerCalls: peerCalls,
        peerNotifyArgs,
        notifyReturnTrue: notifyRet === true,
        reservedEventError: reservedError,
      };
    } finally {
      await Promise.all(servers.map((s) => s.close()));
    }
  }

  // Multiple peers.
  {
    const { servers } = await createCluster(2);
    try {
      const localCalls = [];
      const peerCalls = [];
      servers[0].io.on("multi", (...args) => localCalls.push(args));
      servers[1].io.on("multi", (arg, cb) => {
        peerCalls.push(["peer1", arg]);
        cb("p2");
      });
      servers[2].io.on("multi", (arg, cb) => {
        peerCalls.push(["peer2", arg]);
        cb("p3");
      });
      const responses = await servers[0].io.serverSideEmitWithAck("multi", "arg");
      result.multiPeer = {
        responsesSorted: [...responses].sort(),
        responsesCount: responses.length,
        localHandlerCalls: localCalls.length,
        peerHandlerCallsSorted: peerCalls.map((x) => x.join(":")).sort(),
      };
    } finally {
      await Promise.all(servers.map((s) => s.close()));
    }
  }

  // Timeout with zero responses and partial responses.
  {
    const { servers } = await createCluster(2, { requestsTimeout: 70 });
    try {
      const peerCalls = [];
      servers[1].io.on("timeout-none", () => {
        peerCalls.push("peer1");
      });
      servers[2].io.on("timeout-none", () => {
        peerCalls.push("peer2");
      });
      let timeoutNone = null;
      try {
        await servers[0].io.serverSideEmitWithAck("timeout-none", "x");
      } catch (error) {
        timeoutNone = {
          error: errorShape(error),
          responses: error.responses ?? null,
          requestsMapSizeAfter: servers[0].io.sockets.adapter.requests.size,
          peerCalls: peerCalls.slice().sort(),
        };
      }

      const partialCalls = [];
      servers[1].io.on("timeout-partial", (arg, cb) => {
        partialCalls.push(["peer1", arg]);
        cb("ok");
      });
      servers[2].io.on("timeout-partial", () => {
        partialCalls.push(["peer2"]);
      });
      let timeoutPartial = null;
      try {
        await servers[0].io.serverSideEmitWithAck("timeout-partial", "y");
      } catch (error) {
        timeoutPartial = {
          error: errorShape(error),
          responses: error.responses ?? null,
          requestsMapSizeAfter: servers[0].io.sockets.adapter.requests.size,
          peerCalls: partialCalls.map((x) => x.join(":")).sort(),
        };
      }
      result.timeout = {
        noResponses: timeoutNone,
        partialResponses: timeoutPartial,
      };
    } finally {
      await Promise.all(servers.map((s) => s.close()));
    }
  }

  return result;
}

async function probeCors(root) {
  const configs = [
    { name: "disabledDefault", opts: {} },
    { name: "originFalse", opts: { cors: { origin: false } } },
    { name: "wildcardWithCredentials", opts: { cors: { origin: "*", credentials: true } } },
    {
      name: "originArrayWithCredentials",
      opts: { cors: { origin: ["https://a.example", "https://b.example"], credentials: true } },
    },
  ];
  const results = {};
  for (const config of configs) {
    const server = await startIoServer(root, { opts: config.opts });
    try {
      const handshakePath = "/socket.io/?EIO=4&transport=polling";
      const fetchWithOrigin = async (origin) => {
        const res = await rawHttpRequest(server.port, {
          path: handshakePath,
          headers: { origin, connection: "close" },
        });
        return {
          status: res.status,
          headers: corsHeaderSubset(res.headers),
        };
      };
      const preflightWithOrigin = async (origin, requestHeaders = "x-custom") => {
        const res = await rawHttpRequest(server.port, {
          method: "OPTIONS",
          path: handshakePath,
          headers: {
            origin,
            "access-control-request-method": "GET",
            "access-control-request-headers": requestHeaders,
            connection: "close",
          },
        });
        let body = null;
        if (res.body.length) {
          try {
            body = JSON.parse(res.body.toString("utf8"));
          } catch {
            body = res.body.toString("utf8");
          }
        }
        return {
          status: res.status,
          headers: corsHeaderSubset(res.headers),
          body,
        };
      };
      if (config.name === "originArrayWithCredentials") {
        results[config.name] = {
          allowedHandshake: await fetchWithOrigin("https://a.example"),
          disallowedHandshake: await fetchWithOrigin("https://evil.example"),
          allowedPreflight: await preflightWithOrigin("https://a.example"),
          disallowedPreflight: await preflightWithOrigin("https://evil.example"),
        };
      } else {
        results[config.name] = {
          handshake: await fetchWithOrigin("https://client.example"),
          preflight: await preflightWithOrigin("https://client.example"),
        };
      }
    } finally {
      await server.close();
    }
  }
  return results;
}

async function probeOptionEffectsSocketIo(root) {
  const result = {};
  const WebSocket = requireFrom(root, "ws");

  // serveClient default true vs false.
  {
    const serverDefault = await startIoServer(root, { opts: {} });
    try {
      const res = await rawHttpRequest(serverDefault.port, {
        path: "/socket.io/socket.io.js",
        headers: { connection: "close" },
      });
      result.serveClient = {
        defaultGetterValue: serverDefault.io.serveClient(),
        defaultStatus: res.status,
        defaultHeaders: pickHeaders(res.headers, ["content-type", "content-length", "cache-control", "etag"]),
        defaultBodyStartsWith: res.body.toString("utf8").slice(0, 20),
        defaultBodyNonEmpty: res.body.length > 0,
      };
    } finally {
      await serverDefault.close();
    }
    const serverFalse = await startIoServer(root, { opts: { serveClient: false } });
    try {
      const res = await rawHttpRequest(serverFalse.port, {
        path: "/socket.io/socket.io.js",
        headers: { connection: "close" },
      });
      result.serveClient.falseGetterValue = serverFalse.io.serveClient();
      result.serveClient.falseStatus = res.status;
      result.serveClient.falseBody = res.body.toString("utf8");
      result.serveClient.falseHeaders = pickHeaders(res.headers, ["content-type", "content-length"]);
    } finally {
      await serverFalse.close();
    }
  }

  // Socket.IO cookie + option pass-through to engine, and perMessageDeflate/httpCompression.
  {
    const server = await startIoServer(root, {
      opts: {
        cookie: true,
        serveClient: false,
        perMessageDeflate: true,
        httpCompression: false,
      },
    });
    try {
      const handshake = await rawHttpRequest(server.port, {
        path: "/socket.io/?EIO=4&transport=polling",
        headers: { connection: "close" },
      });
      const text = handshake.body.toString("utf8");
      const openPacket = JSON.parse(text.slice(1));
      const setCookie = handshake.headers["set-cookie"];
      const normalized = (Array.isArray(setCookie) ? setCookie : setCookie ? [setCookie] : []).map(
        (value) => value.replace(openPacket.sid, "<sid>")
      );
      result.optionPassthrough = {
        engineOptions: {
          cookie: server.io.engine.opts.cookie,
          perMessageDeflate: server.io.engine.opts.perMessageDeflate,
          httpCompression: server.io.engine.opts.httpCompression,
        },
        serveClientGetter: server.io.serveClient(),
        handshakeStatus: handshake.status,
        setCookieHeaders: normalized,
        maxPayload: openPacket.maxPayload,
      };
    } finally {
      await server.close();
    }
  }

  // connectTimeout without CONNECT and middleware slow beyond/below connectTimeout.
  {
    const server = await startIoServer(root, { opts: { connectTimeout: 70 } });
    try {
      const ws = new WebSocket(
        `ws://127.0.0.1:${server.port}/socket.io/?EIO=4&transport=websocket`,
        { perMessageDeflate: false }
      );
      const bufferedMessages = [];
      ws.on("message", (data) => bufferedMessages.push(data));
      await waitForEvent(ws, "open", 2000);
      await waitFor(() => bufferedMessages.length > 0, {
        timeout: 2000,
        label: "socket.io engine open packet",
      });
      const openPacketText = bufferedMessages[0].toString();
      const closePromise = waitForEvent(ws, "close", 2000);
      const [closeCode, closeReason] = await closePromise;
      await waitFor(() => server.io.engine.clientsCount === 0, {
        timeout: 2000,
        label: "engine clientsCount zero after connectTimeout",
      });
      result.connectTimeout = {
        connectTimeoutMs: 70,
        openPacketStartsWithZero: openPacketText.startsWith("0"),
        closedWithoutSioConnect: true,
        websocketCloseCode: closeCode,
        websocketCloseReason: closeReason.toString(),
        engineClientsCountAfter: server.io.engine.clientsCount,
        socketCountAfter: server.io.sockets.sockets.size,
      };
    } finally {
      await server.close();
    }
  }
  {
    const server = await startIoServer(root, {
      opts: { connectTimeout: 70 },
      setup(io) {
        io.use((socket, next) => {
          setTimeout(next, 180);
        });
      },
    });
    try {
      let connected = false;
      let connectErrors = [];
      let disconnectInfo = null;
      const socket = server.ioClient(`http://127.0.0.1:${server.port}`, {
        transports: ["websocket"],
        reconnection: false,
        forceNew: true,
      });
      socket.on("connect", () => {
        connected = true;
      });
      socket.on("connect_error", (error) => connectErrors.push(errorShape(error)));
      socket.on("disconnect", (reason, description) => {
        disconnectInfo = {
          reason,
          description:
            description === undefined
              ? null
              : typeof description === "string"
                ? description
                : description?.description || description?.message || String(description),
        };
      });
      await sleep(320);
      result.middlewareSlowBeyondConnectTimeout = {
        clientConnected: connected,
        connectErrors,
        disconnectInfo,
        serverSocketCount: server.io.sockets.sockets.size,
        preConnectSocketCount: server.io.of("/")._preConnectSockets.size,
      };
      socket.disconnect();
      socket.close();
    } finally {
      await server.close();
    }
  }
  {
    const server = await startIoServer(root, {
      opts: { connectTimeout: 70 },
      setup(io) {
        io.use((socket, next) => {
          setTimeout(next, 25);
        });
      },
    });
    try {
      const client = await server.connect();
      await sleep(120);
      result.middlewareSlowWithinConnectTimeout = {
        connected: client.connected,
        stillConnectedAfterConnectTimeout: client.connected,
        serverSocketCount: server.io.sockets.sockets.size,
      };
    } finally {
      await server.close();
    }
  }
  {
    const server = await startIoServer(root, {
      opts: {},
      setup(io) {
        io.use((socket, next) => {
          const err = new Error("denied");
          err.data = { code: 7 };
          next(err);
        });
      },
    });
    try {
      const error = await withTimeout(
        new Promise((resolve) => {
          const socket = server.ioClient(`http://127.0.0.1:${server.port}`, {
            transports: ["websocket"],
            reconnection: false,
            forceNew: true,
          });
          socket.once("connect_error", (err) => resolve(err));
        }),
        2000,
        "middleware connect_error"
      );
      result.middlewareError = {
        message: error.message,
        data: error.data ?? null,
        name: error.name || null,
        isError: error instanceof Error,
      };
    } finally {
      await server.close();
    }
  }

  return result;
}

export async function probeSocketIo(root = getRefRoot()) {
  const sioVersion = packageVersion(root, "socket.io");
  const eioVersion = packageVersion(root, "engine.io");
  const parserVersion = packageVersion(root, "socket.io-parser");
  const redisVersion = packageVersion(root, "@socket.io/redis-adapter");

  return {
    meta: {
      referenceVersions: {
        "socket.io": sioVersion,
        "engine.io": eioVersion,
        "socket.io-parser": parserVersion,
        "@socket.io/redis-adapter": redisVersion,
        "socket.io-client": packageVersion(root, "socket.io-client"),
      },
    },
    acks: await probeAckSemantics(root),
    listenersAndOnAny: await probeListenersAndOnAny(root),
    connPacket: await probeConnPacket(root),
    fetchSocketsLocal: await probeFetchSocketsLocal(root),
    fetchSocketsRemote: await probeFetchSocketsRemoteWithRedis(root),
    serverSideEmit: await probeServerSideEmit(root),
    cors: await probeCors(root),
    optionEffects: await probeOptionEffectsSocketIo(root),
    sources: {
      ackAndBroadcast: [
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/socket.js", needle: "registerAckCallback(id, ack)" , endNeedle: "new Error(\"operation has timed out\")" }),
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/socket.js", needle: "ack.call(this, new Error(\"operation has timed out\"))" }),
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/socket.js", needle: "ack.apply(this, [null, ...args]);" }),
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/socket.js", needle: "ack.apply(this, packet.data);" , endNeedle: "this.acks.delete(packet.id);" }),
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/broadcast-operator.js", needle: "const timer = setTimeout(() => {" , endNeedle: "new Error(\"operation has timed out\")" }),
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/broadcast-operator.js", needle: "socket.acks.delete(packetId);" }),
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/broadcast-operator.js", needle: "expectedServerCount === actualServerCount &&" , endNeedle: "this.flags.expectSingleResponse ? responses[0] : responses" }),
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/broadcast-operator.js", needle: "emit(ev, ...args) {" , endNeedle: "return true;" }),
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/socket.js", needle: "emit(ev, ...args) {" , endNeedle: "return true;" }),
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/socket.js", needle: "emitWithAck(ev, ...args) {" , endNeedle: "this.emit(ev, ...args);" }),
      ],
      listenersAndOnAny: [
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/socket.js", needle: "onevent(packet) {" , endNeedle: "this.dispatch(args);" }),
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/socket.js", needle: "onAny(listener) {" , endNeedle: "return this;" }),
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/socket.js", needle: "ack(id) {" , endNeedle: "sent = true;" }),
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/typed-events.js", needle: "listeners(event) {" , endNeedle: "return super.listeners(event);" }),
        citation({ root, pkg: "socket.io-parser", version: parserVersion, rel: "build/cjs/index.js", needle: "const RESERVED_EVENTS = [" , endNeedle: "];" }),
      ],
      connPacket: [
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/socket.js", needle: "onPacket(packet) {" , endNeedle: "this.emit(\"packet\", packet);" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/socket.js", needle: "this.emit(\"data\", packet.data);" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/transports/websocket.js", needle: "super.onData(message);" }),
        citation({ root, pkg: "engine.io-parser", version: packageVersion(root, "engine.io-parser"), rel: "build/cjs/decodePacket.js", needle: "return encodedPacket.length > 1" , endNeedle: "};" }),
      ],
      fetchSockets: [
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/broadcast-operator.js", needle: "fetchSockets() {" , endNeedle: "return new RemoteSocket(this.adapter, socket);" }),
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/broadcast-operator.js", needle: "class RemoteSocket {" , endNeedle: "expectSingleResponse: true" }),
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/socket.js", needle: "buildHandshake(auth) {" , endNeedle: "auth," }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redisVersion, rel: "dist/index.js", needle: "case RequestType.REMOTE_FETCH:" , endNeedle: "this.publishResponse(request, response);" }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redisVersion, rel: "dist/index.js", needle: "const _a = socket.handshake" , endNeedle: "data: socket.data," }),
      ],
      serverSideEmit: [
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/namespace.js", needle: "serverSideEmit(ev, ...args) {" , endNeedle: "return true;" }),
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/namespace.js", needle: "serverSideEmitWithAck(ev, ...args) {" , endNeedle: "this.serverSideEmit(ev, ...args);" }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redisVersion, rel: "dist/index.js", needle: "case RequestType.SERVER_SIDE_EMIT:" , endNeedle: "this.nsp._onServerSideEmit(request.data);" }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redisVersion, rel: "dist/index.js", needle: "async serverSideEmitWithAck(packet) {" , endNeedle: "this.pubClient.publish(this.requestChannel, request);" }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redisVersion, rel: "dist/index.js", needle: "timeout reached: only ${storedRequest.responses.length} responses received out of ${storedRequest.numSub}" }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redisVersion, rel: "dist/index.js", needle: "case RequestType.SERVER_SIDE_EMIT:" , endNeedle: "this.requests.delete(requestId);" }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redisVersion, rel: "dist/index.js", needle: "serverSideEmit(packet) {" , endNeedle: "this.pubClient.publish(this.requestChannel, request);" }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redisVersion, rel: "dist/index.js", needle: "if (request.uid === this.uid) {" , endNeedle: "return;" }),
      ],
      cors: [
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/index.js", needle: "this.path(opts.path || \"/socket.io\");" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/server.js", needle: "if (this.opts.cors) {" , endNeedle: "this.use(require(\"cors\")(this.opts.cors));" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/server.js", needle: "cors: false," }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/server.js", needle: "if (\"GET\" !== req.method)" , endNeedle: "BAD_HANDSHAKE_METHOD" }),
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/index.js", needle: "if (this.opts.cors) {" , endNeedle: "this._corsMiddleware = (0, cors_1.default)(this.opts.cors);" }),
      ],
      options: [
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/index.js", needle: "this.serveClient(false !== opts.serveClient);" }),
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/index.js", needle: "serveClient(v) {" , endNeedle: "return this;" }),
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/index.js", needle: "if (this._serveClient) {" , endNeedle: "this.attachServe(srv);" }),
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/index.js", needle: "attachServe(srv) {" , endNeedle: "for (let i = 0; i < evs.length; i++) {" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/server.js", needle: "if (opts.cookie) {" , endNeedle: "}, opts.cookie);" }),
        citation({ root, pkg: "engine.io", version: eioVersion, rel: "build/server.js", needle: "if (opts.perMessageDeflate) {" , endNeedle: "}, opts.perMessageDeflate);" }),
      ],
      connectTimeoutAndMiddleware: [
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/index.js", needle: "this.connectTimeout(opts.connectTimeout || 45000);" }),
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/client.js", needle: "this.connectTimeout = setTimeout(" , endNeedle: "this.server._connectTimeout" }),
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/client.js", needle: "if (this.connectTimeout) {" , endNeedle: "this.connectTimeout = undefined;" }),
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/namespace.js", needle: "this.run(socket, (err) => {" , endNeedle: "this._doConnect(socket, fn);" }),
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/namespace.js", needle: "if (err) {" , endNeedle: "socket._error({" }),
        citation({ root, pkg: "socket.io", version: sioVersion, rel: "dist/namespace.js", needle: "run(socket, fn) {" , endNeedle: "run(0);" }),
      ],
    },
  };
}
