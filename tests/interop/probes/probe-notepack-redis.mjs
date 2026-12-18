// allow: SIZE_OK — Todo 1 requires one deterministic notepack.io / redis-adapter 8.3.0+8.1.0 wire fixture generator whose canonical byte tables and observed adapter validation are ordered as one serialization table.
import assert from "node:assert/strict";
import {
  citation,
  getRefRoot,
  getRefRoot810,
  packageVersion,
  requireFrom,
  stableStringify,
  sha256Hex,
  hex,
  waitFor,
  sleep,
} from "./lib.mjs";
import { FakeRedisBus } from "./fake-redis.mjs";

function toFixtureValue(value) {
  if (Buffer.isBuffer(value)) {
    return { type: "Buffer", hex: value.toString("hex"), length: value.length };
  }
  if (Array.isArray(value)) return value.map(toFixtureValue);
  if (value && typeof value === "object") {
    const out = {};
    for (const key of Object.keys(value)) out[key] = toFixtureValue(value[key]);
    return out;
  }
  return value;
}

function fromFixtureValue(value) {
  if (value && typeof value === "object" && !Array.isArray(value)) {
    if (value.type === "Buffer" && typeof value.hex === "string") {
      return Buffer.from(value.hex, "hex");
    }
    const out = {};
    for (const key of Object.keys(value)) out[key] = fromFixtureValue(value[key]);
    return out;
  }
  if (Array.isArray(value)) return value.map(fromFixtureValue);
  return value;
}

function wireEntry(notepack, encoding, value) {
  if (encoding === "json") {
    const text = JSON.stringify(value);
    return {
      encoding: "json",
      value: toFixtureValue(value),
      text,
      hex: hex(Buffer.from(text, "utf8")),
    };
  }
  const encoded = notepack.encode(value);
  const decoded = notepack.decode(encoded);
  assert.deepStrictEqual(decoded, value, "notepack round-trip must preserve the fixture value");
  return {
    encoding: "msgpack",
    value: toFixtureValue(value),
    hex: encoded.toString("hex"),
    byteLength: encoded.length,
  };
}

function decodePublished(msg, notepack) {
  const payload = msg.payload;
  if (payload[0] === 0x7b) {
    return JSON.parse(payload.toString("utf8"));
  }
  return notepack.decode(payload);
}

function makeNormalizer(uidReplacements = {}) {
  const ids = new Map();
  let next = 0;
  return function normalize(value) {
    function walk(item, key) {
      if (Array.isArray(item)) return item.map((entry) => walk(entry));
      if (Buffer.isBuffer(item)) return item;
      if (item && typeof item === "object") {
        const out = {};
        for (const k of Object.keys(item)) out[k] = walk(item[k], k);
        return out;
      }
      if (typeof item === "string" && Object.prototype.hasOwnProperty.call(uidReplacements, item)) {
        return uidReplacements[item];
      }
      if (key === "requestId" && typeof item === "string") {
        if (!ids.has(item)) {
          ids.set(item, `REQ${String(next).padStart(3, "0")}`);
          next += 1;
        }
        return ids.get(item);
      }
      return item;
    }
    return walk(value);
  };
}

function normalizeChannel(channel, uidReplacements = {}) {
  let normalized = channel;
  for (const [raw, replacement] of Object.entries(uidReplacements)) {
    normalized = normalized.split(raw).join(replacement);
  }
  return normalized;
}

function normalizeMessages(messages, notepack, uidReplacements = {}) {
  const normalize = makeNormalizer(uidReplacements);
  return messages.map((msg) => {
    const value = normalize(decodePublished(msg, notepack));
    return {
      channel: normalizeChannel(msg.channel, uidReplacements),
      entry: wireEntry(notepack, msg.payload[0] === 0x7b ? "json" : "msgpack", value),
    };
  });
}

function makeNspStub(root, name = "/") {
  const parser = requireFrom(root, "socket.io-parser");
  const nsp = {
    name,
    server: { encoder: new parser.Encoder(), opts: {} },
    sockets: new Map(),
    _ids: 0,
    _serverSideEmitCalls: [],
    _onServerSideEmit(args) {
      this._serverSideEmitCalls.push(args.filter((arg) => typeof arg !== "function"));
      const last = args[args.length - 1];
      if (typeof last === "function") last("pong");
    },
  };
  return nsp;
}

function makeFakeSocket(id, { rooms = [], handshake = {}, data = {} } = {}) {
  const socket = {
    id,
    server: {},
    rooms: new Set(rooms.length ? rooms : [id]),
    handshake,
    data,
    acks: new Map(),
    client: { writeToEngine() {} },
    joinedRooms: [],
    leftRooms: [],
    disconnectedWith: null,
    notifyOutgoingListeners() {},
    join(room) {
      const list = Array.isArray(room) ? room : [room];
      for (const item of list) {
        this.rooms.add(item);
        this.joinedRooms.push(item);
      }
    },
    leave(room) {
      this.rooms.delete(room);
      this.leftRooms.push(room);
    },
    disconnect(close) {
      this.disconnectedWith = close;
    },
  };
  return socket;
}

function makePeerHandshake() {
  return {
    headers: { host: "peer.example", origin: "https://client.example" },
    time: "Fri Dec 18 2026 00:00:00 GMT+0000 (Coordinated Universal Time)",
    address: "127.0.0.1",
    xdomain: true,
    secure: false,
    issued: 1790000000000,
    url: "/socket.io/?EIO=4&transport=websocket",
    query: { EIO: "4", transport: "websocket" },
    auth: { token: "peer-token" },
    sessionStore: { secret: "must-be-stripped" },
  };
}

function peerPublishedSince(bus, start) {
  return bus.published.slice(start);
}

function expectedCanonical(notepack) {
  const rawOpts = { rooms: ["room1"], except: ["sid2"], flags: { timeout: 5000 } };
  const broadcastPacket = { type: 2, data: ["hello", "world"], nsp: "/" };
  const ackPacket = { type: 2, data: ["ack-event", "arg"], nsp: "/" };
  const fetchResponse = {
    requestId: "REQ000",
    sockets: [
      {
        id: "sidPeer",
        handshake: {
          headers: { host: "peer.example", origin: "https://client.example" },
          time: "Fri Dec 18 2026 00:00:00 GMT+0000 (Coordinated Universal Time)",
          address: "127.0.0.1",
          xdomain: true,
          secure: false,
          issued: 1790000000000,
          url: "/socket.io/?EIO=4&transport=websocket",
          query: { EIO: "4", transport: "websocket" },
          auth: { token: "peer-token" },
        },
        rooms: ["sidPeer", "roomA"],
        data: { role: "peer", n: 2 },
      },
    ],
  };
  const requestTypes = {
    "0": {
      name: "SOCKETS",
      senderInAdapterSource: false,
      request: wireEntry(notepack, "json", {
        uid: "UID000",
        requestId: "REQ000",
        type: 0,
        rooms: ["roomA"],
      }),
      response: wireEntry(notepack, "json", {
        requestId: "REQ000",
        sockets: ["sidPeer"],
      }),
      responseChannel: "socket.io-response#/#",
    },
    "1": {
      name: "ALL_ROOMS",
      request: wireEntry(notepack, "json", {
        uid: "UID000",
        requestId: "REQ000",
        type: 1,
      }),
      response: wireEntry(notepack, "json", {
        requestId: "REQ000",
        rooms: ["sidPeer", "roomA"],
      }),
    },
    "2": {
      name: "REMOTE_JOIN",
      modernRequest: wireEntry(notepack, "json", {
        uid: "UID000",
        type: 2,
        opts: { rooms: ["roomA"], except: [] },
        rooms: ["roomB"],
      }),
      legacyRequest: wireEntry(notepack, "json", {
        uid: "UID000",
        requestId: "REQ000",
        type: 2,
        sid: "sidPeer",
        room: "legacyRoom",
      }),
      legacyResponse: wireEntry(notepack, "json", { requestId: "REQ000" }),
    },
    "3": {
      name: "REMOTE_LEAVE",
      modernRequest: wireEntry(notepack, "json", {
        uid: "UID000",
        type: 3,
        opts: { rooms: ["roomA"], except: [] },
        rooms: ["roomB"],
      }),
      legacyRequest: wireEntry(notepack, "json", {
        uid: "UID000",
        requestId: "REQ000",
        type: 3,
        sid: "sidPeer",
        room: "legacyRoom",
      }),
      legacyResponse: wireEntry(notepack, "json", { requestId: "REQ000" }),
    },
    "4": {
      name: "REMOTE_DISCONNECT",
      modernRequest: wireEntry(notepack, "json", {
        uid: "UID000",
        type: 4,
        opts: { rooms: ["roomA"], except: [] },
        close: true,
      }),
      legacyRequest: wireEntry(notepack, "json", {
        uid: "UID000",
        requestId: "REQ000",
        type: 4,
        sid: "sidPeer",
        close: false,
      }),
      legacyResponse: wireEntry(notepack, "json", { requestId: "REQ000" }),
    },
    "5": {
      name: "REMOTE_FETCH",
      request: wireEntry(notepack, "json", {
        uid: "UID000",
        requestId: "REQ000",
        type: 5,
        opts: { rooms: [], except: [] },
      }),
      response: wireEntry(notepack, "json", fetchResponse),
      sanitization: {
        peerHandshakeInputKeys: Object.keys(makePeerHandshake()),
        responseHandshakeKeys: Object.keys(fetchResponse.sockets[0].handshake),
        sessionStoreStripped: true,
      },
    },
    "6": {
      name: "SERVER_SIDE_EMIT",
      noAckRequest: wireEntry(notepack, "json", {
        uid: "UID000",
        type: 6,
        data: ["hello", "world"],
      }),
      withAckRequest: wireEntry(notepack, "json", {
        uid: "UID000",
        requestId: "REQ000",
        type: 6,
        data: ["ping", "value"],
      }),
      ackResponse: wireEntry(notepack, "json", {
        type: 6,
        requestId: "REQ000",
        data: "pong",
      }),
    },
    "7": {
      name: "BROADCAST",
      request: wireEntry(notepack, "msgpack", {
        uid: "UID000",
        requestId: "REQ000",
        type: 7,
        packet: ackPacket,
        opts: { rooms: ["roomA"], except: [], flags: { timeout: 60 } },
      }),
    },
    "8": {
      name: "BROADCAST_CLIENT_COUNT",
      response: wireEntry(notepack, "json", {
        type: 8,
        requestId: "REQ000",
        clientCount: 1,
      }),
    },
    "9": {
      name: "BROADCAST_ACK",
      response: wireEntry(notepack, "msgpack", {
        type: 9,
        requestId: "REQ000",
        packet: "ack-value",
      }),
    },
  };
  return {
    primitives: {},
    rawOpts: {
      basic: wireEntry(notepack, "msgpack", rawOpts),
      withFlags: wireEntry(notepack, "msgpack", {
        rooms: ["room1", "room2"],
        except: ["sid2", "sid3"],
        flags: { compress: false, local: false, timeout: 1000 },
      }),
      empty: wireEntry(notepack, "msgpack", { rooms: [], except: [], flags: {} }),
    },
    channels: {
      defaultKey: {
        key: "socket.io",
        requestChannel: "socket.io-request#/#",
        responseChannel: "socket.io-response#/#",
        broadcastChannel: "socket.io#/#",
        specificResponseChannel: "socket.io-response#/#UID000#",
        broadcastSingleRoomChannel: "socket.io#/#room1#",
        pattern: "socket.io#/#*",
      },
      customKey: {
        key: "custom",
        requestChannel: "custom-request#/#",
        responseChannel: "custom-response#/#",
        broadcastChannel: "custom#/#",
        specificResponseChannel: "custom-response#/#UID000#",
        broadcastSingleRoomChannel: "custom#/#room1#",
        pattern: "custom#/#*",
      },
    },
    broadcastPayload: {
      singleRoom: {
        expectedChannel: "socket.io#/#room1#",
        payload: wireEntry(notepack, "msgpack", ["UID000", broadcastPacket, rawOpts]),
      },
      multiRoomDedupedExcept: {
        expectedChannel: "socket.io#/#",
        payload: wireEntry(notepack, "msgpack", [
          "UID000",
          { type: 2, data: ["hello", "world"], nsp: "/" },
          {
            rooms: ["room1", "room2"],
            except: ["sid2", "sid3"],
            flags: { compress: false, local: false, timeout: 1000 },
          },
        ]),
      },
      localFlagSuppressesPublish: true,
    },
    requestTypes,
    envelopeIndex: {
      requestTypeValues: {
        0: "SOCKETS",
        1: "ALL_ROOMS",
        2: "REMOTE_JOIN",
        3: "REMOTE_LEAVE",
        4: "REMOTE_DISCONNECT",
        5: "REMOTE_FETCH",
        6: "SERVER_SIDE_EMIT",
        7: "BROADCAST",
        8: "BROADCAST_CLIENT_COUNT",
        9: "BROADCAST_ACK",
      },
    },
    options: {
      defaults: {
        key: "socket.io",
        requestsTimeout: 5000,
        publishOnSpecificResponseChannel: false,
        parser: "notepack.io",
      },
      publishOnSpecificResponseChannel: {
        falseChannel: "socket.io-response#/#",
        trueChannel: "socket.io-response#/#UID000#",
      },
    },
    wireEncodingDetection: {
      jsonWhenFirstByte: "0x7b",
      msgpackOtherwise: true,
      channels: {
        requestChannel: "socket.io-request#/#",
        responseChannel: "socket.io-response#/#",
        specificResponseChannel: "socket.io-response#/#UID000#",
        pSubscribePattern: "socket.io#/#*",
      },
    },
  };
}

async function runWireProbe(adapterRoot, rootForStub, adapterOpts = {}) {
  const notepack = requireFrom(adapterRoot, "notepack.io");
  const bus = new FakeRedisBus();
  const { createAdapter } = requireFrom(adapterRoot, "@socket.io/redis-adapter");
  const requesterNsp = makeNspStub(rootForStub, "/");
  const peerNsp = makeNspStub(rootForStub, "/");
  const requester = createAdapter(bus.createClient(), bus.createClient(), {
    key: "socket.io",
    requestsTimeout: 100,
    ...adapterOpts,
  })(requesterNsp);
  const peer = createAdapter(bus.createClient(), bus.createClient(), {
    key: "socket.io",
    requestsTimeout: 100,
    ...adapterOpts,
  })(peerNsp);

  const uidMap = { [requester.uid]: "UID000" };
  const normalizedChannels = {
    requestChannel: normalizeChannel(requester.requestChannel, uidMap),
    responseChannel: normalizeChannel(requester.responseChannel, uidMap),
    broadcastChannel: normalizeChannel(requester.channel, uidMap),
    specificResponseChannel: normalizeChannel(requester.specificResponseChannel, uidMap),
    pattern: normalizeChannel(requester.channel + "*", uidMap),
  };

  const handshake = makePeerHandshake();
  const peerSocket = makeFakeSocket("sidPeer", {
    rooms: ["sidPeer", "roomA"],
    handshake,
    data: { role: "peer", n: 2 },
  });
  peer.addAll("sidPeer", new Set(["sidPeer", "roomA"]));
  peerNsp.sockets.set("sidPeer", peerSocket);

  const observed = {
    version: packageVersion(adapterRoot, "@socket.io/redis-adapter"),
    channels: normalizedChannels,
    options: {
      requestsTimeout: requester.requestsTimeout,
      publishOnSpecificResponseChannel: requester.publishOnSpecificResponseChannel,
      parserIsNotepack: requester.parser === notepack,
      parserVersion: packageVersion(adapterRoot, "notepack.io"),
    },
    serverCount: await requester.serverCount(),
    cases: {},
  };

  {
    const defaultBus = new FakeRedisBus();
    const defaultAdapter = createAdapter(
      defaultBus.createClient(),
      defaultBus.createClient(),
      {}
    )(makeNspStub(rootForStub, "/"));
    observed.defaultOptions = {
      requestsTimeout: defaultAdapter.requestsTimeout,
      publishOnSpecificResponseChannel: defaultAdapter.publishOnSpecificResponseChannel,
      broadcastChannel: defaultAdapter.channel,
      requestChannel: defaultAdapter.requestChannel,
      responseChannel: defaultAdapter.responseChannel,
      parserIsNotepack: defaultAdapter.parser === notepack,
    };
    await defaultAdapter.close();
  }


  // Broadcast single room.
  {
    const start = bus.published.length;
    requester.broadcast(
      { type: 2, data: ["hello", "world"] },
      { rooms: new Set(["room1"]), except: new Set(["sid2"]), flags: { timeout: 5000 } }
    );
    await sleep(10);
    const msgs = normalizeMessages(peerPublishedSince(bus, start), notepack, uidMap);
    observed.cases.broadcastSingleRoom = msgs;
  }

  // Broadcast multiple rooms, deduped except, flags.
  {
    const start = bus.published.length;
    requester.broadcast(
      { type: 2, data: ["hello", "world"] },
      {
        rooms: new Set(["room1", "room2"]),
        except: ["sid2", "sid2", "sid3"],
        flags: { compress: false, local: false, timeout: 1000 },
      }
    );
    await sleep(10);
    const msgs = normalizeMessages(peerPublishedSince(bus, start), notepack, uidMap);
    observed.cases.broadcastMultiRoom = msgs;
  }

  // local flag suppresses publish.
  {
    const start = bus.published.length;
    requester.broadcast(
      { type: 2, data: ["local-only"] },
      { rooms: new Set(), except: new Set(), flags: { local: true } }
    );
    await sleep(10);
    observed.cases.broadcastLocalFlag = {
      publishedCount: bus.published.length - start,
    };
  }

  // Broadcast with ack: type 7 request, type 8 client count, type 9 ack.
  {
    const start = bus.published.length;
    const clientCounts = [];
    const acks = [];
    requester.broadcastWithAck(
      { type: 2, data: ["ack-event", "arg"] },
      { rooms: new Set(["roomA"]), except: new Set(), flags: { timeout: 60 } },
      (count) => clientCounts.push(count),
      (arg) => acks.push(arg)
    );
    await waitFor(
      () => peerSocket.acks.size > 0,
      { timeout: 1000, label: "peer broadcastWithAck ack registration" }
    );
    await sleep(10);
    const peerAck = [...peerSocket.acks.values()][0];
    peerAck("ack-value");
    await waitFor(() => acks.length > 0, { timeout: 1000, label: "requester broadcast ack callback" });
    await sleep(80);
    const msgs = normalizeMessages(peerPublishedSince(bus, start), notepack, uidMap);
    observed.cases.broadcastWithAck = {
      messages: msgs,
      clientCountCallbackArgs: clientCounts,
      ackCallbackArgs: acks,
      ackRequestsSizeAfterTimeout: requester.ackRequests.size,
    };
  }

  // ALL_ROOMS.
  {
    const start = bus.published.length;
    const rooms = await requester.allRooms();
    const msgs = normalizeMessages(peerPublishedSince(bus, start), notepack, uidMap);
    observed.cases.allRooms = { messages: msgs, resolvedRoomsSorted: [...rooms].sort() };
  }

  // REMOTE_FETCH.
  {
    const start = bus.published.length;
    const sockets = await requester.fetchSockets({
      rooms: new Set(),
      except: new Set(),
      flags: {},
    });
    const msgs = normalizeMessages(peerPublishedSince(bus, start), notepack, uidMap);
    observed.cases.remoteFetch = {
      messages: msgs,
      resolvedIds: sockets.map((socket) => socket.id),
      handshakeSessionStoreStripped:
        sockets.length === 1 &&
        !Object.prototype.hasOwnProperty.call(sockets[0].handshake, "sessionStore"),
    };
  }

  // Modern REMOTE_JOIN / REMOTE_LEAVE / REMOTE_DISCONNECT.
  {
    let start = bus.published.length;
    requester.addSockets({ rooms: new Set(["roomA"]), except: new Set(), flags: {} }, ["roomB"]);
    await sleep(10);
    observed.cases.remoteJoinModern = {
      messages: normalizeMessages(peerPublishedSince(bus, start), notepack, uidMap),
      peerJoinedRoom: peerSocket.rooms.has("roomB"),
    };

    start = bus.published.length;
    requester.delSockets({ rooms: new Set(["roomA"]), except: new Set(), flags: {} }, ["roomB"]);
    await sleep(10);
    observed.cases.remoteLeaveModern = {
      messages: normalizeMessages(peerPublishedSince(bus, start), notepack, uidMap),
      peerLeftRoom: !peerSocket.rooms.has("roomB"),
    };

    start = bus.published.length;
    requester.disconnectSockets(
      { rooms: new Set(["roomA"]), except: new Set(), flags: {} },
      true
    );
    await sleep(10);
    observed.cases.remoteDisconnectModern = {
      messages: normalizeMessages(peerPublishedSince(bus, start), notepack, uidMap),
      peerDisconnectCloseArg: peerSocket.disconnectedWith,
    };
  }

  // SERVER_SIDE_EMIT no ack.
  {
    const start = bus.published.length;
    const localCallsBefore = requesterNsp._serverSideEmitCalls.length;
    requester.serverSideEmit(["hello", "world"]);
    await sleep(10);
    const msgs = normalizeMessages(peerPublishedSince(bus, start), notepack, uidMap);
    observed.cases.serverSideEmitNoAck = {
      messages: msgs,
      peerReceivedCalls: peerNsp._serverSideEmitCalls,
      localCallsDelta: requesterNsp._serverSideEmitCalls.length - localCallsBefore,
    };
  }

  // SERVER_SIDE_EMIT with ack.
  {
    const start = bus.published.length;
    const responses = await new Promise((resolve, reject) => {
      let settled = false;
      requester.serverSideEmit([
        "ping",
        "value",
        (err, values) => {
          if (settled) return;
          settled = true;
          if (err) reject(err);
          else resolve(values);
        },
      ]);
    });
    await sleep(10);
    const msgs = normalizeMessages(peerPublishedSince(bus, start), notepack, uidMap);
    observed.cases.serverSideEmitWithAck = {
      messages: msgs,
      responses,
    };
  }

  // publishOnSpecificResponseChannel / custom key behavior on a dedicated pair.
  {
    bus.clearPublished();
    const specificNsp = makeNspStub(rootForStub, "/");
    const specificPeerNsp = makeNspStub(rootForStub, "/");
    const specific = createAdapter(
      bus.createClient(),
      bus.createClient(),
      { key: "custom", requestsTimeout: 432, publishOnSpecificResponseChannel: true }
    )(specificNsp);
    const specificPeer = createAdapter(
      bus.createClient(),
      bus.createClient(),
      { key: "custom", requestsTimeout: 432, publishOnSpecificResponseChannel: true }
    )(specificPeerNsp);
    const specificUidMap = { [specific.uid]: "UID000" };
    const start = bus.published.length;
    const rooms = await specific.allRooms();
    await sleep(10);
    const msgs = normalizeMessages(peerPublishedSince(bus, start), notepack, specificUidMap);
    observed.cases.customKeySpecificResponseChannel = {
      channels: {
        key: "custom",
        requestChannel: normalizeChannel(specific.requestChannel, specificUidMap),
        responseChannel: normalizeChannel(specific.responseChannel, specificUidMap),
        broadcastChannel: normalizeChannel(specific.channel, specificUidMap),
        specificResponseChannel: normalizeChannel(specific.specificResponseChannel, specificUidMap),
        broadcastSingleRoomChannel: normalizeChannel(specific.channel + "room1#", specificUidMap),
        pattern: normalizeChannel(specific.channel + "*", specificUidMap),
      },
      requestsTimeout: specific.requestsTimeout,
      publishOnSpecificResponseChannel: specific.publishOnSpecificResponseChannel,
      messages: msgs,
      resolvedRoomsSorted: [...rooms].sort(),
    };
    await specific.close();
    await specificPeer.close();
  }

  await requester.close();
  await peer.close();
  bus.clearPublished();

  // Handler side: type 0 and legacy type 2/3/4 requests published by an external peer.
  {
    const handlerBus = new FakeRedisBus();
    const handlerNsp = makeNspStub(rootForStub, "/");
    const handler = createAdapter(handlerBus.createClient(), handlerBus.createClient(), {
      key: "socket.io",
      requestsTimeout: 100,
    })(handlerNsp);
    const handlerSocket = makeFakeSocket("sidPeer", {
      rooms: ["sidPeer", "roomA"],
      handshake: makePeerHandshake(),
      data: { role: "peer", n: 2 },
    });
    handler.addAll("sidPeer", new Set(["sidPeer", "roomA"]));
    handlerNsp.sockets.set("sidPeer", handlerSocket);
    const external = handlerBus.createClient();

    async function requestResponse(payload) {
      const start = handlerBus.published.length;
      external.publish(handler.requestChannel, JSON.stringify(payload));
      await waitFor(
        () =>
          handlerBus.published
            .slice(start)
            .some((msg) => msg.channel === handler.responseChannel),
        { timeout: 1000, label: `response for type ${payload.type}` }
      );
      const responseMessages = handlerBus.published
        .slice(start)
        .filter((msg) => msg.channel === handler.responseChannel);
      const msgs = normalizeMessages(responseMessages, notepack, {});
      return {
        request: wireEntry(notepack, "json", payload),
        messages: msgs,
      };
    }

    observed.cases.requestType0Sockets = await requestResponse({
      uid: "EXTERNAL",
      requestId: "REQ000",
      type: 0,
      rooms: ["roomA"],
    });

    const join = await requestResponse({
      uid: "EXTERNAL",
      requestId: "REQ000",
      type: 2,
      sid: "sidPeer",
      room: "legacyRoom",
    });
    observed.cases.remoteJoinLegacy = { ...join, peerHasLegacyRoom: handlerSocket.rooms.has("legacyRoom") };

    const leave = await requestResponse({
      uid: "EXTERNAL",
      requestId: "REQ000",
      type: 3,
      sid: "sidPeer",
      room: "legacyRoom",
    });
    observed.cases.remoteLeaveLegacy = { ...leave, peerHasLegacyRoom: handlerSocket.rooms.has("legacyRoom") };

    const disconnect = await requestResponse({
      uid: "EXTERNAL",
      requestId: "REQ000",
      type: 4,
      sid: "sidPeer",
      close: false,
    });
    observed.cases.remoteDisconnectLegacy = {
      ...disconnect,
      peerDisconnectCloseArg: handlerSocket.disconnectedWith,
    };
    await handler.close();
  }

  return observed;
}

function deepEqualCase(actual, expected, label, mismatches) {
  try {
    assert.deepStrictEqual(actual, expected);
    return true;
  } catch (error) {
    mismatches.push({
      label,
      message: error.message.split("\n")[0],
      actual: JSON.parse(JSON.stringify(actual)),
      expected: JSON.parse(JSON.stringify(expected)),
    });
    return false;
  }
}

function validateObservedAgainstCanonical(observed, canonical, notepack) {
  const mismatches = [];
  const single = observed.cases.broadcastSingleRoom[0];
  deepEqualCase(single.channel, canonical.broadcastPayload.singleRoom.expectedChannel, "broadcast channel", mismatches);
  deepEqualCase(single.entry, canonical.broadcastPayload.singleRoom.payload, "broadcast payload", mismatches);

  const multi = observed.cases.broadcastMultiRoom[0];
  deepEqualCase(multi.channel, canonical.broadcastPayload.multiRoomDedupedExcept.expectedChannel, "broadcast multi channel", mismatches);
  deepEqualCase(multi.entry, canonical.broadcastPayload.multiRoomDedupedExcept.payload, "broadcast multi payload", mismatches);
  deepEqualCase(
    observed.cases.broadcastLocalFlag,
    { publishedCount: 0 },
    "broadcast local suppression",
    mismatches
  );

  const ackCase = observed.cases.broadcastWithAck;
  const ackRequest = ackCase.messages.find((m) => m.entry.encoding === "msgpack" && m.entry.value?.type === 7);
  const clientCountMsg = ackCase.messages.find((m) => m.entry.encoding === "json" && m.entry.value?.type === 8);
  const ackMsg = ackCase.messages.find((m) => m.entry.encoding === "msgpack" && m.entry.value?.type === 9);
  deepEqualCase(ackRequest?.entry, canonical.requestTypes["7"].request, "broadcastWithAck type7 request", mismatches);
  deepEqualCase(ackRequest?.channel, "socket.io-request#/#", "broadcastWithAck type7 channel", mismatches);
  deepEqualCase(clientCountMsg?.entry, canonical.requestTypes["8"].response, "broadcast type8 client count", mismatches);
  deepEqualCase(clientCountMsg?.channel, "socket.io-response#/#", "broadcast type8 channel", mismatches);
  deepEqualCase(ackMsg?.entry, canonical.requestTypes["9"].response, "broadcast type9 ack", mismatches);
  deepEqualCase(ackMsg?.channel, "socket.io-response#/#", "broadcast type9 channel", mismatches);
  deepEqualCase(ackCase.ackCallbackArgs, ["ack-value"], "broadcast ack callback args", mismatches);
  deepEqualCase(ackCase.ackRequestsSizeAfterTimeout, 0, "broadcast ack cleanup", mismatches);

  const allRooms = observed.cases.allRooms;
  deepEqualCase(allRooms.messages[0]?.entry, canonical.requestTypes["1"].request, "ALL_ROOMS request", mismatches);
  deepEqualCase(allRooms.messages[1]?.entry, canonical.requestTypes["1"].response, "ALL_ROOMS response", mismatches);
  deepEqualCase(allRooms.messages[1]?.channel, "socket.io-response#/#", "ALL_ROOMS response channel", mismatches);
  deepEqualCase(allRooms.resolvedRoomsSorted, ["roomA", "sidPeer"], "ALL_ROOMS resolved", mismatches);

  const fetch = observed.cases.remoteFetch;
  deepEqualCase(fetch.messages[0]?.entry, canonical.requestTypes["5"].request, "REMOTE_FETCH request", mismatches);
  deepEqualCase(fetch.messages[1]?.entry, canonical.requestTypes["5"].response, "REMOTE_FETCH response", mismatches);
  deepEqualCase(fetch.handshakeSessionStoreStripped, true, "REMOTE_FETCH sessionStore stripped", mismatches);

  const joinModern = observed.cases.remoteJoinModern;
  deepEqualCase(joinModern.messages[0]?.entry, canonical.requestTypes["2"].modernRequest, "REMOTE_JOIN modern request", mismatches);
  deepEqualCase(joinModern.peerJoinedRoom, true, "REMOTE_JOIN modern peer effect", mismatches);
  const leaveModern = observed.cases.remoteLeaveModern;
  deepEqualCase(leaveModern.messages[0]?.entry, canonical.requestTypes["3"].modernRequest, "REMOTE_LEAVE modern request", mismatches);
  deepEqualCase(leaveModern.peerLeftRoom, true, "REMOTE_LEAVE modern peer effect", mismatches);
  const disconnectModern = observed.cases.remoteDisconnectModern;
  deepEqualCase(disconnectModern.messages[0]?.entry, canonical.requestTypes["4"].modernRequest, "REMOTE_DISCONNECT modern request", mismatches);
  deepEqualCase(disconnectModern.peerDisconnectCloseArg, true, "REMOTE_DISCONNECT modern peer effect", mismatches);

  const type0 = observed.cases.requestType0Sockets;
  deepEqualCase(type0.messages[0]?.entry, canonical.requestTypes["0"].response, "SOCKETS type0 response", mismatches);
  deepEqualCase(type0.messages[0]?.channel, canonical.requestTypes["0"].responseChannel, "SOCKETS type0 response channel", mismatches);

  for (const [key, type] of [
    ["remoteJoinLegacy", "2"],
    ["remoteLeaveLegacy", "3"],
    ["remoteDisconnectLegacy", "4"],
  ]) {
    const entry = observed.cases[key];
    deepEqualCase(entry.messages[0]?.entry, canonical.requestTypes[type].legacyResponse, `${key} response`, mismatches);
  }
  deepEqualCase(observed.cases.remoteJoinLegacy.peerHasLegacyRoom, true, "REMOTE_JOIN legacy peer effect", mismatches);
  deepEqualCase(observed.cases.remoteLeaveLegacy.peerHasLegacyRoom, false, "REMOTE_LEAVE legacy peer effect", mismatches);
  deepEqualCase(observed.cases.remoteDisconnectLegacy.peerDisconnectCloseArg, false, "REMOTE_DISCONNECT legacy peer effect", mismatches);

  const emitNoAck = observed.cases.serverSideEmitNoAck;
  deepEqualCase(emitNoAck.messages[0]?.entry, canonical.requestTypes["6"].noAckRequest, "SERVER_SIDE_EMIT no-ack request", mismatches);
  deepEqualCase(emitNoAck.localCallsDelta, 0, "SERVER_SIDE_EMIT self-exclusion", mismatches);
  const emitAck = observed.cases.serverSideEmitWithAck;
  deepEqualCase(emitAck.messages[0]?.entry, canonical.requestTypes["6"].withAckRequest, "SERVER_SIDE_EMIT with-ack request", mismatches);
  deepEqualCase(emitAck.messages[1]?.entry, canonical.requestTypes["6"].ackResponse, "SERVER_SIDE_EMIT ack response", mismatches);
  deepEqualCase(emitAck.messages[1]?.channel, "socket.io-response#/#", "SERVER_SIDE_EMIT ack response channel", mismatches);
  deepEqualCase(emitAck.responses, ["pong"], "SERVER_SIDE_EMIT ack responses", mismatches);

  const custom = observed.cases.customKeySpecificResponseChannel;
  deepEqualCase(custom.channels, canonical.channels.customKey, "custom key channels", mismatches);
  deepEqualCase(custom.requestsTimeout, 432, "custom requestsTimeout", mismatches);
  deepEqualCase(custom.publishOnSpecificResponseChannel, true, "custom publishOnSpecificResponseChannel", mismatches);
  deepEqualCase(custom.resolvedRoomsSorted, [], "custom allRooms resolved", mismatches);
  deepEqualCase(custom.messages[0]?.channel, "custom-request#/#", "custom request channel", mismatches);
  deepEqualCase(custom.messages[1]?.channel, "custom-response#/#UID000#", "specific response channel", mismatches);
  deepEqualCase(custom.messages[1]?.value ?? custom.messages[1]?.entry?.value, { requestId: "REQ000", rooms: [] }, "custom allRooms response shape", mismatches);

  deepEqualCase(observed.serverCount, 2, "serverCount from fake PUBSUB NUMSUB", mismatches);
  deepEqualCase(
    observed.options.parserIsNotepack,
    true,
    "default parser is notepack.io",
    mismatches
  );
  deepEqualCase(
    observed.defaultOptions,
    {
      requestsTimeout: 5000,
      publishOnSpecificResponseChannel: false,
      broadcastChannel:
        canonical.options.defaults.key === "socket.io"
          ? "socket.io#/#"
          : `${canonical.options.defaults.key}#/#`,
      requestChannel: "socket.io-request#/#",
      responseChannel: "socket.io-response#/#",
      parserIsNotepack: true,
    },
    "default adapter options",
    mismatches
  );

  return mismatches;
}

export async function probeNotepackRedis() {
  const root = getRefRoot();
  const root810 = getRefRoot810();
  const notepack = requireFrom(root, "notepack.io");
  const notepackVersion = packageVersion(root, "notepack.io");
  const redis830Version = packageVersion(root, "@socket.io/redis-adapter");
  const redis810Version = packageVersion(root810, "@socket.io/redis-adapter");
  const sioVersion = packageVersion(root, "socket.io");
  const eioVersion = packageVersion(root, "engine.io");

  const primitives = {
    null: { value: null, expectedType: "object" },
    booleanFalse: { value: false, expectedType: "boolean" },
    booleanTrue: { value: true, expectedType: "boolean" },
    positiveFixintZero: { value: 0, expectedType: "number" },
    positiveFixintOne: { value: 1, expectedType: "number" },
    positiveFixint127: { value: 127, expectedType: "number" },
    uint8_128: { value: 128, expectedType: "number" },
    uint16_256: { value: 256, expectedType: "number" },
    uint32_65536: { value: 65536, expectedType: "number" },
    uint64_4294967296: { value: 4294967296, expectedType: "number" },
    negativeFixintMinus1: { value: -1, expectedType: "number" },
    negativeFixintMinus32: { value: -32, expectedType: "number" },
    int8Minus33: { value: -33, expectedType: "number" },
    int16Minus129: { value: -129, expectedType: "number" },
    int32Minus32769: { value: -32769, expectedType: "number" },
    int64Minus2147483649: { value: -2147483649, expectedType: "number" },
    float64OnePointFive: { value: 1.5, expectedType: "number" },
    float64NegativeZeroPoint25: { value: -0.25, expectedType: "number" },
    stringEmpty: { value: "", expectedType: "string" },
    stringFixstrA: { value: "a", expectedType: "string" },
    stringFixstr31: { value: "x".repeat(31), expectedType: "string" },
    stringStr8_32: { value: "x".repeat(32), expectedType: "string" },
    stringUtf8Multibyte: { value: "你好", expectedType: "string" },
    arrayEmpty: { value: [], expectedType: "object" },
    arrayFix: { value: [1, "two", true, null], expectedType: "object" },
    array16: { value: Array.from({ length: 16 }, (_, index) => index), expectedType: "object" },
    mapEmpty: { value: {}, expectedType: "object" },
    mapFix: { value: { a: 1, rooms: [] }, expectedType: "object" },
    map16: {
      value: Object.fromEntries(Array.from({ length: 16 }, (_, index) => [`k${index}`, index])),
      expectedType: "object",
    },
    binU8_3: { value: Buffer.from([1, 2, 3]), expectedType: "object" },
    binU16_256: { value: Buffer.alloc(256, 0xab), expectedType: "object" },
  };
  const primitiveResults = {};
  for (const [key, spec] of Object.entries(primitives)) {
    const encoded = notepack.encode(spec.value);
    const decoded = notepack.decode(encoded);
    assert.deepStrictEqual(decoded, spec.value, `notepack ${key} round-trip`);
    primitiveResults[key] = {
      valueType: Buffer.isBuffer(spec.value) ? "Buffer" : typeof spec.value,
      value: toFixtureValue(spec.value),
      expectedDecodedType: spec.expectedType,
      hex: encoded.toString("hex"),
      byteLength: encoded.length,
    };
  }
  const keyOrder = notepack.encode({ b: 2, a: 1 });
  primitiveResults.mapKeyOrderPreserved = {
    valueType: "object",
    value: { b: 2, a: 1 },
    hex: keyOrder.toString("hex"),
    byteLength: keyOrder.length,
    note: "notepack preserves JavaScript object insertion order for map keys",
  };

  const canonical = expectedCanonical(notepack);

  const observed830 = await runWireProbe(root, root, { key: "socket.io", requestsTimeout: 100 });
  const mismatches830 = validateObservedAgainstCanonical(observed830, canonical, notepack);
  if (mismatches830.length) {
    throw new Error(`redis-adapter ${redis830Version} wire mismatches: ${JSON.stringify(mismatches830)}`);
  }

  const observed810 = await runWireProbe(root810, root, { key: "socket.io", requestsTimeout: 100 });
  const mismatches810 = validateObservedAgainstCanonical(observed810, canonical, notepack);
  if (mismatches810.length) {
    throw new Error(`redis-adapter ${redis810Version} wire mismatches: ${JSON.stringify(mismatches810)}`);
  }
  const comparable830 = { ...observed830, version: undefined };
  const comparable810 = { ...observed810, version: undefined };
  const parityWith830 = stableStringify(comparable810) === stableStringify(comparable830);

  return {
    meta: {
      generator: "tests/interop/probes/run-all.mjs",
      referenceVersions: {
        "socket.io": sioVersion,
        "engine.io": eioVersion,
        "@socket.io/redis-adapter": redis830Version,
        "@socket.io/redis-adapter-8.1.0": redis810Version,
        "notepack.io": notepackVersion,
      },
      commands: [
        "SOCKETIO_NODE_REF_ROOT=<node_modules> node tests/interop/probes/run-all.mjs",
        "SOCKETIO_NODE_REF_ROOT_810=<node_modules-with-redis-adapter-8.1.0> node tests/interop/probes/run-all.mjs",
        "node tests/interop/probes/verify-fixture.mjs",
      ],
      deterministic: true,
      note: "All bit patterns are generated by the local notepack.io encoder from the exact objects shown; observed adapter messages are normalized only for generated uid/requestId values and validated deep-equal against the canonical shapes.",
    },
    sources: {
      notepack: [
        citation({ root, pkg: "notepack.io", version: notepackVersion, rel: "lib/encode.js", needle: "function _encode(bytes, defers, value)" }),
        citation({ root, pkg: "notepack.io", version: notepackVersion, rel: "lib/encode.js", needle: "bytes.push(0xcb);" }),
        citation({ root, pkg: "notepack.io", version: notepackVersion, rel: "lib/encode.js", needle: "if (value < 0x80)" , endNeedle: "bytes.push(value);" }),
        citation({ root, pkg: "notepack.io", version: notepackVersion, rel: "lib/encode.js", needle: "if (value instanceof Buffer)" , endNeedle: "return size + length;" }),
        citation({ root, pkg: "notepack.io", version: notepackVersion, rel: "lib/encode.js", needle: "if (Array.isArray(value))" , endNeedle: "return size;" }),
        citation({ root, pkg: "notepack.io", version: notepackVersion, rel: "lib/encode.js", needle: "if (length < 0x10) { // fixmap" , endNeedle: "return size;" }),
        citation({ root, pkg: "notepack.io", version: notepackVersion, rel: "lib/encode.js", needle: "const keys = [], allKeys = Object.keys(value);" }),
        citation({ root, pkg: "notepack.io", version: notepackVersion, rel: "lib/decode.js", needle: "if (prefix < 0xc0)" , endNeedle: "return this.str(prefix & 0x1f);" }),
        citation({ root, pkg: "notepack.io", version: notepackVersion, rel: "lib/decode.js", needle: "case 0xcf:" , endNeedle: "return hi + lo;" }),
      ],
      redisAdapter830: [
        citation({ root, pkg: "@socket.io/redis-adapter", version: redis830Version, rel: "dist/index.js", needle: "var RequestType;" , endNeedle: "RequestType[RequestType[\"BROADCAST_ACK\"] = 9]" }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redis830Version, rel: "dist/index.js", needle: "this.requestChannel = prefix + \"-request#\"" }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redis830Version, rel: "dist/index.js", needle: "this.specificResponseChannel = this.responseChannel + this.uid + \"#\";" }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redis830Version, rel: "dist/index.js", needle: "this.requestsTimeout = opts.requestsTimeout || 5000;" }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redis830Version, rel: "dist/index.js", needle: "this.publishOnSpecificResponseChannel =" , endNeedle: "!!opts.publishOnSpecificResponseChannel;" }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redis830Version, rel: "dist/index.js", needle: "this.parser = opts.parser || msgpack;" }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redis830Version, rel: "dist/index.js", needle: "if (msg[0] === 0x7b) {" , endNeedle: "request = JSON.parse(msg.toString());" }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redis830Version, rel: "dist/index.js", needle: "case RequestType.SOCKETS:" , endNeedle: "this.publishResponse(request, response);" }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redis830Version, rel: "dist/index.js", needle: "case RequestType.ALL_ROOMS:" , endNeedle: "this.publishResponse(request, response);" }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redis830Version, rel: "dist/index.js", needle: "case RequestType.REMOTE_JOIN:" , endNeedle: "this.publishResponse(request, response);" }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redis830Version, rel: "dist/index.js", needle: "case RequestType.REMOTE_LEAVE:" , endNeedle: "this.publishResponse(request, response);" }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redis830Version, rel: "dist/index.js", needle: "case RequestType.REMOTE_DISCONNECT:" , endNeedle: "this.publishResponse(request, response);" }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redis830Version, rel: "dist/index.js", needle: "case RequestType.REMOTE_FETCH:" , endNeedle: "data: socket.data," }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redis830Version, rel: "dist/index.js", needle: "case RequestType.SERVER_SIDE_EMIT:" , endNeedle: "request.data.push(callback);" }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redis830Version, rel: "dist/index.js", needle: "case RequestType.BROADCAST: {" , endNeedle: "break;" }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redis830Version, rel: "dist/index.js", needle: "publishResponse(request, response) {" , endNeedle: "this.pubClient.publish(responseChannel, response);" }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redis830Version, rel: "dist/index.js", needle: "broadcast(packet, opts) {" , endNeedle: "super.broadcast(packet, opts);" }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redis830Version, rel: "dist/index.js", needle: "broadcastWithAck(packet, opts, clientCountCallback, ack) {" , endNeedle: "super.broadcastWithAck(packet, opts, clientCountCallback, ack);" }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redis830Version, rel: "dist/index.js", needle: "async fetchSockets(opts) {" , endNeedle: "this.pubClient.publish(this.requestChannel, request);" }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redis830Version, rel: "dist/index.js", needle: "addSockets(opts, rooms) {" , endNeedle: "this.pubClient.publish(this.requestChannel, request);" }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redis830Version, rel: "dist/index.js", needle: "delSockets(opts, rooms) {" , endNeedle: "this.pubClient.publish(this.requestChannel, request);" }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redis830Version, rel: "dist/index.js", needle: "disconnectSockets(opts, close) {" , endNeedle: "this.pubClient.publish(this.requestChannel, request);" }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redis830Version, rel: "dist/index.js", needle: "serverSideEmit(packet) {" , endNeedle: "this.pubClient.publish(this.requestChannel, request);" }),
        citation({ root, pkg: "@socket.io/redis-adapter", version: redis830Version, rel: "dist/index.js", needle: "async serverSideEmitWithAck(packet) {" , endNeedle: "this.pubClient.publish(this.requestChannel, request);" }),
      ],
      redisAdapter810: [
        citation({ root: root810, pkg: "@socket.io/redis-adapter", version: redis810Version, rel: "dist/index.js", needle: "var RequestType;" , endNeedle: "RequestType[RequestType[\"BROADCAST_ACK\"] = 9]" }),
        citation({ root: root810, pkg: "@socket.io/redis-adapter", version: redis810Version, rel: "dist/index.js", needle: "this.requestChannel = prefix + \"-request#\"" }),
        citation({ root: root810, pkg: "@socket.io/redis-adapter", version: redis810Version, rel: "dist/index.js", needle: "this.specificResponseChannel = this.responseChannel + this.uid + \"#\";" }),
        citation({ root: root810, pkg: "@socket.io/redis-adapter", version: redis810Version, rel: "dist/index.js", needle: "this.parser = opts.parser || msgpack;" }),
        citation({ root: root810, pkg: "@socket.io/redis-adapter", version: redis810Version, rel: "dist/index.js", needle: "publishResponse(request, response) {" , endNeedle: "this.pubClient.publish(responseChannel, response);" }),
        citation({ root: root810, pkg: "@socket.io/redis-adapter", version: redis810Version, rel: "dist/index.js", needle: "broadcast(packet, opts) {" , endNeedle: "super.broadcast(packet, opts);" }),
        citation({ root: root810, pkg: "@socket.io/redis-adapter", version: redis810Version, rel: "dist/index.js", needle: "serverCount() {" }),
      ],
    },
    notepack: {
      version: notepackVersion,
      primitives: primitiveResults,
      rawOpts: canonical.rawOpts,
    },
    channels: canonical.channels,
    options: canonical.options,
    envelopeIndex: canonical.envelopeIndex,
    wireEncodingDetection: canonical.wireEncodingDetection,
    broadcastPayload: canonical.broadcastPayload,
    requestTypes: canonical.requestTypes,
    adapterObserved: {
      "8.3.0": observed830,
      "8.1.0": {
        version: observed810.version,
        options: observed810.options,
        channels: observed810.channels,
        serverCount: observed810.serverCount,
        parityWith830,
        observedDigestSha256: sha256Hex(stableStringify(observed810)),
        mismatches: mismatches810,
      },
    },
    validation: {
      redis830MatchesCanonical: mismatches830.length === 0,
      redis810MatchesCanonical: mismatches810.length === 0,
      redis810ObservedEquals830: parityWith830,
    },
  };
}
