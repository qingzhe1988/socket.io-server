import assert from "node:assert/strict";
import {
  DEFAULT_KEY,
  RedisAdmin,
  ScenarioContext,
  sleep,
  waitFor,
} from "./runtime.mjs";
import { startNodePeer, startTestHost, stopProcess } from "./process.mjs";
import {
  closeSocket,
  closeSockets,
  connectSocket,
  emitAck,
  installEventListener,
  joinRoom,
  toBuffer,
  waitForDisconnect,
} from "./clients.mjs";

export const SOCKET_IO_PEERS = [
  { alias: "socket.io-4-6-1", version: "4.6.1" },
  { alias: "socket.io-4-8-1", version: "4.8.1" },
  { alias: "socket.io-4-8-4", version: "4.8.4" },
];

export const ADAPTER_PEERS = [
  { alias: "socket.io-redis-adapter-8-1-0", version: "8.1.0" },
  { alias: "socket.io-redis-adapter-8-3-0", version: "8.3.0" },
];

export const RESPONSE_MODES = [
  { csSpecific: false, nodeSpecific: false, label: "shared/shared" },
  { csSpecific: false, nodeSpecific: true, label: "shared/specific" },
  { csSpecific: true, nodeSpecific: false, label: "specific/shared" },
  { csSpecific: true, nodeSpecific: true, label: "specific/specific" },
];

function flattenAckValues(responses) {
  return responses.map((item) => {
    if (Array.isArray(item)) {
      return item.length > 0 ? item[0] : undefined;
    }
    return item;
  });
}

function createTracker(socket, label) {
  const tracker = {
    socket,
    label,
    events: [],
    clear() {
      tracker.events.length = 0;
    },
    listen(event, { autoAck } = {}) {
      installEventListener(socket, event, (payload, ack) => {
        tracker.events.push({ event, args: payload });
        if (ack && autoAck !== undefined) {
          const response = typeof autoAck === "function" ? autoAck(payload, socket) : autoAck;
          if (response !== undefined) {
            ack(...(Array.isArray(response) ? response : [response]));
          }
        }
      });
    },
    waitFor(event, { timeoutMs = 4000, predicate, count = 1 } = {}) {
      return waitFor(
        () => {
          const matches = tracker.events.filter(
            (entry) => entry.event === event && (!predicate || predicate(entry.args)),
          );
          return matches.length >= count ? matches : null;
        },
        { timeoutMs, label: `${label} event '${event}'` },
      );
    },
    hasEvent(event) {
      return tracker.events.some((entry) => entry.event === event);
    },
  };
  return tracker;
}

function attachCommonListeners(tracker) {
  tracker.listen("matrix-ack-event", { autoAck: (_payload, socket) => `ack:${socket.id}` });
  tracker.listen("matrix-timeout-event");
  tracker.listen("matrix-node-broadcast");
  tracker.listen("matrix-cs-broadcast");
  tracker.listen("matrix-bin-node");
  tracker.listen("matrix-bin-cs", { autoAck: (_payload, socket) => `bin-ack:${socket.id}` });
}

function clientIds(entries) {
  return entries.map((entry) => entry.id).sort();
}

function findClientsByRole(sockets) {
  const localIds = sockets.filter((socket) => socket.isLocal).map((socket) => socket.id);
  const remoteIds = sockets.filter((socket) => !socket.isLocal).map((socket) => socket.id);
  return { localIds, remoteIds };
}

async function runCell({ redis, admin, socketIoPeer, adapterPeer, mode, ctx, tmpDir, requestsTimeout, fault }) {
  const cellId = `${socketIoPeer.version}/${adapterPeer.version}/${mode.label}`;
  const token = `${socketIoPeer.version.replaceAll(".", "")}-${adapterPeer.version.replaceAll(".", "")}-${
    mode.csSpecific ? "csT" : "csF"
  }-${mode.nodeSpecific ? "nodeT" : "nodeF"}`;
  const key = DEFAULT_KEY;
  const csRoom = `cs-${token}`;
  const nodeRoom = `node-${token}`;
  const sharedRoom = `shared-${token}`;
  const kickRoom = `kick-${token}`;
  const kickCloseRoom = `kick-close-${token}`;
  const remoteJoinRoom = `remote-join-${token}`;
  const requestChannel = `${key}-request#/#`;
  const responseChannel = `${key}-response#/#`;
  const cell = {
    id: cellId,
    socketIoVersion: socketIoPeer.version,
    adapterVersion: adapterPeer.version,
    csPublishOnSpecificResponseChannel: mode.csSpecific,
    nodePublishOnSpecificResponseChannel: mode.nodeSpecific,
    ok: false,
    checks: [],
  };
  ctx.setExtra("cells", [...(ctx.extra.cells || []), cell]);
  console.log(`  --- cell ${cellId} ---`);

  async function check(name, fn) {
    const started = Date.now();
    try {
      const detail = await fn();
      const entry = { name, ok: true, durationMs: Date.now() - started };
      if (detail !== undefined) {
        entry.detail = detail;
      }
      cell.checks.push(entry);
      ctx.checks.push({ ...entry, name: `matrix:${cellId}:${name}` });
      console.log(`  PASS [${cellId}] ${name}`);
      return detail;
    } catch (error) {
      const entry = {
        name,
        ok: false,
        durationMs: Date.now() - started,
        error: error?.message || String(error),
      };
      cell.checks.push(entry);
      ctx.checks.push({ ...entry, name: `matrix:${cellId}:${name}` });
      console.log(`  FAIL [${cellId}] ${name}: ${entry.error}`);
      throw error;
    }
  }

  let host = null;
  let peer = null;
  let csWs = null;
  let csPoll = null;
  let nodeWs = null;
  let nodePoll = null;
  const extraSockets = [];

  try {
    host = await startTestHost({
      mode: "gateway-device",
      redis,
      key,
      specific: mode.csSpecific,
      requestsTimeout,
      tmpDir,
    });
    peer = await startNodePeer({
      socketIoAlias: socketIoPeer.alias,
      adapterAlias: adapterPeer.alias,
      redis,
      key,
      specific: mode.nodeSpecific,
      requestsTimeout,
      tmpDir,
    });
    const peerUid = (await peer.state()).channels.uid;

    csWs = await connectSocket({
      url: host.baseUrl,
      path: "/",
      transports: ["websocket"],
      auth: { sn: csRoom, version: "1.0.0" },
      label: `${cellId}:cs-ws`,
    });
    csPoll = await connectSocket({
      url: host.baseUrl,
      path: "/",
      transports: ["polling"],
      auth: { sn: csRoom, version: "1.0.0" },
      label: `${cellId}:cs-polling`,
    });
    nodeWs = await connectSocket({
      url: peer.baseUrl,
      path: "/socket.io/",
      transports: ["websocket"],
      auth: { sn: nodeRoom, rooms: [sharedRoom], version: "1.0.0" },
      label: `${cellId}:node-ws`,
    });
    nodePoll = await connectSocket({
      url: peer.baseUrl,
      path: "/socket.io/",
      transports: ["polling"],
      auth: { sn: nodeRoom, rooms: [sharedRoom], version: "1.0.0" },
      label: `${cellId}:node-polling`,
    });
    await joinRoom(csWs, sharedRoom);
    await joinRoom(csPoll, sharedRoom);

    const clientSpecs = [
      { socket: csWs, tracker: createTracker(csWs, `${cellId}:cs-ws`), side: "cs" },
      { socket: csPoll, tracker: createTracker(csPoll, `${cellId}:cs-polling`), side: "cs" },
      { socket: nodeWs, tracker: createTracker(nodeWs, `${cellId}:node-ws`), side: "node" },
      { socket: nodePoll, tracker: createTracker(nodePoll, `${cellId}:node-polling`), side: "node" },
    ];
    for (const spec of clientSpecs) {
      attachCommonListeners(spec.tracker);
    }
    const allIds = clientSpecs.map((spec) => spec.socket.id).sort();
    const csClients = clientSpecs.filter((spec) => spec.side === "cs");
    const nodeClients = clientSpecs.filter((spec) => spec.side === "node");

    await check("transports_and_rooms", async () => {
      const hostState = await host.waitForState((state) => {
        const rooms = state.scenarios.gatewayDevice.rooms;
        return (
          Array.isArray(rooms[csRoom]) &&
          rooms[csRoom].includes(csWs.id) &&
          rooms[csRoom].includes(csPoll.id) &&
          Array.isArray(rooms[sharedRoom]) &&
          rooms[sharedRoom].includes(csWs.id) &&
          rooms[sharedRoom].includes(csPoll.id)
        );
      });
      const devices = hostState.scenarios.gatewayDevice.devices;
      assert.equal(devices.length, 2, `expected 2 C# devices, got ${JSON.stringify(devices)}`);
      const hostTransports = devices.map((device) => device.handshake.query.transport).sort();
      assert.deepEqual(hostTransports, ["polling", "websocket"]);

      const peerState = await peer.waitForState((state) => {
        const ids = state.clients.map((client) => client.id).sort();
        return (
          ids.length === 2 &&
          ids.includes(nodeWs.id) &&
          ids.includes(nodePoll.id) &&
          Array.isArray(state.rooms[nodeRoom]) &&
          state.rooms[nodeRoom].includes(nodeWs.id) &&
          state.rooms[nodeRoom].includes(nodePoll.id) &&
          Array.isArray(state.rooms[sharedRoom]) &&
          state.rooms[sharedRoom].includes(nodeWs.id) &&
          state.rooms[sharedRoom].includes(nodePoll.id)
        );
      });
      const peerTransports = peerState.clients
        .map((client) => client.handshake.query && client.handshake.query.transport)
        .sort();
      assert.deepEqual(peerTransports, ["polling", "websocket"]);
      return {
        hostClients: devices.length,
        peerClients: peerState.clients.length,
        channels: await admin.channels(`${key}*`),
      };
    });

    await check("broadcast_node_to_csharp", async () => {
      for (const spec of clientSpecs) {
        spec.tracker.clear();
      }
      await peer.postJson("/peer/broadcast", {
        room: csRoom,
        event: "matrix-node-broadcast",
        args: ["from-node", { n: 1 }],
      });
      for (const spec of csClients) {
        const matches = await spec.tracker.waitFor("matrix-node-broadcast");
        assert.deepEqual(matches[0].args, ["from-node", { n: 1 }]);
      }
      await sleep(150);
      for (const spec of nodeClients) {
        assert.equal(spec.tracker.hasEvent("matrix-node-broadcast"), false, "unrelated Node client received targeted room event");
      }
    });

    await check("broadcast_csharp_to_node", async () => {
      for (const spec of clientSpecs) {
        spec.tracker.clear();
      }
      const result = await host.emit({
        scenario: "gatewayDevice",
        room: nodeRoom,
        event: "matrix-cs-broadcast",
        args: ["from-cs", { n: 2 }],
        ack: false,
      });
      assert.equal(result.ok, true);
      assert.equal(result.emitted, true);
      for (const spec of nodeClients) {
        const matches = await spec.tracker.waitFor("matrix-cs-broadcast");
        assert.deepEqual(matches[0].args, ["from-cs", { n: 2 }]);
      }
      await sleep(150);
      for (const spec of csClients) {
        assert.equal(spec.tracker.hasEvent("matrix-cs-broadcast"), false, "unrelated C# client received targeted room event");
      }
    });

    await check("binary_node_to_csharp", async () => {
      for (const spec of clientSpecs) {
        spec.tracker.clear();
      }
      const payload = Buffer.from([0, 1, 2, 3, 0xfe, 0xff, 0x7f, 0x80, 0x11, 0x22]);
      await peer.postJson("/peer/broadcast", {
        room: csRoom,
        event: "matrix-bin-node",
        args: [{ __base64__: payload.toString("base64") }, "tail-node"],
      });
      for (const spec of csClients) {
        const matches = await spec.tracker.waitFor("matrix-bin-node");
        assert.deepEqual(toBuffer(matches[0].args[0]), payload);
        assert.equal(matches[0].args[1], "tail-node");
      }
    });

    await check("binary_csharp_to_node", async () => {
      for (const spec of clientSpecs) {
        spec.tracker.clear();
      }
      const payload = Buffer.from([9, 8, 7, 6, 0, 255, 128, 64, 32, 16]);
      const ack = await emitAck(
        csWs,
        "broadcast",
        [
          {
            room: nodeRoom,
            event: "matrix-bin-cs",
            args: [payload, "tail-cs"],
            timeoutMs: 2500,
          },
        ],
        3500,
      );
      assert.equal(ack.timedOut, false, `broadcast ack failed: ${ack.error}`);
      assert.equal(ack.value?.ok, true, `broadcast handler failed: ${JSON.stringify(ack.value)}`);
      assert.equal(ack.value?.success, true, `broadcast with ack failed: ${JSON.stringify(ack.value)}`);
      assert.equal(ack.value?.timedOut, false);
      assert.equal(ack.value?.responses?.length, 2, `expected 2 responses: ${JSON.stringify(ack.value)}`);
      const responseValues = flattenAckValues(ack.value.responses).sort();
      assert.deepEqual(
        responseValues,
        [`bin-ack:${nodeWs.id}`, `bin-ack:${nodePoll.id}`].sort(),
      );
      for (const spec of nodeClients) {
        const matches = await spec.tracker.waitFor("matrix-bin-cs");
        assert.deepEqual(toBuffer(matches[0].args[0]), payload);
        assert.equal(matches[0].args[1], "tail-cs");
      }
    });

    await check("server_side_emit_both_directions", async () => {
      const fromCs = await host.postJson("/control/server-side-emit", {
        scenario: "gatewayDevice",
        event: "echo",
        args: ["cs->node"],
        ack: true,
        timeoutMs: 2500,
      });
      assert.equal(fromCs.ok, true, `C# serverSideEmit failed: ${JSON.stringify(fromCs)}`);
      assert.deepEqual(fromCs.responses, ["cs->node"]);
      const peerState = await peer.waitForState((state) =>
        state.serverSideEvents.some(
          (entry) => entry.event === "echo" && entry.args[0] === "cs->node" && entry.hasAck === true,
        ),
      );
      assert.ok(peerState.serverSideEvents.length >= 1);

      const fromNode = await peer.postJson("/peer/server-side-emit", {
        event: "echo",
        args: ["node->cs"],
        ack: true,
        timeoutMs: 2500,
      });
      assert.equal(fromNode.ok, true, `Node serverSideEmit failed: ${JSON.stringify(fromNode)}`);
      assert.deepEqual(fromNode.responses, ["node->cs"]);
      const hostState = await host.waitForState((state) =>
        state.scenarios.gatewayDevice.serverSideEvents.some(
          (entry) => entry.event === "echo" && Array.isArray(entry.args) && entry.args[0] === "node->cs",
        ),
      );
      assert.ok(hostState.scenarios.gatewayDevice.serverSideEvents.length >= 1);

      const roomCountFromNode = await peer.postJson("/peer/server-side-emit", {
        event: "device-online-count",
        args: [csRoom],
        ack: true,
        timeoutMs: 2500,
      });
      assert.equal(roomCountFromNode.ok, true, JSON.stringify(roomCountFromNode));
      assert.deepEqual(roomCountFromNode.responses, [2]);

      const roomCountFromCs = await host.postJson("/control/server-side-emit", {
        scenario: "gatewayDevice",
        event: "device-online-count",
        args: [nodeRoom],
        ack: true,
        timeoutMs: 2500,
      });
      assert.equal(roomCountFromCs.ok, true, JSON.stringify(roomCountFromCs));
      assert.deepEqual(roomCountFromCs.responses, [2]);

      const noAckFromCs = await host.postJson("/control/server-side-emit", {
        scenario: "gatewayDevice",
        event: "echo",
        args: ["cs-no-ack"],
        ack: false,
      });
      assert.equal(noAckFromCs.ok, true);
      await peer.waitForState((state) =>
        state.serverSideEvents.some(
          (entry) => entry.event === "echo" && entry.args[0] === "cs-no-ack" && entry.hasAck === false,
        ),
      );

      const noAckFromNode = await peer.postJson("/peer/server-side-emit", {
        event: "server.ping",
        args: ["node-no-ack"],
        ack: false,
      });
      assert.equal(noAckFromNode.ok, true);
      await host.waitForState((state) =>
        state.scenarios.gatewayDevice.serverSideEvents.some(
          (entry) => entry.event === "server.ping" && entry.args?.[0] === "node-no-ack",
        ),
      );
    });

    await check("fetch_sockets_handshake_data_rooms", async () => {
      const fromCs = await host.postJson("/control/fetch", {
        scenario: "gatewayDevice",
        room: nodeRoom,
        timeoutMs: 3000,
      });
      assert.equal(fromCs.ok, true, `C# fetchSockets failed: ${JSON.stringify(fromCs)}`);
      assert.equal(fromCs.sockets.length, 2);
      assert.deepEqual(clientIds(fromCs.sockets), [nodeWs.id, nodePoll.id].sort());
      for (const socket of fromCs.sockets) {
        assert.equal(socket.isLocal, false);
        assert.ok(socket.rooms.includes(nodeRoom));
        assert.ok(socket.rooms.includes(sharedRoom));
        assert.equal(socket.data.serialNumber, nodeRoom);
        assert.equal(socket.data.role, "node-peer");
        assert.equal(socket.handshake.auth.sn, nodeRoom);
        assert.ok(socket.handshake.address);
        assert.ok(socket.handshake.url);
        assert.ok(socket.handshake.headers && typeof socket.handshake.headers === "object");
        assert.ok(socket.handshake.query && typeof socket.handshake.query === "object");
        assert.equal("sessionStore" in socket.handshake, false);
      }
      const remoteTransports = fromCs.sockets
        .map((socket) => socket.handshake.query.transport)
        .sort();
      assert.deepEqual(remoteTransports, ["polling", "websocket"]);

      const fromNode = await peer.postJson("/peer/fetch-sockets", { room: csRoom });
      assert.equal(fromNode.ok, true, `Node fetchSockets failed: ${JSON.stringify(fromNode)}`);
      assert.equal(fromNode.sockets.length, 2);
      assert.deepEqual(clientIds(fromNode.sockets), [csWs.id, csPoll.id].sort());
      for (const socket of fromNode.sockets) {
        assert.ok(socket.rooms.includes(csRoom));
        assert.ok(socket.rooms.includes(sharedRoom));
        assert.equal(socket.data.serialNumber, csRoom);
        assert.equal(socket.data.sn, csRoom);
        assert.equal(socket.data.version, "1.0.0");
        assert.equal(socket.handshake.auth.sn, csRoom);
        assert.ok(socket.handshake.address);
        assert.ok(socket.handshake.url);
        assert.ok(socket.handshake.query.transport === "websocket" || socket.handshake.query.transport === "polling");
        assert.equal(socket.hasSessionStore, false);
        assert.ok(socket.handshakeKeys.includes("auth"));
        assert.ok(socket.handshakeKeys.includes("query"));
        assert.ok(socket.handshakeKeys.includes("headers"));
      }
      const localTransports = fromNode.sockets
        .map((socket) => socket.handshake.query.transport)
        .sort();
      assert.deepEqual(localTransports, ["polling", "websocket"]);

      const allFromCs = await host.postJson("/control/fetch", {
        scenario: "gatewayDevice",
        timeoutMs: 3000,
      });
      assert.equal(allFromCs.ok, true, JSON.stringify(allFromCs));
      const { localIds, remoteIds } = findClientsByRole(allFromCs.sockets);
      assert.deepEqual(localIds.sort(), [csWs.id, csPoll.id].sort());
      assert.deepEqual(remoteIds.sort(), [nodeWs.id, nodePoll.id].sort());
      for (const socket of allFromCs.sockets.filter((entry) => !entry.isLocal)) {
        assert.equal("sessionStore" in socket.handshake, false);
      }
    });

    await check("sockets_join_leave_remote", async () => {
      await peer.postJson("/peer/sockets-join", { room: csRoom, rooms: [remoteJoinRoom] });
      await host.waitForState((state) => {
        const members = state.scenarios.gatewayDevice.rooms[remoteJoinRoom];
        return Array.isArray(members) && members.includes(csWs.id) && members.includes(csPoll.id);
      });
      await peer.postJson("/peer/sockets-leave", { room: csRoom, rooms: [remoteJoinRoom] });
      await host.waitForState((state) => {
        const members = state.scenarios.gatewayDevice.rooms[remoteJoinRoom];
        return !Array.isArray(members) || (!members.includes(csWs.id) && !members.includes(csPoll.id));
      });
    });

    await check("broadcast_with_ack_both_directions_and_timeout", async () => {
      const expectedAckValues = allIds.map((id) => `ack:${id}`).sort();

      const fromCs = await host.emit({
        scenario: "gatewayDevice",
        room: sharedRoom,
        event: "matrix-ack-event",
        args: ["from-cs"],
        timeoutMs: 3000,
        ack: true,
      });
      assert.equal(fromCs.ok, true, JSON.stringify(fromCs));
      assert.equal(fromCs.success, true, JSON.stringify(fromCs));
      assert.equal(fromCs.timedOut, false);
      assert.equal(fromCs.responses.length, 4, JSON.stringify(fromCs));
      assert.deepEqual(flattenAckValues(fromCs.responses).sort(), expectedAckValues);

      for (const spec of clientSpecs) {
        spec.tracker.clear();
      }
      const fromNode = await peer.postJson("/peer/broadcast", {
        room: sharedRoom,
        event: "matrix-ack-event",
        args: ["from-node"],
        ack: true,
        timeoutMs: 3000,
      });
      assert.equal(fromNode.ok, true, JSON.stringify(fromNode));
      assert.equal(fromNode.error, null);
      assert.equal(fromNode.responses.length, 4, JSON.stringify(fromNode));
      assert.deepEqual(
        flattenAckValues(fromNode.responses).sort(),
        expectedAckValues,
      );
      for (const spec of clientSpecs) {
        const matches = await spec.tracker.waitFor("matrix-ack-event");
        assert.deepEqual(matches[0].args, ["from-node"]);
      }

      const csTimeoutStarted = Date.now();
      const csTimeout = await host.emit({
        scenario: "gatewayDevice",
        room: sharedRoom,
        event: "matrix-timeout-event",
        args: [],
        timeoutMs: 300,
        ack: true,
      });
      const csTimeoutElapsed = Date.now() - csTimeoutStarted;
      assert.equal(csTimeout.ok, true, JSON.stringify(csTimeout));
      assert.equal(csTimeout.success, false, JSON.stringify(csTimeout));
      assert.equal(csTimeout.timedOut, true, JSON.stringify(csTimeout));
      assert.match(csTimeout.error || "", /timed out/i);
      assert.ok(csTimeoutElapsed < 2500, `C# timeout took too long: ${csTimeoutElapsed}ms`);

      const nodeTimeoutStarted = Date.now();
      const nodeTimeout = await peer.postJson("/peer/broadcast", {
        room: sharedRoom,
        event: "matrix-timeout-event",
        args: [],
        ack: true,
        timeoutMs: 300,
      });
      const nodeTimeoutElapsed = Date.now() - nodeTimeoutStarted;
      assert.equal(nodeTimeout.ok, false, JSON.stringify(nodeTimeout));
      assert.match(nodeTimeout.error || "", /timed out/i);
      assert.ok(nodeTimeoutElapsed < 2500, `Node timeout took too long: ${nodeTimeoutElapsed}ms`);

      const csAfterTimeout = await host.emit({
        scenario: "gatewayDevice",
        room: sharedRoom,
        event: "matrix-ack-event",
        args: ["after-timeout-cs"],
        timeoutMs: 3000,
        ack: true,
      });
      assert.equal(csAfterTimeout.success, true, JSON.stringify(csAfterTimeout));
      assert.equal(csAfterTimeout.responses.length, 4);

      const nodeAfterTimeout = await peer.postJson("/peer/broadcast", {
        room: sharedRoom,
        event: "matrix-ack-event",
        args: ["after-timeout-node"],
        ack: true,
        timeoutMs: 3000,
      });
      assert.equal(nodeAfterTimeout.ok, true, JSON.stringify(nodeAfterTimeout));
      assert.equal(nodeAfterTimeout.responses.length, 4);
    });

    if (fault === "peer-stop-responding") {
      peer.freeze();
      await check("peer_stop_responding_timeout", async () => {
        const started = Date.now();
        const result = await host.postJson("/control/fetch", {
          scenario: "gatewayDevice",
          room: nodeRoom,
          timeoutMs: requestsTimeout + 2000,
        });
        const elapsed = Date.now() - started;
        assert.equal(result.ok, false, `expected timeout, got ${JSON.stringify(result)}`);
        assert.match(result.error || "", /timeout|timed out/i);
        throw new Error(
          `Injected fault peer-stop-responding: C# fetchSockets failed clearly after ${elapsed}ms: ${result.error}`,
        );
      });
    }

    await check("remote_disconnect_from_node", async () => {
      const kick = await connectSocket({
        url: host.baseUrl,
        path: "/",
        transports: ["websocket"],
        auth: { sn: kickRoom, version: "1.0.0" },
        label: `${cellId}:kick`,
      });
      extraSockets.push(kick);
      await host.waitForState((state) => {
        const members = state.scenarios.gatewayDevice.rooms[kickRoom];
        return Array.isArray(members) && members.includes(kick.id);
      });
      const disconnectPromise = waitForDisconnect(kick, { timeoutMs: 5000 });
      await peer.postJson("/peer/disconnect-sockets", { room: kickRoom, close: false });
      const disconnected = await disconnectPromise;
      assert.ok(
        disconnected.reason === "io server disconnect" || disconnected.reason === "transport close",
        `unexpected disconnect reason: ${JSON.stringify(disconnected)}`,
      );
      await host.waitForState((state) => {
        const members = state.scenarios.gatewayDevice.rooms[kickRoom];
        return !Array.isArray(members) || !members.includes(kick.id);
      });
      await closeSocket(kick);

      const kickClose = await connectSocket({
        url: host.baseUrl,
        path: "/",
        transports: ["websocket"],
        auth: { sn: kickCloseRoom, version: "1.0.0" },
        label: `${cellId}:kick-close`,
      });
      extraSockets.push(kickClose);
      await host.waitForState((state) => {
        const members = state.scenarios.gatewayDevice.rooms[kickCloseRoom];
        return Array.isArray(members) && members.includes(kickClose.id);
      });
      const closeDisconnectPromise = waitForDisconnect(kickClose, { timeoutMs: 5000 });
      await peer.postJson("/peer/disconnect-sockets", { room: kickCloseRoom, close: true });
      const closedDisconnect = await closeDisconnectPromise;
      assert.ok(
        closedDisconnect.reason === "io server disconnect" || closedDisconnect.reason === "transport close",
        `unexpected close disconnect reason: ${JSON.stringify(closedDisconnect)}`,
      );
      await host.waitForState((state) => {
        const members = state.scenarios.gatewayDevice.rooms[kickCloseRoom];
        return !Array.isArray(members) || !members.includes(kickClose.id);
      });
      await closeSocket(kickClose);
    });

    await check("server_count_and_channel_subscriptions", async () => {
      const peerState = await peer.state();
      assert.equal(peerState.serverCount, 2, JSON.stringify(peerState));
      assert.equal(await admin.numSub(requestChannel), 2);
      assert.equal(await admin.numSub(responseChannel), 2);
      const channels = await admin.channels(`${key}*`);
      assert.ok(channels.includes(requestChannel), JSON.stringify(channels));
      assert.ok(channels.includes(responseChannel), JSON.stringify(channels));
      assert.ok(channels.includes(`${responseChannel}${peerUid}#`), JSON.stringify(channels));
      // PUBSUB NUMPAT counts unique subscribed patterns, so both peers sharing the same
      // broadcast pattern report 1 while both are subscribed.
      assert.ok((await admin.numPat()) >= 1, `expected >=1 pattern, got ${await admin.numPat()}`);
    });

    await check("stop_peer_cleanup", async () => {
      await peer.stop({ graceMs: 2000 });
      assert.equal(peer.proc.exited, true, "Node peer process did not exit");
      await waitFor(async () => (await admin.numSub(requestChannel)) === 1, {
        timeoutMs: 5000,
        label: "Redis NUMSUB drop after peer close",
      });
      const channels = await admin.channels(`${key}*`);
      assert.equal(channels.includes(`${responseChannel}${peerUid}#`), false, JSON.stringify(channels));
      for (const spec of clientSpecs) {
        spec.tracker.clear();
      }
      const localEmit = await host.emit({
        scenario: "gatewayDevice",
        room: csRoom,
        event: "matrix-cs-broadcast",
        args: ["after-peer-close"],
        ack: false,
      });
      assert.equal(localEmit.ok, true);
      for (const spec of csClients) {
        const matches = await spec.tracker.waitFor("matrix-cs-broadcast");
        assert.deepEqual(matches[0].args, ["after-peer-close"]);
      }
    });

    await check("stop_host_and_close_cleanup", async () => {
      await closeSockets([csWs, csPoll, nodeWs, nodePoll]);
      const stopped = await host.stop({ graceMs: 3000 });
      assert.equal(stopped.exited, true, "TestHost did not exit");
      await waitFor(async () => (await admin.numSub(requestChannel)) === 0, {
        timeoutMs: 5000,
        label: "Redis NUMSUB drop after TestHost close",
      });
      await waitFor(async () => (await admin.numPat()) === 0, {
        timeoutMs: 5000,
        label: "Redis NUMPAT drop after all peers close",
      });
      const channels = await admin.channels(`${key}*`);
      assert.deepEqual(channels, [], `unexpected leftover Redis channels: ${JSON.stringify(channels)}`);
    });

    cell.ok = true;
  } finally {
    await closeSockets(extraSockets.splice(0));
    await closeSockets([csWs, csPoll, nodeWs, nodePoll]);
    if (peer && !peer.proc.exited) {
      await stopProcess(peer.proc, { graceMs: 1500 });
    }
    if (host && !host.proc.exited) {
      await stopProcess(host.proc, { graceMs: 2000 });
    }
  }
  return cell;
}

export async function runMatrix({ redis, tmpDir, fault = null, requestsTimeout = 3000, ctx }) {
  const admin = await new RedisAdmin(redis).connect();
  const combos = [];
  for (const socketIoPeer of SOCKET_IO_PEERS) {
    for (const adapterPeer of ADAPTER_PEERS) {
      for (const mode of RESPONSE_MODES) {
        combos.push({ socketIoPeer, adapterPeer, mode });
      }
    }
  }
  const limit = Number(process.env.SOCKETIO_REDIS_CLUSTER_MATRIX_LIMIT || 0);
  const selected = limit > 0 ? combos.slice(0, limit) : combos;
  try {
    for (const combo of selected) {
      await runCell({
        redis,
        admin,
        socketIoPeer: combo.socketIoPeer,
        adapterPeer: combo.adapterPeer,
        mode: combo.mode,
        ctx,
        tmpDir,
        requestsTimeout,
        fault,
      });
    }
  } finally {
    await admin.close();
    const attempted = ctx.extra.cells || cells;
    const totalCells = SOCKET_IO_PEERS.length * ADAPTER_PEERS.length * RESPONSE_MODES.length;
    ctx.setExtra("cells", attempted);
    ctx.setExtra("matrix", {
      socketIoVersions: SOCKET_IO_PEERS.map((peer) => peer.version),
      adapterVersions: ADAPTER_PEERS.map((peer) => peer.version),
      responseModes: RESPONSE_MODES.map((mode) => mode.label),
      totalCells,
      cellsAttempted: attempted.length,
      cellsPassed: attempted.filter((cell) => cell.ok).length,
      cellsFailed: attempted.filter((cell) => !cell.ok).length,
      cellsNotRun: Math.max(0, totalCells - attempted.length),
      aborted: attempted.length < totalCells,
    });
  }
  return ctx;
}

export async function runScenario({ redis, tmpDir, fault, requestsTimeout }) {
  const ctx = new ScenarioContext("matrix");
  try {
    await runMatrix({ redis, tmpDir, fault, requestsTimeout, ctx });
    return ctx.result();
  } catch (error) {
    return ctx.result(error);
  }
}
