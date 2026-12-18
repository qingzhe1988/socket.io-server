import assert from "node:assert/strict";
import { DEFAULT_KEY, RedisAdmin, ScenarioContext, waitFor } from "./runtime.mjs";
import { startTestHost, stopProcess } from "./process.mjs";
import {
  closeSocket,
  closeSockets,
  connectSocket,
  emitAck,
  installEventListener,
  joinRoom,
  toBuffer,
  waitForDisconnect,
  waitForEvent,
} from "./clients.mjs";
import { RawRedisPeer, encodeNotepack } from "./raw-peer.mjs";

const KEY = DEFAULT_KEY;
const NSP = "/";

function flattenAckValues(responses) {
  return responses.map((item) => (Array.isArray(item) ? item[0] : item));
}

function roomMembers(state, room) {
  return state.scenarios.gatewayDevice.rooms[room] || [];
}

async function waitRoom(host, room, predicate, label) {
  return host.waitForState((state) => predicate(roomMembers(state, room)), {
    label: label || `room '${room}'`,
  });
}

async function waitForServerSideEvent(host, eventName, arg, { timeoutMs = 4000 } = {}) {
  return host.waitForState(
    (state) =>
      state.scenarios.gatewayDevice.serverSideEvents.some(
        (entry) => entry.event === eventName && Array.isArray(entry.args) && entry.args[0] === arg,
      ),
    { label: `C# serverSideEvent ${eventName}(${JSON.stringify(arg)})`, timeoutMs },
  );
}

async function runMode({ redis, admin, tmpDir, csSpecific, ctx }) {
  const mode = csSpecific ? "specific" : "shared";
  const prefix = `raw-wire:${mode}`;
  const hostChecks = ctx;
  const check = (name, fn) => hostChecks.check(`${prefix}:${name}`, fn);
  const key = KEY;
  const responseChannel = `${key}-response#${NSP}#`;
  const requestChannel = `${key}-request#${NSP}#`;
  const broadcastChannel = `${key}#${NSP}#`;
  const rawUid = ("RAW" + Math.random().toString(36).slice(2, 5)).toUpperCase();
  const expectedResponseChannel = csSpecific ? `${responseChannel}${rawUid}#` : responseChannel;
  const rawAckReceived = [];
  let host = null;
  let rawPeer = null;
  let cs1 = null;
  let cs2 = null;
  const extraSockets = [];

  try {
    host = await startTestHost({
      mode: "gateway-device",
      redis,
      key,
      specific: csSpecific,
      requestsTimeout: 2500,
      tmpDir,
    });
    rawPeer = new RawRedisPeer({
      host: redis.host,
      port: redis.port,
      key,
      nsp: NSP,
      subscribeRequest: true,
      subscribeResponse: true,
      subscribeBroadcast: true,
    });
    await rawPeer.connect();
    await waitFor(async () => (await admin.numSub(requestChannel)) === 2, {
      timeoutMs: 4000,
      label: "raw peer request-channel subscription",
    });

    cs1 = await connectSocket({
      url: host.baseUrl,
      path: "/",
      transports: ["websocket"],
      auth: { sn: "wire-room-1", version: "1.0.0" },
      label: `raw-wire:${mode}:cs1`,
    });
    cs2 = await connectSocket({
      url: host.baseUrl,
      path: "/",
      transports: ["polling"],
      auth: { sn: "wire-room-1", version: "1.0.0" },
      label: `raw-wire:${mode}:cs2`,
    });
    await joinRoom(cs2, "wire-room-2");
    await waitRoom(
      host,
      "wire-room-1",
      (members) => members.includes(cs1.id) && members.includes(cs2.id),
    );
    await waitRoom(host, "wire-room-2", (members) => members.includes(cs2.id));

    const attachRawAck = (socket) => {
      installEventListener(socket, "raw-ack-event", (payload, ack) => {
        rawAckReceived.push({ id: socket.id, args: payload });
        if (ack) {
          ack(`raw-ack:${socket.id}`);
        }
      });
    };
    attachRawAck(cs1);
    attachRawAck(cs2);

    const waitResponse = (requestId, { from = 0, timeoutMs = 4000, channel = null } = {}) =>
      rawPeer.waitForMessage(
        (message) =>
          message.channel.startsWith(responseChannel) &&
          message.value &&
          message.value.requestId === requestId &&
          (!channel || message.channel === channel),
        { from, timeoutMs, label: `response ${requestId}` },
      );

    await check("setup_channels", async () => {
      const hostState = await host.state();
      assert.equal(hostState.redis.enabled, true);
      assert.equal(hostState.redis.key, key);
      assert.equal(hostState.redis.publishOnSpecificResponseChannel, csSpecific);
      const channels = await admin.channels(`${key}*`);
      assert.ok(channels.includes(requestChannel), JSON.stringify(channels));
      assert.ok(channels.includes(responseChannel), JSON.stringify(channels));
      assert.equal(await admin.numSub(requestChannel), 2);
      // Only the C# host holds a direct response-channel subscription here; the raw peer
      // watches responses through PSUBSCRIBE, which PUBSUB NUMSUB does not count.
      assert.equal(await admin.numSub(responseChannel), 1);
      assert.ok((await admin.numPat()) >= 1);
      return { channels };
    });

    await check("request_type_0_sockets", async () => {
      const from = rawPeer.mark();
      await rawPeer.publishJson(requestChannel, {
        uid: rawUid,
        requestId: "WREQ0",
        type: 0,
        rooms: ["wire-room-1"],
      });
      const response = await waitResponse("WREQ0", { from, channel: expectedResponseChannel });
      assert.equal(response.raw[0], 0x7b, "type0 response should be JSON");
      assert.deepEqual([...response.value.sockets].sort(), [cs1.id, cs2.id].sort());
      assert.equal(response.value.requestId, "WREQ0");

      const emptyFrom = rawPeer.mark();
      await rawPeer.publishJson(requestChannel, {
        uid: rawUid,
        requestId: "WREQ0B",
        type: 0,
        rooms: ["wire-empty-room"],
      });
      const emptyResponse = await waitResponse("WREQ0B", {
        from: emptyFrom,
        channel: expectedResponseChannel,
      });
      assert.deepEqual(emptyResponse.value.sockets, []);
    });

    await check("request_type_1_all_rooms", async () => {
      const from = rawPeer.mark();
      await rawPeer.publishJson(requestChannel, { uid: rawUid, requestId: "WREQ1", type: 1 });
      const response = await waitResponse("WREQ1", { from, channel: expectedResponseChannel });
      assert.equal(response.raw[0], 0x7b);
      assert.ok(response.value.rooms.includes("wire-room-1"));
      assert.ok(response.value.rooms.includes("wire-room-2"));
      assert.ok(response.value.rooms.includes(cs1.id));
      assert.ok(response.value.rooms.includes(cs2.id));
    });

    await check("request_type_2_remote_join_legacy_modern", async () => {
      const from = rawPeer.mark();
      await rawPeer.publishJson(requestChannel, {
        uid: rawUid,
        requestId: "WREQ2L",
        type: 2,
        sid: cs1.id,
        room: "wire-legacy-room",
      });
      const response = await waitResponse("WREQ2L", { from, channel: expectedResponseChannel });
      assert.equal(response.value.requestId, "WREQ2L");
      await waitRoom(host, "wire-legacy-room", (members) => members.includes(cs1.id));

      await rawPeer.publishJson(requestChannel, {
        uid: rawUid,
        type: 2,
        opts: { rooms: ["wire-room-2"], except: [] },
        rooms: ["wire-modern-room"],
      });
      await waitRoom(host, "wire-modern-room", (members) => members.includes(cs2.id) && !members.includes(cs1.id));
    });

    await check("request_type_3_remote_leave_legacy_modern", async () => {
      const from = rawPeer.mark();
      await rawPeer.publishJson(requestChannel, {
        uid: rawUid,
        requestId: "WREQ3L",
        type: 3,
        sid: cs1.id,
        room: "wire-legacy-room",
      });
      const response = await waitResponse("WREQ3L", { from, channel: expectedResponseChannel });
      assert.equal(response.value.requestId, "WREQ3L");
      await waitRoom(host, "wire-legacy-room", (members) => !members.includes(cs1.id));

      await rawPeer.publishJson(requestChannel, {
        uid: rawUid,
        type: 3,
        opts: { rooms: ["wire-room-2"], except: [] },
        rooms: ["wire-modern-room"],
      });
      await waitRoom(host, "wire-modern-room", (members) => !members.includes(cs2.id));
    });

    await check("request_type_4_remote_disconnect_legacy_modern", async () => {
      const kick = await connectSocket({
        url: host.baseUrl,
        path: "/",
        transports: ["websocket"],
        auth: { sn: "wire-kick-legacy", version: "1.0.0" },
        label: `raw-wire:${mode}:legacy-kick`,
      });
      extraSockets.push(kick);
      await waitRoom(host, "wire-kick-legacy", (members) => members.includes(kick.id));
      const legacyDisconnect = waitForDisconnect(kick, { timeoutMs: 5000 });
      const from = rawPeer.mark();
      await rawPeer.publishJson(requestChannel, {
        uid: rawUid,
        requestId: "WREQ4L",
        type: 4,
        sid: kick.id,
        close: false,
      });
      const response = await waitResponse("WREQ4L", { from, channel: expectedResponseChannel });
      assert.equal(response.value.requestId, "WREQ4L");
      await legacyDisconnect;
      await waitRoom(host, "wire-kick-legacy", (members) => !members.includes(kick.id));
      await closeSocket(kick);

      const kick2 = await connectSocket({
        url: host.baseUrl,
        path: "/",
        transports: ["websocket"],
        auth: { sn: "wire-kick-modern", version: "1.0.0" },
        label: `raw-wire:${mode}:modern-kick`,
      });
      extraSockets.push(kick2);
      await waitRoom(host, "wire-kick-modern", (members) => members.includes(kick2.id));
      const modernDisconnect = waitForDisconnect(kick2, { timeoutMs: 5000 });
      await rawPeer.publishJson(requestChannel, {
        uid: rawUid,
        type: 4,
        opts: { rooms: ["wire-kick-modern"], except: [] },
        close: true,
      });
      await modernDisconnect;
      await waitRoom(host, "wire-kick-modern", (members) => !members.includes(kick2.id));
      await closeSocket(kick2);
    });

    await check("request_type_5_remote_fetch", async () => {
      const from = rawPeer.mark();
      await rawPeer.publishJson(requestChannel, {
        uid: rawUid,
        requestId: "WREQ5",
        type: 5,
        opts: { rooms: ["wire-room-1"], except: [] },
      });
      const response = await waitResponse("WREQ5", { from, channel: expectedResponseChannel });
      assert.equal(response.raw[0], 0x7b);
      assert.deepEqual(response.value.sockets.map((socket) => socket.id).sort(), [cs1.id, cs2.id].sort());
      for (const socket of response.value.sockets) {
        assert.ok(socket.rooms.includes("wire-room-1"));
        assert.equal(socket.data.serialNumber, "wire-room-1");
        assert.equal(socket.handshake.auth.sn, "wire-room-1");
        assert.ok(socket.handshake.address);
        assert.ok(socket.handshake.url);
        assert.ok(socket.handshake.headers);
        assert.ok(socket.handshake.query);
        assert.equal("sessionStore" in socket.handshake, false);
      }
      const transports = response.value.sockets
        .map((socket) => socket.handshake.query.transport)
        .sort();
      assert.deepEqual(transports, ["polling", "websocket"]);
    });

    await check("request_type_6_server_side_emit", async () => {
      await rawPeer.publishJson(requestChannel, {
        uid: rawUid,
        type: 6,
        data: ["echo", "raw-no-ack"],
      });
      await waitForServerSideEvent(host, "echo", "raw-no-ack");

      const from = rawPeer.mark();
      await rawPeer.publishJson(requestChannel, {
        uid: rawUid,
        requestId: "WREQ6A",
        type: 6,
        data: ["echo", "raw-ping"],
      });
      const response = await waitResponse("WREQ6A", { from });
      assert.equal(response.channel, responseChannel, "type6 ack must use the shared response channel");
      assert.notEqual(response.channel, `${responseChannel}${rawUid}#`);
      assert.equal(response.value.type, 6);
      assert.equal(response.value.requestId, "WREQ6A");
      assert.equal(response.value.data, "raw-ping");

      const roomCountFrom = rawPeer.mark();
      await rawPeer.publishJson(requestChannel, {
        uid: rawUid,
        requestId: "WREQ6B",
        type: 6,
        data: ["device-online-count", "wire-room-1"],
      });
      const roomCountResponse = await waitResponse("WREQ6B", { from: roomCountFrom });
      assert.equal(roomCountResponse.channel, responseChannel);
      assert.equal(roomCountResponse.value.type, 6);
      assert.equal(roomCountResponse.value.data, 2);
    });

    await check("request_type_7_broadcast_and_binary", async () => {
      const nodeEvent1 = waitForEvent(cs1, "raw-broadcast-event", { timeoutMs: 4000 });
      const nodeEvent2 = waitForEvent(cs2, "raw-broadcast-event", { timeoutMs: 4000 });
      const roomChannel = `${broadcastChannel}wire-room-1#`;
      await rawPeer.publishNotepack(roomChannel, [
        rawUid,
        { type: 2, data: ["raw-broadcast-event", "hello"], nsp: NSP },
        { rooms: ["wire-room-1"], except: [], flags: {} },
      ]);
      for (const eventPromise of [nodeEvent1, nodeEvent2]) {
        const event = await eventPromise;
        assert.deepEqual(event.args, ["hello"]);
      }

      const bytes = Buffer.from([1, 2, 3, 255, 0, 127]);
      const binary1 = waitForEvent(cs1, "raw-binary-event", { timeoutMs: 4000 });
      const binary2 = waitForEvent(cs2, "raw-binary-event", { timeoutMs: 4000 });
      await rawPeer.publishNotepack(broadcastChannel, [
        rawUid,
        { type: 2, data: ["raw-binary-event", bytes], nsp: NSP },
        { rooms: ["wire-room-1", "wire-room-2"], except: [], flags: {} },
      ]);
      for (const eventPromise of [binary1, binary2]) {
        const event = await eventPromise;
        assert.deepEqual(toBuffer(event.args[0]), bytes);
      }
    });

    await check("request_type_7_broadcast_with_ack", async () => {
      rawAckReceived.length = 0;
      const from = rawPeer.mark();
      await rawPeer.publishNotepack(requestChannel, {
        uid: rawUid,
        requestId: "WREQ7",
        type: 7,
        packet: { type: 2, data: ["raw-ack-event", "raw-q"], nsp: NSP },
        opts: { rooms: ["wire-room-1"], except: [], flags: { timeout: 1500 } },
      });
      const type8 = await rawPeer.waitForMessage(
        (message) =>
          message.channel.startsWith(responseChannel) &&
          message.value?.type === 8 &&
          message.value?.requestId === "WREQ7",
        { from, timeoutMs: 4000, label: "type8 broadcast client count" },
      );
      await waitFor(
        () =>
          rawPeer.messages
            .slice(from)
            .filter(
              (message) =>
                message.channel.startsWith(responseChannel) &&
                message.value?.type === 9 &&
                message.value?.requestId === "WREQ7",
            ).length >= 2,
        { timeoutMs: 4000, label: "two type9 broadcast ack responses" },
      );
      const type9Messages = rawPeer.messages
        .slice(from)
        .filter(
          (message) =>
            message.channel.startsWith(responseChannel) &&
            message.value?.type === 9 &&
            message.value?.requestId === "WREQ7",
        );
      assert.equal(type8.channel, expectedResponseChannel);
      assert.equal(type8.raw[0], 0x7b, "type8 response should be JSON");
      assert.equal(type8.value.clientCount, 2);
      for (const message of type9Messages) {
        assert.equal(message.channel, expectedResponseChannel);
        assert.notEqual(message.raw[0], 0x7b, "type9 response should be msgpack");
      }
      assert.deepEqual(
        type9Messages.map((message) => message.value.packet).sort(),
        [`raw-ack:${cs1.id}`, `raw-ack:${cs2.id}`].sort(),
      );
      assert.equal(rawAckReceived.length, 2);
    });

    await check("outbound_fetch_sockets_accepts_shared_response", async () => {
      const from = rawPeer.mark();
      const fetchPromise = host.postJson("/control/fetch", {
        scenario: "gatewayDevice",
        room: "wire-raw-room",
        timeoutMs: 3000,
      });
      const requestMessage = await rawPeer.waitForMessage(
        (message) =>
          message.channel === requestChannel &&
          message.value?.type === 5 &&
          message.value?.uid !== rawUid &&
          typeof message.value?.requestId === "string",
        { from, timeoutMs: 4000, label: "C# REMOTE_FETCH request" },
      );
      const request = requestMessage.value;
      assert.equal(requestMessage.raw[0], 0x7b, "C# fetch request should be JSON");
      assert.deepEqual(request.opts.rooms, ["wire-raw-room"]);
      await rawPeer.publishJson(responseChannel, {
        requestId: request.requestId,
        sockets: [
          {
            id: "raw-remote-sid",
            handshake: {
              headers: { host: "raw.example" },
              time: "Thu Dec 18 2026 00:00:00 GMT+0000 (Coordinated Universal Time)",
              address: "127.0.0.1",
              xdomain: false,
              secure: false,
              issued: 1700000000000,
              url: "/socket.io/?raw=1",
              query: { raw: "1" },
              auth: { token: "raw-token" },
            },
            rooms: ["wire-raw-room", "raw-remote-sid"],
            data: { role: "raw-peer", n: 5 },
          },
        ],
      });
      const result = await fetchPromise;
      assert.equal(result.ok, true, JSON.stringify(result));
      assert.equal(result.sockets.length, 1);
      const remote = result.sockets[0];
      assert.equal(remote.id, "raw-remote-sid");
      assert.equal(remote.isLocal, false);
      assert.ok(remote.rooms.includes("wire-raw-room"));
      assert.equal(remote.data.role, "raw-peer");
      assert.equal(remote.data.n, 5);
      assert.equal(remote.handshake.auth.token, "raw-token");
      assert.equal(remote.handshake.url, "/socket.io/?raw=1");
      assert.equal("sessionStore" in remote.handshake, false);
    });

    await check("outbound_server_side_emit_shared_ack_channel", async () => {
      const from = rawPeer.mark();
      const emitPromise = host.postJson("/control/server-side-emit", {
        scenario: "gatewayDevice",
        event: "echo",
        args: ["cs-outbound"],
        ack: true,
        timeoutMs: 3000,
      });
      const requestMessage = await rawPeer.waitForMessage(
        (message) =>
          message.channel === requestChannel &&
          message.value?.type === 6 &&
          message.value?.data?.[0] === "echo" &&
          message.value?.data?.[1] === "cs-outbound",
        { from, timeoutMs: 4000, label: "C# SERVER_SIDE_EMIT request" },
      );
      const request = requestMessage.value;
      assert.equal(requestMessage.raw[0], 0x7b);
      assert.equal(typeof request.requestId, "string");
      await rawPeer.publishJson(responseChannel, {
        type: 6,
        requestId: request.requestId,
        data: "raw-ack:cs-outbound",
      });
      const result = await emitPromise;
      assert.equal(result.ok, true, JSON.stringify(result));
      assert.deepEqual(result.responses, ["raw-ack:cs-outbound"]);
    });

    await check("outbound_broadcast_with_ack_accepts_specific_response", async () => {
      const from = rawPeer.mark();
      const emitPromise = host.emit({
        scenario: "gatewayDevice",
        room: "wire-raw-only",
        event: "raw-outbound-ack",
        args: ["x"],
        ack: true,
        timeoutMs: 3000,
      });
      const requestMessage = await rawPeer.waitForMessage(
        (message) =>
          message.channel === requestChannel &&
          message.value?.type === 7 &&
          message.value?.packet?.data?.[0] === "raw-outbound-ack",
        { from, timeoutMs: 4000, label: "C# BROADCAST request" },
      );
      const request = requestMessage.value;
      assert.notEqual(requestMessage.raw[0], 0x7b, "C# broadcastWithAck request should be msgpack");
      assert.deepEqual(request.packet.data, ["raw-outbound-ack", "x"]);
      assert.deepEqual(request.opts.rooms, ["wire-raw-only"]);
      assert.equal(request.opts.flags.timeout, 3000);
      const requesterSpecificChannel = `${responseChannel}${request.uid}#`;
      await rawPeer.publishJson(requesterSpecificChannel, {
        type: 8,
        requestId: request.requestId,
        clientCount: 1,
      });
      await rawPeer.publishNotepack(requesterSpecificChannel, {
        type: 9,
        requestId: request.requestId,
        packet: "raw-remote-ack",
      });
      const result = await emitPromise;
      assert.equal(result.ok, true, JSON.stringify(result));
      assert.equal(result.success, true, JSON.stringify(result));
      assert.equal(result.timedOut, false);
      assert.equal(result.responses.length, 1);
      assert.deepEqual(flattenAckValues(result.responses), ["raw-remote-ack"]);
    });

    await check("outbound_broadcast_with_ack_timeout_cleanup", async () => {
      const from = rawPeer.mark();
      const started = Date.now();
      const timeoutPromise = host.emit({
        scenario: "gatewayDevice",
        room: "wire-raw-only",
        event: "raw-outbound-timeout",
        args: ["no-reply"],
        ack: true,
        timeoutMs: 300,
      });
      const requestMessage = await rawPeer.waitForMessage(
        (message) =>
          message.channel === requestChannel &&
          message.value?.type === 7 &&
          message.value?.packet?.data?.[0] === "raw-outbound-timeout",
        { from, timeoutMs: 4000, label: "C# BROADCAST timeout request" },
      );
      assert.equal(requestMessage.value.opts.flags.timeout, 300);
      const timeoutResult = await timeoutPromise;
      const elapsed = Date.now() - started;
      assert.equal(timeoutResult.ok, true, JSON.stringify(timeoutResult));
      assert.equal(timeoutResult.success, false, JSON.stringify(timeoutResult));
      assert.equal(timeoutResult.timedOut, true, JSON.stringify(timeoutResult));
      assert.match(timeoutResult.error || "", /timed out/i);
      assert.ok(elapsed < 2500, `timeout took too long: ${elapsed}ms`);

      const retryFrom = rawPeer.mark();
      const retryPromise = host.emit({
        scenario: "gatewayDevice",
        room: "wire-raw-only",
        event: "raw-outbound-ack-retry",
        args: ["after-timeout"],
        ack: true,
        timeoutMs: 3000,
      });
      const retryRequestMessage = await rawPeer.waitForMessage(
        (message) =>
          message.channel === requestChannel &&
          message.value?.type === 7 &&
          message.value?.packet?.data?.[0] === "raw-outbound-ack-retry",
        { from: retryFrom, timeoutMs: 4000, label: "C# BROADCAST retry request" },
      );
      const retryRequest = retryRequestMessage.value;
      const retrySpecificChannel = `${responseChannel}${retryRequest.uid}#`;
      await rawPeer.publishJson(retrySpecificChannel, {
        type: 8,
        requestId: retryRequest.requestId,
        clientCount: 1,
      });
      await rawPeer.publishNotepack(retrySpecificChannel, {
        type: 9,
        requestId: retryRequest.requestId,
        packet: "raw-retry-ack",
      });
      const retryResult = await retryPromise;
      assert.equal(retryResult.success, true, JSON.stringify(retryResult));
      assert.deepEqual(flattenAckValues(retryResult.responses), ["raw-retry-ack"]);
    });

    await check("cleanup", async () => {
      await closeSockets(extraSockets.splice(0));
      await closeSockets([cs1, cs2]);
      await rawPeer.close();
      await waitFor(async () => (await admin.numSub(requestChannel)) === 1, {
        timeoutMs: 4000,
        label: "raw peer unsubscribed request channel",
      });
      const stopped = await host.stop({ graceMs: 3000 });
      assert.equal(stopped.exited, true);
      await waitFor(async () => (await admin.numSub(requestChannel)) === 0, {
        timeoutMs: 4000,
        label: "TestHost unsubscribed request channel",
      });
      await waitFor(async () => (await admin.numPat()) === 0, {
        timeoutMs: 4000,
        label: "all Redis patterns removed",
      });
      const channels = await admin.channels(`${key}*`);
      assert.deepEqual(channels, [], JSON.stringify(channels));
    });
  } finally {
    await closeSockets(extraSockets.splice(0));
    await closeSockets([cs1, cs2]);
    if (rawPeer) {
      await rawPeer.close();
    }
    if (host && !host.proc.exited) {
      await stopProcess(host.proc, { graceMs: 1500 });
    }
  }
}

export async function runScenario({ redis, tmpDir, ctx = null }) {
  const scenarioCtx = ctx || new ScenarioContext("raw-wire");
  const admin = await new RedisAdmin(redis).connect();
  const modes = [];
  try {
    for (const csSpecific of [false, true]) {
      modes.push(csSpecific ? "specific" : "shared");
      await runMode({ redis, admin, tmpDir, csSpecific, ctx: scenarioCtx });
    }
  } catch (error) {
    return scenarioCtx.result(error);
  } finally {
    await admin.close();
  }
  scenarioCtx.setExtra("modes", modes);
  return scenarioCtx.result();
}
