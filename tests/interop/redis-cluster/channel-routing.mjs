import assert from "node:assert/strict";
import { RedisAdmin, ScenarioContext, waitFor } from "./runtime.mjs";
import { startNodePeer, startTestHost, stopProcess } from "./process.mjs";
import { closeSocket, connectSocket, installEventListener } from "./clients.mjs";
import { RawRedisPeer } from "./raw-peer.mjs";

const KEY = "routing";

function flattenAckValues(responses) {
  return responses.map((item) => (Array.isArray(item) ? item[0] : item));
}

async function runMode({ redis, admin, tmpDir, csSpecific, nodeSpecific, ctx }) {
  const modeLabel = `cs-${csSpecific ? "specific" : "shared"}/node-${nodeSpecific ? "specific" : "shared"}`;
  const prefix = `channel-routing:${modeLabel}`;
  const key = KEY;
  const responseChannel = `${key}-response#/#`;
  const requestChannel = `${key}-request#/#`;
  let host = null;
  let peer = null;
  let observer = null;
  let nodeClient = null;
  let hostUid = null;
  let peerUid = null;

  const check = (name, fn) => ctx.check(`${prefix}:${name}`, fn);

  try {
    host = await startTestHost({
      mode: "gateway-device",
      redis,
      key,
      specific: csSpecific,
      requestsTimeout: 2500,
      tmpDir,
    });
    peer = await startNodePeer({
      socketIoAlias: "socket.io-4-8-4",
      adapterAlias: "socket.io-redis-adapter-8-3-0",
      redis,
      key,
      specific: nodeSpecific,
      requestsTimeout: 2500,
      tmpDir,
    });
    observer = new RawRedisPeer({
      host: redis.host,
      port: redis.port,
      key,
      nsp: "/",
      subscribeRequest: false,
      subscribeResponse: true,
      subscribeBroadcast: false,
    });
    await observer.connect();

    const peerStateInitial = await peer.state();
    peerUid = peerStateInitial.channels.uid;
    const specificPrefix = `${responseChannel}`;
    hostUid = await waitFor(
      async () => {
        const channels = await admin.channels(`${key}*`);
        const uids = channels
          .filter((channel) => channel.startsWith(specificPrefix) && channel.endsWith("#"))
          .map((channel) => channel.slice(specificPrefix.length, -1))
          .filter((uid) => /^[A-Za-z0-9_-]{6}$/.test(uid) && uid !== peerUid);
        return uids.length === 1 ? uids[0] : null;
      },
      { timeoutMs: 5000, label: "C# adapter specific response channel / uid" },
    );
    const hostSpecificChannel = `${responseChannel}${hostUid}#`;
    const peerSpecificChannel = `${responseChannel}${peerUid}#`;

    nodeClient = await connectSocket({
      url: peer.baseUrl,
      path: "/socket.io/",
      transports: ["websocket"],
      auth: { sn: "routing-room", version: "1.0.0" },
      label: `${prefix}:node-client`,
    });
    installEventListener(nodeClient, "routing-ack-event", (payload, ack) => {
      if (ack) {
        ack(`routing-ack:${nodeClient.id}:${payload?.[0] ?? ""}`);
      }
    });
    await peer.waitForState((state) => {
      const members = state.rooms["routing-room"];
      return Array.isArray(members) && members.includes(nodeClient.id);
    });

    await check("setup_channels", async () => {
      const state = await peer.state();
      assert.equal(state.options.publishOnSpecificResponseChannel, nodeSpecific);
      assert.equal(state.options.key, key);
      assert.equal(state.channels.responseChannel, responseChannel);
      assert.equal(state.channels.broadcastChannel, `${key}#/#`);
      const hostState = await host.state();
      assert.equal(hostState.redis.publishOnSpecificResponseChannel, csSpecific);
      assert.equal(await admin.numSub(requestChannel), 2);
      const channels = await admin.channels(`${key}*`);
      assert.ok(channels.includes(requestChannel), JSON.stringify(channels));
      assert.ok(channels.includes(responseChannel), JSON.stringify(channels));
      assert.ok(channels.includes(hostSpecificChannel), JSON.stringify(channels));
      assert.ok(channels.includes(peerSpecificChannel), JSON.stringify(channels));
      return { hostUid, peerUid, nodeSpecific };
    });

    await check("type5_fetch_uses_option_selected_response_channel", async () => {
      const from = observer.mark();
      const fetchPromise = host.postJson("/control/fetch", {
        scenario: "gatewayDevice",
        room: "routing-room",
        timeoutMs: 3000,
      });
      const response = await observer.waitForMessage(
        (message) =>
          message.channel.startsWith(responseChannel) &&
          Array.isArray(message.value?.sockets) &&
          message.value.sockets.some((socket) => socket.id === nodeClient.id),
        { from, timeoutMs: 4000, label: "Node type5 fetch response" },
      );
      const expectedChannel = nodeSpecific ? hostSpecificChannel : responseChannel;
      assert.equal(response.channel, expectedChannel);
      if (nodeSpecific) {
        assert.notEqual(response.channel, responseChannel);
      }
      const result = await fetchPromise;
      assert.equal(result.ok, true, JSON.stringify(result));
      assert.equal(result.sockets.length, 1);
      assert.equal(result.sockets[0].id, nodeClient.id);
      assert.equal(result.sockets[0].isLocal, false);
      assert.equal(result.sockets[0].handshake.auth.sn, "routing-room");
      assert.equal("sessionStore" in result.sockets[0].handshake, false);
      return { channel: response.channel };
    });

    await check("type6_server_side_emit_ack_uses_shared_response_channel", async () => {
      const from = observer.mark();
      const emitPromise = host.postJson("/control/server-side-emit", {
        scenario: "gatewayDevice",
        event: "echo",
        args: ["routing-ping"],
        ack: true,
        timeoutMs: 3000,
      });
      const response = await observer.waitForMessage(
        (message) =>
          message.channel.startsWith(responseChannel) &&
          message.value?.type === 6 &&
          message.value?.data === "routing-ping",
        { from, timeoutMs: 4000, label: "Node type6 serverSideEmit ack" },
      );
      assert.equal(response.channel, responseChannel, "type6 ack must be published on shared response channel");
      assert.notEqual(response.channel, hostSpecificChannel);
      const result = await emitPromise;
      assert.equal(result.ok, true, JSON.stringify(result));
      assert.deepEqual(result.responses, ["routing-ping"]);
      return { channel: response.channel, nodeSpecific };
    });

    await check("type8_type9_broadcast_ack_use_option_selected_channel", async () => {
      const from = observer.mark();
      const emitPromise = host.emit({
        scenario: "gatewayDevice",
        room: "routing-room",
        event: "routing-ack-event",
        args: ["q"],
        ack: true,
        timeoutMs: 3000,
      });
      const type8 = await observer.waitForMessage(
        (message) =>
          message.channel.startsWith(responseChannel) &&
          message.value?.type === 8 &&
          message.value?.clientCount === 1,
        { from, timeoutMs: 4000, label: "Node type8 client count" },
      );
      const type9 = await observer.waitForMessage(
        (message) =>
          message.channel.startsWith(responseChannel) &&
          message.value?.type === 9 &&
          typeof message.value?.packet === "string" &&
          message.value.packet.startsWith(`routing-ack:${nodeClient.id}:`),
        { from, timeoutMs: 4000, label: "Node type9 broadcast ack" },
      );
      const expectedChannel = nodeSpecific ? hostSpecificChannel : responseChannel;
      assert.equal(type8.channel, expectedChannel);
      assert.equal(type9.channel, expectedChannel);
      if (nodeSpecific) {
        assert.notEqual(type8.channel, responseChannel);
        assert.notEqual(type9.channel, responseChannel);
      }
      const result = await emitPromise;
      assert.equal(result.ok, true, JSON.stringify(result));
      assert.equal(result.success, true, JSON.stringify(result));
      assert.equal(result.timedOut, false);
      assert.equal(result.responses.length, 1);
      assert.deepEqual(flattenAckValues(result.responses), [`routing-ack:${nodeClient.id}:q`]);
      return { channel: type8.channel };
    });

    await check("cleanup", async () => {
      await closeSocket(nodeClient);
      if (observer) {
        await observer.close();
        observer = null;
      }
      if (peer) {
        await peer.stop({ graceMs: 2000 });
      }
      if (host) {
        await host.stop({ graceMs: 3000 });
      }
      await waitFor(async () => (await admin.numSub(requestChannel)) === 0, {
        timeoutMs: 5000,
        label: "Redis channels cleared after channel-routing cleanup",
      });
      await waitFor(async () => (await admin.numPat()) === 0, {
        timeoutMs: 5000,
        label: "Redis patterns cleared after channel-routing cleanup",
      });
      const channels = await admin.channels(`${key}*`);
      assert.deepEqual(channels, [], JSON.stringify(channels));
    });
  } finally {
    await closeSocket(nodeClient);
    if (observer) {
      await observer.close();
    }
    if (peer && !peer.proc.exited) {
      await stopProcess(peer.proc, { graceMs: 1500 });
    }
    if (host && !host.proc.exited) {
      await stopProcess(host.proc, { graceMs: 2000 });
    }
  }
}

export async function runScenario({ redis, tmpDir }) {
  const ctx = new ScenarioContext("channel-routing");
  const admin = await new RedisAdmin(redis).connect();
  try {
    for (const csSpecific of [true]) {
      for (const nodeSpecific of [false, true]) {
        await runMode({ redis, admin, tmpDir, csSpecific, nodeSpecific, ctx });
      }
    }
  } catch (error) {
    return ctx.result(error);
  } finally {
    await admin.close();
  }
  return ctx.result();
}
