import assert from "node:assert/strict";
import { RedisAdmin, ScenarioContext, sleep, waitFor } from "./runtime.mjs";
import { startNodePeer, startTestHost, stopProcess } from "./process.mjs";
import { closeSockets, connectSocket, waitForEvent } from "./clients.mjs";
import { encodeNotepack } from "./raw-peer.mjs";

const KEYS = ["appID", "TUNNEL-app1"];
const ADAPTERS = [
  { alias: "socket.io-redis-adapter-8-1-0", version: "8.1.0" },
  { alias: "socket.io-redis-adapter-8-3-0", version: "8.3.0" },
];

async function runKey({ redis, admin, tmpDir, key, adapter, ctx }) {
  const token = key.replace(/[^A-Za-z0-9]/g, "");
  const prefix = `keys:${key}/${adapter.version}`;
  const csRoom = `cs-${token}`;
  const nodeRoom = `node-${token}`;
  const requestChannel = `${key}-request#/#`;
  const responseChannel = `${key}-response#/#`;
  const broadcastChannel = `${key}#/#`;
  let host = null;
  let peer = null;
  let csClient = null;
  let nodeClient = null;
  const check = (name, fn) => ctx.check(`${prefix}:${name}`, fn);

  try {
    host = await startTestHost({
      mode: "gateway-device",
      redis,
      key,
      specific: false,
      requestsTimeout: 2500,
      tmpDir,
    });
    peer = await startNodePeer({
      socketIoAlias: "socket.io-4-8-4",
      adapterAlias: adapter.alias,
      redis,
      key,
      specific: false,
      requestsTimeout: 2500,
      tmpDir,
    });
    csClient = await connectSocket({
      url: host.baseUrl,
      path: "/",
      transports: ["websocket"],
      auth: { sn: csRoom, version: "1.0.0" },
      label: `keys:${key}:cs`,
    });
    nodeClient = await connectSocket({
      url: peer.baseUrl,
      path: "/socket.io/",
      transports: ["polling"],
      auth: { sn: nodeRoom, version: "1.0.0" },
      label: `keys:${key}:node`,
    });
    await host.waitForState((state) => {
      const members = state.scenarios.gatewayDevice.rooms[csRoom];
      return Array.isArray(members) && members.includes(csClient.id);
    });
    await peer.waitForState((state) => {
      const members = state.rooms[nodeRoom];
      return Array.isArray(members) && members.includes(nodeClient.id);
    });

    await check("channel_names_and_subscriptions", async () => {
      const peerState = await peer.state();
      assert.equal(peerState.options.key, key);
      assert.equal(peerState.channels.broadcastChannel, broadcastChannel);
      assert.equal(peerState.channels.broadcastPattern, `${broadcastChannel}*`);
      assert.equal(peerState.channels.requestChannel, requestChannel);
      assert.equal(peerState.channels.responseChannel, responseChannel);
      const hostState = await host.state();
      assert.equal(hostState.redis.key, key);
      const channels = await admin.channels(`${key}*`);
      assert.ok(channels.includes(requestChannel), JSON.stringify(channels));
      assert.ok(channels.includes(responseChannel), JSON.stringify(channels));
      assert.ok(channels.includes(`${responseChannel}${peerState.channels.uid}#`), JSON.stringify(channels));
      assert.equal(await admin.numSub(requestChannel), 2);
      assert.ok((await admin.numPat()) >= 1);
      const defaultChannels = await admin.channels("socket.io*");
      assert.deepEqual(defaultChannels, [], `default key channels leaked: ${JSON.stringify(defaultChannels)}`);
      return { channels };
    });

    await check("cross_node_operations", async () => {
      const nodeEvent = waitForEvent(csClient, "key-node-broadcast", { timeoutMs: 4000 });
      await peer.postJson("/peer/broadcast", {
        room: csRoom,
        event: "key-node-broadcast",
        args: ["from-node-key", key],
      });
      assert.deepEqual((await nodeEvent).args, ["from-node-key", key]);

      const csEvent = waitForEvent(nodeClient, "key-cs-broadcast", { timeoutMs: 4000 });
      const broadcastResult = await host.emit({
        scenario: "gatewayDevice",
        room: nodeRoom,
        event: "key-cs-broadcast",
        args: ["from-cs-key", key],
        ack: false,
      });
      assert.equal(broadcastResult.ok, true);
      assert.deepEqual((await csEvent).args, ["from-cs-key", key]);

      const fromCs = await host.postJson("/control/server-side-emit", {
        scenario: "gatewayDevice",
        event: "echo",
        args: [`key-echo:${key}`],
        ack: true,
        timeoutMs: 2500,
      });
      assert.equal(fromCs.ok, true, JSON.stringify(fromCs));
      assert.deepEqual(fromCs.responses, [`key-echo:${key}`]);

      const fromNode = await peer.postJson("/peer/server-side-emit", {
        event: "echo",
        args: [`key-node-echo:${key}`],
        ack: true,
        timeoutMs: 2500,
      });
      assert.equal(fromNode.ok, true, JSON.stringify(fromNode));
      assert.deepEqual(fromNode.responses, [`key-node-echo:${key}`]);

      const fetchResult = await host.postJson("/control/fetch", {
        scenario: "gatewayDevice",
        room: nodeRoom,
        timeoutMs: 3000,
      });
      assert.equal(fetchResult.ok, true, JSON.stringify(fetchResult));
      assert.equal(fetchResult.sockets.length, 1);
      assert.equal(fetchResult.sockets[0].id, nodeClient.id);
      assert.equal(fetchResult.sockets[0].handshake.auth.sn, nodeRoom);
    });

    await check("wrong_key_isolation", async () => {
      const wrongEvent = "wrong-key-broadcast";
      let receivedWrongEvent = false;
      const listener = () => {
        receivedWrongEvent = true;
      };
      csClient.on(wrongEvent, listener);
      const payload = encodeNotepack([
        "WRONG1",
        { type: 2, data: [wrongEvent, "should-not-arrive"], nsp: "/" },
        { rooms: [csRoom], except: [], flags: {} },
      ]);
      const subscribers = await admin.publish("socket.io#/#", payload);
      assert.equal(subscribers, 0, "no subscriber should exist on the default key broadcast channel");
      await sleep(200);
      csClient.off(wrongEvent, listener);
      assert.equal(receivedWrongEvent, false, "C# client received an event published on the wrong key");
      assert.equal(await admin.numSub("socket.io-request#/#"), 0);

      const stillWorks = waitForEvent(csClient, "key-node-broadcast", { timeoutMs: 4000 });
      await peer.postJson("/peer/broadcast", {
        room: csRoom,
        event: "key-node-broadcast",
        args: ["wrong-key-isolated"],
      });
      assert.deepEqual((await stillWorks).args, ["wrong-key-isolated"]);
      const defaultChannels = await admin.channels("socket.io*");
      assert.deepEqual(defaultChannels, [], JSON.stringify(defaultChannels));
    });

    await check("cleanup", async () => {
      await closeSockets([csClient, nodeClient]);
      csClient = null;
      nodeClient = null;
      await peer.stop({ graceMs: 2000 });
      await host.stop({ graceMs: 3000 });
      await waitFor(async () => (await admin.numSub(requestChannel)) === 0, {
        timeoutMs: 5000,
        label: `Redis NUMSUB drop for '${key}'`,
      });
      const channels = await admin.channels(`${key}*`);
      assert.deepEqual(channels, [], JSON.stringify(channels));
      const defaultChannels = await admin.channels("socket.io*");
      assert.deepEqual(defaultChannels, [], JSON.stringify(defaultChannels));
    });
  } finally {
    await closeSockets([csClient, nodeClient]);
    if (peer && !peer.proc.exited) {
      await stopProcess(peer.proc, { graceMs: 1500 });
    }
    if (host && !host.proc.exited) {
      await stopProcess(host.proc, { graceMs: 2000 });
    }
  }
}

export async function runScenario({ redis, tmpDir }) {
  const ctx = new ScenarioContext("keys");
  const admin = await new RedisAdmin(redis).connect();
  try {
    for (const key of KEYS) {
      for (const adapter of ADAPTERS) {
        await runKey({ redis, admin, tmpDir, key, adapter, ctx });
      }
    }
  } catch (error) {
    return ctx.result(error);
  } finally {
    await admin.close();
  }
  return ctx.result();
}
