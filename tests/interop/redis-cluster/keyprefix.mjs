import assert from "node:assert/strict";
import { RedisAdmin, ScenarioContext, waitFor } from "./runtime.mjs";
import { startNodePeer, startTestHost, stopProcess } from "./process.mjs";
import { closeSockets, connectSocket, waitForEvent } from "./clients.mjs";

const ADAPTERS = [
  { alias: "socket.io-redis-adapter-8-1-0", version: "8.1.0" },
  { alias: "socket.io-redis-adapter-8-3-0", version: "8.3.0" },
];
const CASES = [
  { key: "appID", keyPrefix: "socket_io_ps_appID" },
  { key: "TUNNEL-app1", keyPrefix: "socket_io_ps_TUNNEL-app1" },
];

async function runCase({ redis, admin, tmpDir, key, keyPrefix, adapter, ctx }) {
  const token = key.replace(/[^A-Za-z0-9]/g, "");
  const prefix = `keyprefix:${key}/${adapter.version}`;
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
      keyPrefix,
      specific: false,
      requestsTimeout: 2500,
      tmpDir,
    });
    csClient = await connectSocket({
      url: host.baseUrl,
      path: "/",
      transports: ["websocket"],
      auth: { sn: csRoom, version: "1.0.0" },
      label: `keyprefix:${key}:cs`,
    });
    nodeClient = await connectSocket({
      url: peer.baseUrl,
      path: "/socket.io/",
      transports: ["websocket"],
      auth: { sn: nodeRoom, version: "1.0.0" },
      label: `keyprefix:${key}:node`,
    });
    await host.waitForState((state) => {
      const members = state.scenarios.gatewayDevice.rooms[csRoom];
      return Array.isArray(members) && members.includes(csClient.id);
    });
    await peer.waitForState((state) => {
      const members = state.rooms[nodeRoom];
      return Array.isArray(members) && members.includes(nodeClient.id);
    });

    await check("keyprefix_channels_unprefixed", async () => {
      const peerState = await peer.state();
      assert.equal(peerState.options.keyPrefix, keyPrefix);
      assert.equal(peerState.options.key, key);
      assert.equal(peerState.channels.broadcastChannel, broadcastChannel);
      assert.equal(peerState.channels.broadcastPattern, `${broadcastChannel}*`);
      assert.equal(peerState.channels.requestChannel, requestChannel);
      assert.equal(peerState.channels.responseChannel, responseChannel);
      assert.equal(peerState.serverCount, 2, JSON.stringify(peerState));
      const channels = await admin.channels(`${key}*`);
      assert.ok(channels.includes(requestChannel), JSON.stringify(channels));
      assert.ok(channels.includes(responseChannel), JSON.stringify(channels));
      assert.ok(channels.includes(`${responseChannel}${peerState.channels.uid}#`), JSON.stringify(channels));
      for (const channel of channels) {
        assert.equal(channel.startsWith(keyPrefix), false, `ioredis keyPrefix leaked into channel '${channel}'`);
      }
      assert.equal(await admin.numSub(requestChannel), 2);
      assert.equal(await admin.numSub(`${keyPrefix}${key}-request#/#`), 0);
      const prefixedChannels = await admin.channels(`${keyPrefix}*`);
      assert.deepEqual(prefixedChannels, [], `prefixed channels should not exist: ${JSON.stringify(prefixedChannels)}`);
      return { channels };
    });

    await check("cross_node_operations_with_keyprefix", async () => {
      const nodeEvent = waitForEvent(csClient, "kp-node-broadcast", { timeoutMs: 4000 });
      await peer.postJson("/peer/broadcast", {
        room: csRoom,
        event: "kp-node-broadcast",
        args: ["kp-from-node"],
      });
      assert.deepEqual((await nodeEvent).args, ["kp-from-node"]);

      const csEvent = waitForEvent(nodeClient, "kp-cs-broadcast", { timeoutMs: 4000 });
      const emitted = await host.emit({
        scenario: "gatewayDevice",
        room: nodeRoom,
        event: "kp-cs-broadcast",
        args: ["kp-from-cs"],
        ack: false,
      });
      assert.equal(emitted.ok, true);
      assert.deepEqual((await csEvent).args, ["kp-from-cs"]);

      const fromCs = await host.postJson("/control/server-side-emit", {
        scenario: "gatewayDevice",
        event: "echo",
        args: ["kp-cs-echo"],
        ack: true,
        timeoutMs: 2500,
      });
      assert.equal(fromCs.ok, true, JSON.stringify(fromCs));
      assert.deepEqual(fromCs.responses, ["kp-cs-echo"]);

      const fromNode = await peer.postJson("/peer/server-side-emit", {
        event: "echo",
        args: ["kp-node-echo"],
        ack: true,
        timeoutMs: 2500,
      });
      assert.equal(fromNode.ok, true, JSON.stringify(fromNode));
      assert.deepEqual(fromNode.responses, ["kp-node-echo"]);

      const fetchFromCs = await host.postJson("/control/fetch", {
        scenario: "gatewayDevice",
        room: nodeRoom,
        timeoutMs: 3000,
      });
      assert.equal(fetchFromCs.ok, true, JSON.stringify(fetchFromCs));
      assert.equal(fetchFromCs.sockets.length, 1);
      assert.equal(fetchFromCs.sockets[0].id, nodeClient.id);
      assert.equal(fetchFromCs.sockets[0].handshake.auth.sn, nodeRoom);

      const fetchFromNode = await peer.postJson("/peer/fetch-sockets", { room: csRoom });
      assert.equal(fetchFromNode.ok, true, JSON.stringify(fetchFromNode));
      assert.equal(fetchFromNode.sockets.length, 1);
      assert.equal(fetchFromNode.sockets[0].id, csClient.id);
      assert.equal(fetchFromNode.sockets[0].handshake.auth.sn, csRoom);
      assert.equal(fetchFromNode.sockets[0].hasSessionStore, false);
    });

    await check("cleanup", async () => {
      await closeSockets([csClient, nodeClient]);
      csClient = null;
      nodeClient = null;
      await peer.stop({ graceMs: 2000 });
      await host.stop({ graceMs: 3000 });
      await waitFor(async () => (await admin.numSub(requestChannel)) === 0, {
        timeoutMs: 5000,
        label: `Redis NUMSUB drop for keyPrefix case '${key}'`,
      });
      const channels = await admin.channels(`${key}*`);
      assert.deepEqual(channels, [], JSON.stringify(channels));
      const prefixed = await admin.channels(`${keyPrefix}*`);
      assert.deepEqual(prefixed, [], JSON.stringify(prefixed));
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
  const ctx = new ScenarioContext("keyprefix");
  const admin = await new RedisAdmin(redis).connect();
  try {
    for (const adapter of ADAPTERS) {
      for (const testCase of CASES) {
        await runCase({
          redis,
          admin,
          tmpDir,
          key: testCase.key,
          keyPrefix: testCase.keyPrefix,
          adapter,
          ctx,
        });
      }
    }
  } catch (error) {
    return ctx.result(error);
  } finally {
    await admin.close();
  }
  return ctx.result();
}
