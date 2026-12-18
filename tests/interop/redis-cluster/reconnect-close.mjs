import assert from "node:assert/strict";
import { existsSync } from "node:fs";
import { RedisAdmin, ScenarioContext, waitFor } from "./runtime.mjs";
import { startNodePeer, startTestHost, stopProcess } from "./process.mjs";
import { closeSocket, closeSockets, connectSocket, waitForEvent } from "./clients.mjs";

export async function runScenario({ redis, tmpDir }) {
  const ctx = new ScenarioContext("reconnect-close");
  const admin = await new RedisAdmin(redis).connect();
  const key = "reconnect-key";
  const requestChannel = `${key}-request#/#`;
  const responseChannel = `${key}-response#/#`;
  const csRoom = "reconnect-cs-room";
  const nodeRoom = "reconnect-node-room";
  let host = null;
  let peer = null;
  let csClient = null;
  let nodeClient = null;

  const startPeer = () =>
    startNodePeer({
      socketIoAlias: "socket.io-4-8-4",
      adapterAlias: "socket.io-redis-adapter-8-3-0",
      redis,
      key,
      specific: false,
      requestsTimeout: 2500,
      tmpDir,
    });

  const connectClients = async () => {
    csClient = await connectSocket({
      url: host.baseUrl,
      path: "/",
      transports: ["websocket"],
      auth: { sn: csRoom, version: "1.0.0" },
      label: "reconnect:cs",
    });
    nodeClient = await connectSocket({
      url: peer.baseUrl,
      path: "/socket.io/",
      transports: ["websocket"],
      auth: { sn: nodeRoom, version: "1.0.0" },
      label: "reconnect:node",
    });
    await host.waitForState((state) => {
      const members = state.scenarios.gatewayDevice.rooms[csRoom];
      return Array.isArray(members) && members.includes(csClient.id);
    });
    await peer.waitForState((state) => {
      const members = state.rooms[nodeRoom];
      return Array.isArray(members) && members.includes(nodeClient.id);
    });
  };

  const assertCrossNode = async (tag) => {
    const csEvent = waitForEvent(csClient, "reconnect-node-event", { timeoutMs: 4000 });
    await peer.postJson("/peer/broadcast", {
      room: csRoom,
      event: "reconnect-node-event",
      args: [tag],
    });
    assert.deepEqual((await csEvent).args, [tag]);

    const nodeEvent = waitForEvent(nodeClient, "reconnect-cs-event", { timeoutMs: 4000 });
    const emitted = await host.emit({
      scenario: "gatewayDevice",
      room: nodeRoom,
      event: "reconnect-cs-event",
      args: [tag],
      ack: false,
    });
    assert.equal(emitted.ok, true, JSON.stringify(emitted));
    assert.deepEqual((await nodeEvent).args, [tag]);
  };

  try {
    host = await startTestHost({
      mode: "gateway-device",
      redis,
      key,
      specific: false,
      requestsTimeout: 2500,
      tmpDir,
    });
    peer = await startPeer();
    await connectClients();

    await ctx.check("baseline_connected_with_subscriptions", async () => {
      assert.equal(await admin.numSub(requestChannel), 2);
      assert.equal(await admin.numSub(responseChannel), 2);
      assert.ok((await admin.numPat()) >= 1);
      await assertCrossNode("baseline");
    });

    await ctx.check("client_disconnect_and_reconnect_cleanup", async () => {
      const oldId = csClient.id;
      await closeSocket(csClient);
      csClient = null;
      await host.waitForState((state) => {
        const members = state.scenarios.gatewayDevice.rooms[csRoom];
        const devices = state.scenarios.gatewayDevice.devices;
        return (
          (!Array.isArray(members) || !members.includes(oldId)) &&
          devices.every((device) => device.socketId !== oldId)
        );
      });
      csClient = await connectSocket({
        url: host.baseUrl,
        path: "/",
        transports: ["websocket"],
        auth: { sn: csRoom, version: "1.0.0" },
        label: "reconnect:cs-new",
      });
      await host.waitForState((state) => {
        const members = state.scenarios.gatewayDevice.rooms[csRoom];
        return Array.isArray(members) && members.includes(csClient.id);
      });
      await assertCrossNode("after-client-reconnect");
    });

    await ctx.check("peer_close_and_restart_reconnect", async () => {
      await closeSocket(nodeClient);
      nodeClient = null;
      await peer.stop({ graceMs: 2500 });
      peer = null;
      await waitFor(async () => (await admin.numSub(requestChannel)) === 1, {
        timeoutMs: 5000,
        label: "Redis NUMSUB==1 after peer close",
      });

      const localEvent = waitForEvent(csClient, "reconnect-local-event", { timeoutMs: 4000 });
      const localEmit = await host.emit({
        scenario: "gatewayDevice",
        room: csRoom,
        event: "reconnect-local-event",
        args: ["local-after-peer-close"],
        ack: false,
      });
      assert.equal(localEmit.ok, true);
      assert.deepEqual((await localEvent).args, ["local-after-peer-close"]);

      peer = await startPeer();
      await waitFor(async () => (await admin.numSub(requestChannel)) === 2, {
        timeoutMs: 5000,
        label: "Redis NUMSUB==2 after peer restart",
      });
      nodeClient = await connectSocket({
        url: peer.baseUrl,
        path: "/socket.io/",
        transports: ["websocket"],
        auth: { sn: nodeRoom, version: "1.0.0" },
        label: "reconnect:node-new",
      });
      await peer.waitForState((state) => {
        const members = state.rooms[nodeRoom];
        return Array.isArray(members) && members.includes(nodeClient.id);
      });
      await assertCrossNode("after-peer-restart");
      const serverSide = await host.postJson("/control/server-side-emit", {
        scenario: "gatewayDevice",
        event: "echo",
        args: ["reconnect-echo"],
        ack: true,
        timeoutMs: 2500,
      });
      assert.equal(serverSide.ok, true, JSON.stringify(serverSide));
      assert.deepEqual(serverSide.responses, ["reconnect-echo"]);
    });

    await ctx.check("csharp_redis_disable_and_reenable", async () => {
      const disabled = await host.deleteJson("/control/redis");
      assert.equal(disabled.enabled, false);
      await waitFor(async () => (await admin.numSub(requestChannel)) === 1, {
        timeoutMs: 5000,
        label: "Redis NUMSUB==1 after disabling C# Redis adapter",
      });
      const localEvent = waitForEvent(csClient, "reconnect-local-event", { timeoutMs: 4000 });
      const localEmit = await host.emit({
        scenario: "gatewayDevice",
        room: csRoom,
        event: "reconnect-local-event",
        args: ["local-after-disable"],
        ack: false,
      });
      assert.equal(localEmit.ok, true);
      assert.deepEqual((await localEvent).args, ["local-after-disable"]);

      const enabled = await host.postJson("/control/redis", {
        enabled: true,
        host: redis.host,
        port: redis.port,
        key,
        publishOnSpecificResponseChannel: false,
        requestsTimeout: 2500,
        connectTimeoutMs: 2000,
      });
      assert.equal(enabled.enabled, true);
      await waitFor(async () => (await admin.numSub(requestChannel)) === 2, {
        timeoutMs: 5000,
        label: "Redis NUMSUB==2 after re-enabling C# Redis adapter",
      });
      await assertCrossNode("after-redis-reenable");
      const serverSide = await peer.postJson("/peer/server-side-emit", {
        event: "echo",
        args: ["reconnect-node-echo"],
        ack: true,
        timeoutMs: 2500,
      });
      assert.equal(serverSide.ok, true, JSON.stringify(serverSide));
      assert.deepEqual(serverSide.responses, ["reconnect-node-echo"]);
    });

    await ctx.check("shutdown_close_cleanup", async () => {
      const hostReadyFile = host.readyFile;
      const peerReadyFile = peer.readyFile;
      await closeSockets([csClient, nodeClient]);
      csClient = null;
      nodeClient = null;
      const stoppedPeer = await peer.stop({ graceMs: 2500 });
      peer = null;
      const stoppedHost = await host.stop({ graceMs: 3000 });
      host = null;
      assert.equal(stoppedPeer.exited, true);
      assert.equal(stoppedHost.exited, true);
      assert.equal(existsSync(hostReadyFile), false, "TestHost ready file should be removed");
      assert.equal(existsSync(peerReadyFile), false, "Node peer ready file should be removed");
      await waitFor(async () => (await admin.numSub(requestChannel)) === 0, {
        timeoutMs: 5000,
        label: "Redis NUMSUB==0 after shutdown",
      });
      await waitFor(async () => (await admin.numPat()) === 0, {
        timeoutMs: 5000,
        label: "Redis NUMPAT==0 after shutdown",
      });
      const channels = await admin.channels(`${key}*`);
      assert.deepEqual(channels, [], JSON.stringify(channels));
      return { stoppedPeer, stoppedHost };
    });
  } catch (error) {
    return ctx.result(error);
  } finally {
    await closeSockets([csClient, nodeClient]);
    if (peer && !peer.proc.exited) {
      await stopProcess(peer.proc, { graceMs: 1500 });
    }
    if (host && !host.proc.exited) {
      await stopProcess(host.proc, { graceMs: 2000 });
    }
    await admin.close();
  }
  return ctx.result();
}
