import assert from "node:assert/strict";
import { RedisAdmin, ScenarioContext, waitFor } from "./runtime.mjs";
import { startNodePeer, startTestHost, stopProcess } from "./process.mjs";

export async function runScenario({ redis, tmpDir }) {
  const ctx = new ScenarioContext("server-count");
  const admin = await new RedisAdmin(redis).connect();
  const key = "server-count-key";
  const requestChannel = `${key}-request#/#`;
  let host = null;
  let peer = null;

  try {
    host = await startTestHost({
      mode: "gateway-api",
      redis,
      key,
      specific: false,
      requestsTimeout: 2500,
      tmpDir,
    });
    peer = await startNodePeer({
      socketIoAlias: "socket.io-4-8-4",
      adapterAlias: "socket.io-redis-adapter-8-3-0",
      redis,
      key,
      specific: false,
      requestsTimeout: 2500,
      tmpDir,
    });

    await ctx.check("csharp_and_node_server_count", async () => {
      const hostState = await host.waitForState(
        (state) => state.scenarios.gatewayApi?.adapter?.serverCount === 2,
        { label: "C# ServerCountAsync==2" },
      );
      const peerState = await peer.waitForState((state) => state.serverCount === 2, {
        label: "Node adapter.serverCount()==2",
      });
      assert.equal(hostState.scenarios.gatewayApi.adapter.serverCount, 2);
      assert.equal(peerState.serverCount, 2);
      assert.equal(await admin.numSub(requestChannel), 2);
      return { csharp: 2, node: 2 };
    });

    await ctx.check("peer_close_decrements_server_count", async () => {
      await peer.stop({ graceMs: 2500 });
      const hostState = await host.waitForState(
        (state) => state.scenarios.gatewayApi?.adapter?.serverCount === 1,
        { label: "C# ServerCountAsync==1 after peer close" },
      );
      assert.equal(hostState.scenarios.gatewayApi.adapter.serverCount, 1);
      await waitFor(async () => (await admin.numSub(requestChannel)) === 1, {
        timeoutMs: 5000,
        label: "Redis NUMSUB==1 after peer close",
      });
    });

    await ctx.check("peer_restart_increments_server_count", async () => {
      peer = await startNodePeer({
        socketIoAlias: "socket.io-4-8-4",
        adapterAlias: "socket.io-redis-adapter-8-3-0",
        redis,
        key,
        specific: false,
        requestsTimeout: 2500,
        tmpDir,
      });
      const hostState = await host.waitForState(
        (state) => state.scenarios.gatewayApi?.adapter?.serverCount === 2,
        { label: "C# ServerCountAsync==2 after peer restart" },
      );
      const peerState = await peer.waitForState((state) => state.serverCount === 2, {
        label: "Node adapter.serverCount()==2 after restart",
      });
      assert.equal(hostState.scenarios.gatewayApi.adapter.serverCount, 2);
      assert.equal(peerState.serverCount, 2);
      assert.equal(await admin.numSub(requestChannel), 2);
    });

    await ctx.check("cleanup", async () => {
      await peer.stop({ graceMs: 2000 });
      peer = null;
      await host.stop({ graceMs: 3000 });
      host = null;
      await waitFor(async () => (await admin.numSub(requestChannel)) === 0, {
        timeoutMs: 5000,
        label: "Redis NUMSUB==0 after server-count cleanup",
      });
      const channels = await admin.channels(`${key}*`);
      assert.deepEqual(channels, [], JSON.stringify(channels));
    });
  } catch (error) {
    return ctx.result(error);
  } finally {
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
