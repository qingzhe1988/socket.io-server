import assert from "node:assert/strict";
import { RedisAdmin, ScenarioContext, waitFor } from "./runtime.mjs";
import { startNodePeer, startTestHost, stopProcess } from "./process.mjs";
import {
  closeSockets,
  connectSocket,
  emitAck,
  installEventListener,
  toBuffer,
  waitForEvent,
} from "./clients.mjs";

const ADAPTERS = [
  { alias: "socket.io-redis-adapter-8-1-0", version: "8.1.0" },
  { alias: "socket.io-redis-adapter-8-3-0", version: "8.3.0" },
];

function flattenAckValues(responses) {
  return responses.map((item) => (Array.isArray(item) ? item[0] : item));
}

function ackValueToBuffer(value) {
  if (Buffer.isBuffer(value)) {
    return value;
  }
  if (value && typeof value === "object" && typeof value.__base64__ === "string") {
    return Buffer.from(value.__base64__, "base64");
  }
  if (Array.isArray(value) && value.every((item) => typeof item === "number")) {
    return Buffer.from(value);
  }
  if (typeof value === "string") {
    return Buffer.from(value, "base64");
  }
  throw new Error(`Unexpected binary ack value: ${JSON.stringify(value)}`);
}

async function runAdapter({ redis, admin, tmpDir, adapter, ctx }) {
  const prefix = `binary:${adapter.version}`;
  const key = `bin-${adapter.version.replaceAll(".", "")}`;
  const requestChannel = `${key}-request#/#`;
  const csRoom = "bin-cs-room";
  const nodeRoom = "bin-node-room";
  let host = null;
  let peer = null;
  let csClient = null;
  let nodeClient = null;
  const check = (name, fn) => ctx.check(`${prefix}:${name}`, fn);

  const bytes1 = Buffer.from([0, 1, 2, 3, 0xfe, 0xff, 0x80, 0x7f, 0x11]);
  const bytes2 = Buffer.from([0xaa, 0xbb, 0xcc, 0xdd, 0x00, 0x10]);
  const bytes3 = Buffer.from([0x55, 0x66, 0x77]);
  const bytes4 = Buffer.from([0xde, 0xad, 0xbe, 0xef]);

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
      label: `binary:${adapter.version}:cs`,
    });
    nodeClient = await connectSocket({
      url: peer.baseUrl,
      path: "/socket.io/",
      transports: ["polling"],
      auth: { sn: nodeRoom, version: "1.0.0" },
      label: `binary:${adapter.version}:node`,
    });
    await host.waitForState((state) => {
      const members = state.scenarios.gatewayDevice.rooms[csRoom];
      return Array.isArray(members) && members.includes(csClient.id);
    });
    await peer.waitForState((state) => {
      const members = state.rooms[nodeRoom];
      return Array.isArray(members) && members.includes(nodeClient.id);
    });

    let csReceivedBinaryAckEvent = null;
    const csAckEventPromise = waitForEvent(csClient, "bin-ack-node", {
      timeoutMs: 4000,
      autoAck: () => bytes4,
    }).then((event) => {
      csReceivedBinaryAckEvent = event;
      return event;
    });

    let nodeReceivedMulti = null;
    installEventListener(nodeClient, "bin-multi-cs", (payload, ack) => {
      nodeReceivedMulti = payload;
      if (ack) {
        ack(bytes4);
      }
    });

    await check("multi_attachment_binary_node_to_csharp", async () => {
      const eventPromise = waitForEvent(csClient, "bin-multi-node", { timeoutMs: 4000 });
      await peer.postJson("/peer/broadcast", {
        room: csRoom,
        event: "bin-multi-node",
        args: [
          { __base64__: bytes1.toString("base64") },
          { label: "nested", data: { __base64__: bytes2.toString("base64") } },
          "tail",
          [{ __base64__: bytes3.toString("base64") }],
        ],
      });
      const event = await eventPromise;
      assert.deepEqual(toBuffer(event.args[0]), bytes1);
      assert.equal(event.args[1].label, "nested");
      assert.deepEqual(toBuffer(event.args[1].data), bytes2);
      assert.equal(event.args[2], "tail");
      assert.deepEqual(toBuffer(event.args[3][0]), bytes3);
    });

    await check("multi_attachment_binary_csharp_to_node", async () => {
      const ack = await emitAck(
        csClient,
        "broadcast",
        [
          {
            room: nodeRoom,
            event: "bin-multi-cs",
            args: [
              bytes1,
              { label: "nested", data: bytes2 },
              "tail",
            ],
            timeoutMs: 2500,
          },
        ],
        3500,
      );
      assert.equal(ack.timedOut, false, `broadcast ack failed: ${ack.error}`);
      assert.equal(ack.value?.ok, true, JSON.stringify(ack.value));
      assert.equal(ack.value?.success, true, JSON.stringify(ack.value));
      assert.equal(ack.value?.timedOut, false);
      assert.equal(ack.value?.responses?.length, 1, JSON.stringify(ack.value));
      assert.deepEqual(
        ackValueToBuffer(flattenAckValues(ack.value.responses)[0]),
        bytes4,
      );
      await waitFor(() => nodeReceivedMulti !== null, {
        timeoutMs: 3000,
        label: "Node client bin-multi-cs event",
      });
      assert.deepEqual(toBuffer(nodeReceivedMulti[0]), bytes1);
      assert.equal(nodeReceivedMulti[1].label, "nested");
      assert.deepEqual(toBuffer(nodeReceivedMulti[1].data), bytes2);
      assert.equal(nodeReceivedMulti[2], "tail");
    });

    await check("binary_ack_csharp_client_to_node_adapter", async () => {
      const result = await peer.postJson("/peer/broadcast", {
        room: csRoom,
        event: "bin-ack-node",
        args: ["q"],
        ack: true,
        timeoutMs: 3000,
      });
      assert.equal(result.ok, true, JSON.stringify(result));
      assert.equal(result.error, null, JSON.stringify(result));
      assert.equal(result.responses.length, 1, JSON.stringify(result));
      assert.deepEqual(ackValueToBuffer(result.responses[0]), bytes4);
      const event = await csAckEventPromise;
      assert.deepEqual(event.args, ["q"]);
      assert.ok(csReceivedBinaryAckEvent !== null);
    });

    await check("cleanup", async () => {
      await closeSockets([csClient, nodeClient]);
      csClient = null;
      nodeClient = null;
      await peer.stop({ graceMs: 2000 });
      await host.stop({ graceMs: 3000 });
      await waitFor(async () => (await admin.numSub(requestChannel)) === 0, {
        timeoutMs: 5000,
        label: `Redis NUMSUB drop for binary key '${key}'`,
      });
      const channels = await admin.channels(`${key}*`);
      assert.deepEqual(channels, [], JSON.stringify(channels));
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
  const ctx = new ScenarioContext("binary");
  const admin = await new RedisAdmin(redis).connect();
  try {
    for (const adapter of ADAPTERS) {
      await runAdapter({ redis, admin, tmpDir, adapter, ctx });
    }
  } catch (error) {
    return ctx.result(error);
  } finally {
    await admin.close();
  }
  return ctx.result();
}
