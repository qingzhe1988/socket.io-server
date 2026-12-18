import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { controlPost, getTunnelState, STEP_TIMEOUT_MS, waitFor } from "./tunnel-stream-host.mjs";
import { binaryChunk } from "./tunnel-stream-cases-helpers.mjs";

export async function serverInitiatedStreamControl(env) {
  const { baseUrl, main } = env;
  const streamClient = main.streamClient;
  const serverStream = randomUUID();
  const opened = await controlPost(baseUrl, "/control/tunnel/stream/open", {
    socketId: main.socketId,
    streamId: serverStream,
    event: "@SSE",
  });
  assert.equal(opened.id, serverStream);
  assert.equal(opened.eventName, "@SSE");
  assert.equal(opened.ended, false);
  assert.equal(await streamClient.waitForOpen(serverStream), "@SSE", "server stream open event");

  const chunks = [
    {
      dataBase64: binaryChunk(71, 128).toString("base64"),
      encoding: "base64",
      bytes: binaryChunk(71, 128),
    },
    {
      dataBase64: binaryChunk(83, 256).toString("base64"),
      encoding: "base64",
      bytes: binaryChunk(83, 256),
    },
    { data: "server→client UTF-8 ✓", bytes: Buffer.from("server→client UTF-8 ✓", "utf8") },
  ];
  for (const item of chunks) {
    const body = { socketId: main.socketId, streamId: serverStream, timeoutMs: 1500 };
    if (item.dataBase64 !== undefined) {
      body.dataBase64 = item.dataBase64;
      body.encoding = item.encoding;
    } else {
      body.data = item.data;
    }
    const result = await controlPost(baseUrl, "/control/tunnel/stream/write", body);
    assert.equal(result.success, true, `server write success: ${JSON.stringify(result)}`);
    assert.equal(result.timedOut, false, "server write timedOut false");
    assert.equal(result.error, null, "server write error null");
    assert.deepEqual(result.args, [], "server write ack args");
  }

  const received = await streamClient.waitForChunks(serverStream, chunks.length);
  assert.deepEqual(
    received.map((chunk) => chunk.bytes),
    chunks.map((chunk) => chunk.bytes),
    "server stream received bytes and order"
  );
  assert.ok(received.every((chunk) => chunk.acked), "server stream client acks sent");
  await waitFor(async () => {
    const current = await getTunnelState(baseUrl);
    const tunnel = current.tunnels.find((entry) => entry.socketId === main.socketId);
    const stream = tunnel?.streams.find((item) => item.id === serverStream);
    return (
      stream &&
      stream.eventName === "@SSE" &&
      stream.serverWrites === chunks.length &&
      stream.serverAcksReceived === chunks.length &&
      stream.writesReceived === 0 &&
      stream.errors.length === 0
    );
  }, STEP_TIMEOUT_MS, "server stream ack state");

  const ended = await controlPost(baseUrl, "/control/tunnel/stream/end", {
    socketId: main.socketId,
    streamId: serverStream,
  });
  assert.equal(ended.ok, true, "server stream end ok");
  await streamClient.waitForEnd(serverStream);
  await waitFor(async () => {
    const current = await getTunnelState(baseUrl);
    const tunnel = current.tunnels.find((entry) => entry.socketId === main.socketId);
    return tunnel?.streams.find((item) => item.id === serverStream)?.ended === true;
  }, STEP_TIMEOUT_MS, "server stream ended state");
  return `serverStream writes=${chunks.length} acks=${chunks.length} ended=true`;
}

export async function withheldAckBoundedTimeout(env) {
  const { baseUrl, main } = env;
  const streamClient = main.streamClient;
  const withheldStream = randomUUID();
  const opened = await controlPost(baseUrl, "/control/tunnel/stream/open", {
    socketId: main.socketId,
    streamId: withheldStream,
    event: "@SSE",
  });
  assert.equal(opened.id, withheldStream);
  assert.equal(await streamClient.waitForOpen(withheldStream), "@SSE");
  streamClient.withholdAck.add(withheldStream);
  const payload = Buffer.from("withheld-chunk-0123456789", "utf8");
  const started = Date.now();
  const result = await controlPost(
    baseUrl,
    "/control/tunnel/stream/write",
    {
      socketId: main.socketId,
      streamId: withheldStream,
      dataBase64: payload.toString("base64"),
      encoding: "base64",
      timeoutMs: 350,
    },
    { timeoutMs: 5000 }
  );
  const elapsedMs = Date.now() - started;
  assert.equal(result.success, false, `withheld write success: ${JSON.stringify(result)}`);
  assert.equal(result.timedOut, true, `withheld write timedOut: ${JSON.stringify(result)}`);
  assert.equal(typeof result.error, "string");
  assert.ok(result.error.length > 0, "withheld write error message");
  assert.ok(elapsedMs >= 200, `withheld write returned too early (${elapsedMs}ms)`);
  assert.ok(elapsedMs < 2500, `withheld write not bounded (${elapsedMs}ms)`);

  const received = await streamClient.waitForChunks(withheldStream, 1);
  assert.equal(received[0].withheld, true, "withheld chunk withheld");
  assert.equal(received[0].acked, false, "withheld chunk not acked");
  assert.equal(streamClient.withheldAckCount, 1, "withheld ack count");
  assert.deepEqual(received[0].bytes, payload, "withheld chunk bytes");
  assert.equal(streamClient.withholdAck.delete(withheldStream), true);
  await waitFor(async () => {
    const current = await getTunnelState(baseUrl);
    const tunnel = current.tunnels.find((entry) => entry.socketId === main.socketId);
    const stream = tunnel?.streams.find((item) => item.id === withheldStream);
    return stream && stream.serverWrites === 1 && stream.serverAcksReceived === 0 && stream.errors.length >= 1;
  }, STEP_TIMEOUT_MS, "withheld stream timeout state");
  assert.equal((await streamClient.waitForChunks(withheldStream, 1))[0].acked, false);
  const ended = await controlPost(baseUrl, "/control/tunnel/stream/end", {
    socketId: main.socketId,
    streamId: withheldStream,
  });
  assert.equal(ended.ok, true, "withheld stream end ok");
  await streamClient.waitForEnd(withheldStream);
  return `timeoutMs=350 elapsedMs=${elapsedMs} timedOut=true error=${JSON.stringify(result.error)}`;
}
