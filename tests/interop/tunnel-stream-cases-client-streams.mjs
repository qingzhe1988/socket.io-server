import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { getTunnelState, STEP_TIMEOUT_MS, waitFor } from "./tunnel-stream-host.mjs";
import { chunkSpec, binaryChunk } from "./tunnel-stream-cases-helpers.mjs";

export async function twoConcurrentClientStreams(env) {
  const { baseUrl, main } = env;
  const streamClient = main.streamClient;
  const streamA = randomUUID();
  const streamB = randomUUID();
  const specsA = [
    chunkSpec(Buffer.from(Array.from({ length: 256 }, (_, index) => index))),
    chunkSpec(binaryChunk(17, 64)),
    chunkSpec(binaryChunk(29, 31), "base64"),
    chunkSpec(binaryChunk(41, 1024)),
  ];
  const specsB = [
    chunkSpec(binaryChunk(53, 9), "base64"),
    chunkSpec(binaryChunk(67, 512)),
    chunkSpec(Buffer.from([0, 255, 0, 128, 1])),
  ];

  await streamClient.openClientStream(streamA, "@SSE");
  await streamClient.openClientStream(streamB, "@SSE");
  const unknownId = `missing-${randomUUID()}`;
  const unknownAck = await streamClient.writeClientStream(unknownId, Buffer.from([1, 2, 3]), "buffer");
  assert.deepEqual(unknownAck, [`invalid stream id: ${unknownId}`], "unknown stream write ack error");

  const writeOne = async (streamId, specs) => {
    for (const spec of specs) {
      const responses = await streamClient.writeClientStream(streamId, spec.wire, spec.encoding);
      assert.deepEqual(responses, [], `write ack for ${streamId}`);
    }
  };
  await Promise.all([writeOne(streamA, specsA), writeOne(streamB, specsB)]);

  const receivedA = await streamClient.waitForChunks(streamA, specsA.length);
  const receivedB = await streamClient.waitForChunks(streamB, specsB.length);
  assert.deepEqual(
    receivedA.map((chunk) => chunk.bytes),
    specsA.map((spec) => spec.bytes),
    "stream A echoed bytes and order"
  );
  assert.deepEqual(
    receivedB.map((chunk) => chunk.bytes),
    specsB.map((spec) => spec.bytes),
    "stream B echoed bytes and order"
  );
  assert.deepEqual(
    receivedA.map((chunk) => chunk.encoding),
    specsA.map((spec) => spec.encoding),
    "stream A echoed encodings"
  );
  assert.deepEqual(
    receivedB.map((chunk) => chunk.encoding),
    specsB.map((spec) => spec.encoding),
    "stream B echoed encodings"
  );
  assert.ok(receivedA.every((chunk) => chunk.acked), "stream A echoes acked");
  assert.ok(receivedB.every((chunk) => chunk.acked), "stream B echoes acked");
  assert.equal(streamClient.ackCount, specsA.length + specsB.length, "echo ack count");

  assert.deepEqual(await streamClient.readClientStream(streamA, 64), [], "stream A read 64 ack");
  assert.deepEqual(await streamClient.readClientStream(streamA, 4096), [], "stream A read 4096 ack");
  assert.deepEqual(await streamClient.readClientStream(streamB, 128), [], "stream B read 128 ack");
  const errorMessage = "synthetic stream error";
  assert.deepEqual(await streamClient.errorClientStream(streamB, errorMessage), [], "stream error ack");
  await streamClient.endClientStream(streamA);
  await streamClient.endClientStream(streamB);
  await streamClient.waitForEnd(streamA);
  await streamClient.waitForEnd(streamB);

  const bytesA = specsA.reduce((sum, spec) => sum + spec.bytes.length, 0);
  const bytesB = specsB.reduce((sum, spec) => sum + spec.bytes.length, 0);
  const stateReady = await waitFor(async () => {
    const current = await getTunnelState(baseUrl);
    const tunnel = current.tunnels.find((entry) => entry.socketId === main.socketId);
    const a = tunnel?.streams.find((stream) => stream.id === streamA);
    const b = tunnel?.streams.find((stream) => stream.id === streamB);
    if (!a || !b) return null;
    const aReady =
      a.eventName === "@SSE" &&
      a.writesReceived === specsA.length &&
      a.bytes === bytesA &&
      a.serverWrites === specsA.length &&
      a.serverAcksReceived === specsA.length &&
      a.readRequests === 2 &&
      a.lastReadSize === 4096 &&
      a.ended === true &&
      a.errors.length === 0;
    const bReady =
      b.eventName === "@SSE" &&
      b.writesReceived === specsB.length &&
      b.bytes === bytesB &&
      b.serverWrites === specsB.length &&
      b.serverAcksReceived === specsB.length &&
      b.readRequests === 1 &&
      b.lastReadSize === 128 &&
      b.ended === true &&
      b.errors.length === 1 &&
      b.errors[0] === errorMessage;
    return aReady && bReady ? { a, b } : null;
  }, STEP_TIMEOUT_MS, "client stream state assertions");
  assert.ok(stateReady.a && stateReady.b);
  return `streams=2 writes=${specsA.length + specsB.length} bytes=${bytesA + bytesB} acks=${streamClient.ackCount}`;
}
