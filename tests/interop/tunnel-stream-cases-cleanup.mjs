import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { controlPost, getTunnelState, httpJson, STEP_TIMEOUT_MS, waitFor } from "./tunnel-stream-host.mjs";
import {
  buildTunnelAuth,
  createTunnelSocket,
  StreamClient,
  waitForTunnelOpen,
} from "./tunnel-stream-client.mjs";
import { authCallback, binaryChunk, uniqueSubdomain } from "./tunnel-stream-cases-helpers.mjs";

export async function disconnectMidStreamCleansStreams(env) {
  const { baseUrl, sockets, streamClients } = env;
  const cleanupSubdomain = uniqueSubdomain("cln");
  const cleanupAuth = buildTunnelAuth({
    id: `cleanup-${randomUUID()}`,
    subdomain: cleanupSubdomain,
    hostname: "127.0.0.1",
    port: 7001,
    authToken: "cleanup-token",
    tls: false,
    rewriteHost: false,
    allowWildcard: true,
    authorization: null,
    protocol: "http:",
  });
  const harness = createTunnelSocket(baseUrl, {
    label: "cleanup",
    auth: authCallback(cleanupAuth),
  });
  sockets.push(harness.socket);
  const openInfo = await waitForTunnelOpen(harness);
  assert.equal(openInfo.subdomain, cleanupSubdomain);
  const cleanupSocketId = harness.socket.id;
  const streamId = randomUUID();
  const streamClient = new StreamClient(harness.socket);
  streamClients.push(streamClient);
  await streamClient.openClientStream(streamId, "@SSE");
  const chunk = binaryChunk(99, 48);
  assert.deepEqual(await streamClient.writeClientStream(streamId, chunk, "buffer"), [], "cleanup write ack");
  await streamClient.waitForChunks(streamId, 1);
  await waitFor(async () => {
    const current = await getTunnelState(baseUrl);
    const tunnel = current.tunnels.find((entry) => entry.subdomain === cleanupSubdomain);
    const stream = tunnel?.streams.find((item) => item.id === streamId);
    return stream && stream.writesReceived === 1 && stream.bytes === chunk.length && stream.ended === false;
  }, STEP_TIMEOUT_MS, "cleanup stream active state");

  harness.socket.disconnect();
  await waitFor(
    () => harness.log.some((entry) => entry.type === "disconnect"),
    STEP_TIMEOUT_MS,
    "cleanup client disconnect"
  );
  assert.equal(
    harness.log.find((entry) => entry.type === "disconnect").reason,
    "io client disconnect",
    "cleanup disconnect reason"
  );
  await waitFor(async () => {
    const current = await getTunnelState(baseUrl);
    const removed = !current.tunnels.some(
      (entry) => entry.socketId === cleanupSocketId || entry.subdomain === cleanupSubdomain
    );
    return removed && current.clientsCount === 2 ? current : null;
  }, STEP_TIMEOUT_MS, "cleanup tunnel removed");

  const rejected = await httpJson(baseUrl, "POST", "/control/tunnel/stream/write", {
    subdomain: cleanupSubdomain,
    streamId,
    data: "after-disconnect",
    timeoutMs: 200,
  });
  assert.equal(rejected.status, 409, `control write after disconnect: ${rejected.status} ${rejected.text}`);
  assert.equal(rejected.body?.ok, false);
  assert.equal(rejected.body?.error, "Tunnel socket not found.");
  return `subdomain=${cleanupSubdomain} streamsRemoved=true controlWrite=409`;
}

export async function closeTunnelsNoOpenSockets(env) {
  const { baseUrl, sockets, main, query } = env;
  main.streamClient.dispose();
  main.socket.disconnect();
  query.socket.disconnect();
  await waitFor(
    () =>
      main.harness.log.some((entry) => entry.type === "disconnect") &&
      query.harness.log.some((entry) => entry.type === "disconnect"),
    STEP_TIMEOUT_MS,
    "main/query client disconnect"
  );
  assert.equal(
    main.harness.log.find((entry) => entry.type === "disconnect").reason,
    "io client disconnect",
    "main disconnect reason"
  );
  assert.equal(
    query.harness.log.find((entry) => entry.type === "disconnect").reason,
    "io client disconnect",
    "query disconnect reason"
  );
  await waitFor(async () => {
    const current = await getTunnelState(baseUrl);
    return current.clientsCount === 0 && current.tunnels.length === 0 ? current : null;
  }, STEP_TIMEOUT_MS, "zero tunnel state after normal disconnect");
  const openSockets = sockets.filter((socket) => socket.connected).length;
  assert.equal(openSockets, 0, "no connected client sockets");
  const fetchedMain = await controlPost(baseUrl, "/control/fetch", {
    scenario: "tunnel",
    room: main.subdomain,
    timeoutMs: 1500,
  });
  assert.deepEqual(fetchedMain.sockets, [], "main room empty after disconnect");
  const fetchedQuery = await controlPost(baseUrl, "/control/fetch", {
    scenario: "tunnel",
    room: query.subdomain,
    timeoutMs: 1500,
  });
  assert.deepEqual(fetchedQuery.sockets, [], "query room empty after disconnect");
  return `clientsCount=0 tunnels=0 openSockets=0 trackedSockets=${sockets.length}`;
}
