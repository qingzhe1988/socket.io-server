import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { controlPost, getTunnelState, STEP_TIMEOUT_MS, waitFor } from "./tunnel-stream-host.mjs";
import {
  buildTunnelAuth,
  createTunnelSocket,
  StreamClient,
  waitForTunnelOpen,
} from "./tunnel-stream-client.mjs";
import { authCallback, uniqueSubdomain } from "./tunnel-stream-cases-helpers.mjs";

export async function connectAuthOpenStateRoomFetch(env) {
  const { baseUrl, sockets, streamClients } = env;
  const clientId = `main-${randomUUID()}`;
  const subdomain = uniqueSubdomain("tun");
  const auth = buildTunnelAuth({ id: clientId, subdomain });
  const harness = createTunnelSocket(baseUrl, { label: "main", auth: authCallback(auth) });
  sockets.push(harness.socket);
  const openInfo = await waitForTunnelOpen(harness);
  assert.equal(openInfo.subdomain, subdomain, "main open subdomain");
  assert.equal(openInfo.clientDomain, `${subdomain}.tunnel.test`, "main open clientDomain");
  assert.ok(typeof harness.socket.id === "string" && harness.socket.id.length > 0, "main socket id");
  const socketId = harness.socket.id;
  const streamClient = new StreamClient(harness.socket);
  streamClients.push(streamClient);
  env.main = { harness, socket: harness.socket, socketId, streamClient, subdomain, auth, clientId };

  const { state, entry } = await waitFor(async () => {
    const current = await getTunnelState(baseUrl);
    const found = current.tunnels.find((item) => item.subdomain === subdomain);
    return found ? { state: current, entry: found } : null;
  }, STEP_TIMEOUT_MS, "main tunnel state");

  assert.equal(state.clientsCount, 1, "clientsCount after main open");
  assert.equal(state.tunnels.length, 1, "tunnel entries after main open");
  assert.equal(entry.socketId, socketId, "main state socket id");
  const expectedRooms = [socketId, subdomain].sort();
  assert.deepEqual(entry.rooms, expectedRooms, "main tunnel rooms");
  const expectedData = {
    subdomain,
    connectedServerIP: "127.0.0.1",
    connectedServerPort: 9443,
    hostname: "app.internal",
    clientId,
    protocol: "https:",
  };
  assert.deepEqual(entry.data, expectedData, "main tunnel data");
  assert.deepEqual(entry.handshake.auth, auth, "main handshake auth fields");
  assert.equal(entry.handshake.query.transport, "websocket", "main handshake transport");
  assert.deepEqual(entry.streams, [], "main tunnel has no streams initially");
  assert.equal(entry.sockets.length, 1, "state in(room).fetchSockets count");
  assert.equal(entry.sockets[0].id, socketId, "state in(room).fetchSockets id");
  assert.equal(entry.sockets[0].isLocal, true, "state fetchSockets isLocal");
  assert.deepEqual(entry.sockets[0].rooms, expectedRooms, "state fetchSockets rooms");
  assert.deepEqual(entry.sockets[0].data, expectedData, "state fetchSockets data");

  const fetched = await controlPost(baseUrl, "/control/fetch", {
    scenario: "tunnel",
    room: subdomain,
    timeoutMs: 1500,
  });
  assert.equal(fetched.ok, true, "control fetch ok");
  assert.equal(fetched.sockets.length, 1, "control fetch in(room) count");
  assert.equal(fetched.sockets[0].id, socketId, "control fetch socket id");
  assert.ok(fetched.sockets[0].rooms.includes(subdomain), "control fetch rooms include subdomain");
  const fetchedMissing = await controlPost(baseUrl, "/control/fetch", {
    scenario: "tunnel",
    room: `missing-${subdomain}`,
    timeoutMs: 1500,
  });
  assert.equal(fetchedMissing.ok, true, "control fetch missing room ok");
  assert.deepEqual(fetchedMissing.sockets, [], "missing room fetch is empty");
  return `subdomain=${subdomain} rooms=${expectedRooms.join(",")} fetchSockets=1`;
}

export async function queryHeaderFallbackFetchSockets(env) {
  const { baseUrl, sockets } = env;
  const clientId = `query-${randomUUID()}`;
  const subdomain = uniqueSubdomain("qr");
  const ignoredHeaderSubdomain = uniqueSubdomain("hd");
  const auth = buildTunnelAuth({
    id: null,
    subdomain: null,
    hostname: "127.0.0.1",
    port: 8080,
    authToken: "query-token",
    tls: false,
    rewriteHost: false,
    allowWildcard: true,
    authorization: null,
    protocol: "http:",
  });
  const harness = createTunnelSocket(baseUrl, {
    label: "query",
    auth: authCallback(auth),
    query: { subdomain },
    extraHeaders: { "x-tunnel-id": clientId, "x-tunnel-subdomain": ignoredHeaderSubdomain },
  });
  sockets.push(harness.socket);
  const openInfo = await waitForTunnelOpen(harness);
  assert.equal(openInfo.subdomain, subdomain, "query preferred subdomain");
  assert.equal(openInfo.clientDomain, `${subdomain}.tunnel.test`, "query open clientDomain");
  const socketId = harness.socket.id;
  env.query = { harness, socket: harness.socket, socketId, subdomain, clientId, ignoredHeaderSubdomain };

  const { state, entry } = await waitFor(async () => {
    const current = await getTunnelState(baseUrl);
    const found = current.tunnels.find((item) => item.subdomain === subdomain);
    return found ? { state: current, entry: found } : null;
  }, STEP_TIMEOUT_MS, "query tunnel state");

  assert.equal(entry.socketId, socketId, "query state socket id");
  assert.equal(entry.data.clientId, clientId, "x-tunnel-id header fallback");
  assert.equal(entry.data.subdomain, subdomain, "query subdomain data");
  assert.equal(entry.handshake.query.subdomain, subdomain, "handshake query subdomain");
  assert.equal(entry.handshake.headers["x-tunnel-id"], clientId, "handshake x-tunnel-id");
  assert.equal(
    entry.handshake.headers["x-tunnel-subdomain"],
    ignoredHeaderSubdomain,
    "handshake x-tunnel-subdomain"
  );
  assert.ok(entry.rooms.includes(subdomain), "query tunnel room");
  assert.equal(state.clientsCount, 2, "clientsCount after query open");
  assert.equal(state.tunnels.length, 2, "tunnel entries after query open");

  const fetched = await controlPost(baseUrl, "/control/fetch", {
    scenario: "tunnel",
    room: subdomain,
    timeoutMs: 1500,
  });
  assert.equal(fetched.ok, true);
  assert.equal(fetched.sockets.length, 1);
  assert.equal(fetched.sockets[0].id, socketId);
  assert.equal(fetched.sockets[0].data.clientId, clientId);
  return `querySubdomain=${subdomain} clientId=${clientId} clients=2`;
}
