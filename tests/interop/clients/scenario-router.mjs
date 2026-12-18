import {
  assert,
  closeSocket,
  connectClient,
  connectExpectError,
  emitWithTimeout,
  sleep,
  transportOptions,
  uniqueId,
  waitForDisconnect,
  waitForTransport,
} from "./helpers.mjs";

const TRANSPORTS = ["websocket", "polling", "polling-to-upgrade"];
const CREDENTIALS = { username: "sdtu-user", password: "sdtu-pass", clientId: "sdtu-client" };
const AUTH = { ...CREDENTIALS };

function statusPayload(id, name, timestamp) {
  return {
    id,
    name,
    version: "2.1.0",
    build: "matrix-build",
    sn: `sn-${id}`,
    bc: "SDTU",
    model: "M-MATRIX",
    configured: true,
    localTimestamp: timestamp,
    key: "must-not-be-cached",
    adapters: [
      {
        id: `adapter-${id}`,
        name: "Matrix Adapter",
        type: "RTU",
        bc: "ADAPTER-BC",
        version: "1.0.0",
        status: "WORKING",
        configured: true,
        connected: true,
      },
    ],
  };
}

async function waitForSdtu(host, id, extra = () => true) {
  return host.waitForState(
    (state) => {
      const sdtus = state.scenarios.router.sdtus;
      const entry = sdtus.find((item) => item.id === id);
      return Boolean(entry) && extra(entry, state);
    },
    { label: `router sdtu ${id}` },
  );
}

export async function run(ctx) {
  const host = ctx.hosts.all;
  await host.postJson("/control/router/auth", CREDENTIALS);
  try {
    for (const client of ctx.clients) {
      for (const transport of TRANSPORTS) {
        await ctx.test(
          {
            scenario: "router",
            client: client.label,
            clientName: client.name,
            clientVersion: client.version,
            path: "/socket.io",
            transport,
            test: "auth-headers-middleware-rejections",
          },
          async () => {
            const badCreds = await connectExpectError(client.io, host.baseUrl, {
              path: "/socket.io",
              auth: { ...CREDENTIALS, password: "wrong-password" },
              ...transportOptions(transport),
            });
            assert.equal(badCreds.message, "Invalid SDTU Socket.IO credentials");

            const badHeader = await connectExpectError(client.io, host.baseUrl, {
              path: "/socket.io",
              auth: AUTH,
              extraHeaders: { "x-sdtu-deny": "1" },
              ...transportOptions(transport),
            });
            assert.equal(badHeader.message, "SDTU connection rejected by test middleware");

            const badDownlink = await connectExpectError(client.io, host.baseUrl, {
              path: "/socket.io",
              auth: AUTH,
              extraHeaders: { "x-downlink": "external" },
              ...transportOptions(transport),
            });
            assert.equal(badDownlink.message, "SDTU connection must originate from the downlink network");
          },
        );

        await ctx.test(
          {
            scenario: "router",
            client: client.label,
            clientName: client.name,
            clientVersion: client.version,
            path: "/SDTU",
            transport,
            test: "legacy-device-status-ping-headers-query-auth",
          },
          async () => {
            const statusId = uniqueId("legacy-status");
            const pingId = uniqueId("legacy-ping");
            const timestamp = Date.now();
            let socket;
            try {
              socket = await connectClient(
                client.io,
                host.baseUrl,
                {
                  path: "/SDTU",
                  auth: {
                    username: CREDENTIALS.username,
                    password: CREDENTIALS.password,
                    clientId: CREDENTIALS.clientId,
                    id: statusId,
                    sn: `sn-${statusId}`,
                    key: "header-key",
                  },
                  extraHeaders: {
                    "x-sdtu-deny": "0",
                    "sdtu-version": "2.1.0",
                    "sdtu-model": "M-MATRIX",
                    "sdtu-id": statusId,
                    "sdtu-name": "Legacy%20Router",
                    "sdtu-bc": "SDTU",
                    "sdtu-sn": `sn-${statusId}`,
                    "sdtu-key": "header-key",
                    "sdtu-configured": "true",
                    "sdtu-is-paused": "false",
                    "sdtu-control": "true",
                    "sdtu-automation": "true",
                  },
                  query: { tsp: String(timestamp), sn: `sn-${statusId}` },
                  ...transportOptions(transport),
                },
                { label: "router legacy" },
              );
              await waitForTransport(socket, transport);
              socket.emit("device.status", statusPayload(statusId, "Legacy Status Unit", timestamp));
              socket.emit("ping", statusPayload(pingId, "Legacy Ping Unit", timestamp + 1));

              await waitForSdtu(host, statusId);
              const state = await waitForSdtu(
                host,
                pingId,
                (entry) => entry.connected === true && entry.sockets.includes(socket.id),
              );
              for (const id of [statusId, pingId]) {
                const entry = state.scenarios.router.sdtus.find((item) => item.id === id);
                assert.equal(entry.connected, true);
                assert.equal(entry.name, id === statusId ? "Legacy Status Unit" : "Legacy Ping Unit");
                assert.equal(entry.version, "2.1.0");
                assert.equal(entry.sn, `sn-${id}`);
                assert.equal(entry.key, undefined, "key must never be cached in router state");
                assert.equal(entry.adapters.length, 1);
                assert.equal(entry.adapters[0].id, `adapter-${id}`);
                assert.equal(entry.adapters[0].name, "Matrix Adapter");
                assert.equal(entry.adapters[0].status, "WORKING");
              }

              const cgi = await host.postJson("/cgi", { cmd: "socket", action: "listSdtus" });
              assert.equal(cgi.errno, "0");
              const cgiStatus = cgi.result.find((item) => item.uuid === statusId);
              const cgiPing = cgi.result.find((item) => item.uuid === pingId);
              assert.equal(cgiStatus.connected, true);
              assert.equal(cgiPing.connected, true);
              assert.equal(cgiStatus.key, undefined);

              const disconnect = await waitForDisconnect(socket, () => socket.disconnect(), 3000);
              assert.equal(disconnect.reason, "io client disconnect");
              await host.waitForState(
                (current) => {
                  const entry = current.scenarios.router.sdtus.find((item) => item.id === statusId);
                  return entry && !entry.sockets.includes(socket.id);
                },
                { label: "router disconnect state" },
              );
            } finally {
              await closeSocket(socket);
            }
          },
        );

        await ctx.test(
          {
            scenario: "router",
            client: client.label,
            clientName: client.name,
            clientVersion: client.version,
            path: "/socket.io",
            transport,
            test: "dedicated-sdtus-namespace-status-ping",
          },
          async () => {
            const statusId = uniqueId("ns-status");
            const pingId = uniqueId("ns-ping");
            const timestamp = Date.now();
            let socket;
            try {
              socket = await connectClient(
                client.io,
                host.baseUrl,
                {
                  path: "/socket.io",
                  namespace: "/sdtus",
                  transports: transportOptions(transport).transports,
                  upgrade: transport === "polling-to-upgrade",
                  auth: {
                    token: uniqueId("sdtu-token"),
                    clientId: CREDENTIALS.clientId,
                    username: CREDENTIALS.username,
                    password: CREDENTIALS.password,
                  },
                  extraHeaders: { "sdtu-id": statusId, "sdtu-version": "2.1.0" },
                  query: { tsp: String(timestamp) },
                },
                { label: "router namespace" },
              );
              await waitForTransport(socket, transport);
              assert.equal(socket.nsp, "/sdtus");
              socket.emit("device.status", statusPayload(statusId, "Namespace Status Unit", timestamp));
              socket.emit("ping", statusPayload(pingId, "Namespace Ping Unit", timestamp + 1));
              await waitForSdtu(host, statusId);
              const state = await waitForSdtu(
                host,
                pingId,
                (entry) => entry.sockets.includes(socket.id),
              );
              const entry = state.scenarios.router.sdtus.find((item) => item.id === statusId);
              assert.equal(entry.connected, true);
              assert.equal(entry.name, "Namespace Status Unit");
              assert.equal(entry.key, undefined);
              await sleep(10);
            } finally {
              await closeSocket(socket);
            }
          },
        );
      }
    }
  } finally {
    await host.postJson("/control/router/auth", { username: "", password: "", clientId: "" });
  }
}
