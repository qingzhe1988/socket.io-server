import {
  assert,
  closeSocket,
  connectClient,
  emitWithTimeout,
  transportOptions,
  uniqueId,
  waitForEvent,
  waitForTransport,
} from "./helpers.mjs";
import { runGatewayDeviceBroadcast } from "./gateway-device-broadcast.mjs";

const TRANSPORTS = ["websocket", "polling", "polling-to-upgrade"];

export async function run(ctx) {
  const host = ctx.hosts.all;

  for (const client of ctx.clients) {
    for (const transport of TRANSPORTS) {
      await ctx.test(
        {
          scenario: "gateway-device",
          client: client.label,
          clientName: client.name,
          clientVersion: client.version,
          path: "/",
          transport,
          test: "identity-onany-fetch-serversideemit",
        },
        async () => {
          const serial = uniqueId("gw-dev");
          const headerValue = uniqueId("device-header");
          const queryValue = uniqueId("device-query");
          const eventName = uniqueId("device.custom");
          let approvedPromise = null;
          let socket;
          try {
            socket = await connectClient(
              client.io,
              host.baseUrl,
              {
                path: "/",
                auth: { sn: serial, version: "1.0.0" },
                extraHeaders: { "x-device-header": headerValue },
                query: { q: queryValue },
                ...transportOptions(transport),
                setup: (created) => {
                  approvedPromise = waitForEvent(created, "approved", 3000);
                },
              },
              { label: "gateway device" },
            );
            await waitForTransport(socket, transport);
            const approvedArgs = await approvedPromise;
            assert.deepEqual(approvedArgs, []);

            const state = await host.waitForState(
              (current) => {
                const rooms = current.scenarios.gatewayDevice.rooms;
                return Array.isArray(rooms[serial]) && rooms[serial].includes(socket.id);
              },
              { label: `gateway device room ${serial}` },
            );
            const device = state.scenarios.gatewayDevice.devices.find((item) => item.socketId === socket.id);
            assert.ok(device, "device entry should be registered");
            assert.equal(device.serialNumber, serial);
            assert.equal(device.version, "1.0.0");
            const handshake = device.handshake;
            assert.equal(handshake.address, "127.0.0.1");
            assert.equal(handshake.auth.sn, serial);
            assert.equal(handshake.auth.version, "1.0.0");
            assert.equal(handshake.headers["x-device-header"], headerValue);
            assert.equal(handshake.query.q, queryValue);
            assert.equal(handshake.query.EIO, "4");
            assert.equal(
              handshake.query.transport,
              transport === "websocket" ? "websocket" : "polling",
            );
            assert.ok(handshake.url.startsWith("/?"), `unexpected handshake url ${handshake.url}`);
            assert.ok(handshake.url.includes(`q=${queryValue}`));
            assert.equal(typeof handshake.issued, "number");

            const onAnyPayload = ["alpha", 42, true, null, { nested: [1, 2, 3] }];
            const onAny = await emitWithTimeout(socket, eventName, onAnyPayload, 2000);
            assert.equal(onAny.error ?? null, null);
            assert.deepEqual(onAny.args, onAnyPayload);
            await host.waitForState(
              (current) =>
                current.scenarios.gatewayDevice.events.some(
                  (entry) => entry.socketId === socket.id && entry.event === eventName && entry.hasAck === true,
                ),
              { label: `gateway device onAny event ${eventName}` },
            );

            const fetched = await emitWithTimeout(socket, "fetch", [{ room: serial, timeoutMs: 1500 }], 2000);
            assert.equal(fetched.error ?? null, null);
            const fetchResult = fetched.args[0];
            assert.equal(fetchResult.ok, true);
            assert.equal(fetchResult.sockets.length, 1);
            const fetchedSocket = fetchResult.sockets[0];
            assert.equal(fetchedSocket.id, socket.id);
            assert.equal(fetchedSocket.isLocal, true);
            assert.equal(fetchedSocket.data.serialNumber, serial);
            assert.ok(fetchedSocket.rooms.includes(serial));
            assert.ok(fetchedSocket.rooms.includes(socket.id));
            assert.equal(fetchedSocket.handshake.query.q, queryValue);

            const serverSide = await emitWithTimeout(
              socket,
              "server-side-emit",
              [{ event: "echo", args: ["hello", { a: 1 }], ack: true, timeoutMs: 1000 }],
              2000,
            );
            assert.equal(serverSide.error ?? null, null);
            assert.deepEqual(serverSide.args[0], { ok: true, error: null, responses: [] });

            const controlServerSide = await host.postJson("/control/server-side-emit", {
              scenario: "gatewayDevice",
              event: "echo",
              args: ["from-control"],
              ack: true,
            });
            assert.equal(controlServerSide.ok, true);
            assert.deepEqual(controlServerSide.responses, []);
          } finally {
            await closeSocket(socket);
          }
        },
      );

      await runGatewayDeviceBroadcast(ctx, host, client, transport);
    }
  }
}
