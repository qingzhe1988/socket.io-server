import {
  assert,
  base64,
  closeSocket,
  connectClient,
  connectExpectError,
  emitWithTimeout,
  transportOptions,
  uniqueId,
  waitForTransport,
} from "./helpers.mjs";

const TRANSPORTS = ["websocket", "polling", "polling-to-upgrade"];
const REQUIRED_TOKEN = uniqueId("registry-token");

function headersFor(appId, appName, appUrl) {
  return {
    sai: base64(appId),
    san: base64(appName),
    sau: base64(appUrl),
  };
}

export async function run(ctx) {
  const host = ctx.hosts.all;
  await host.postJson("/control/registry/token", { token: REQUIRED_TOKEN });
  try {
    for (const client of ctx.clients) {
      for (const transport of TRANSPORTS) {
        await ctx.test(
          {
            scenario: "registry",
            client: client.label,
            clientName: client.name,
            clientVersion: client.version,
            path: "/",
            transport,
            test: "header-auth-connect-errors",
          },
          async () => {
            const appId = uniqueId("reg-app");
            const partial = await connectExpectError(client.io, host.baseUrl, {
              path: "/",
              auth: { token: REQUIRED_TOKEN, patterns: [], events: {} },
              extraHeaders: { sai: base64(appId) },
              ...transportOptions(transport),
            });
            assert.equal(partial.message, "Invalid client handshake: missing sai/san/sau headers");

            const malformed = await connectExpectError(client.io, host.baseUrl, {
              path: "/",
              auth: { token: REQUIRED_TOKEN, patterns: [], events: {} },
              extraHeaders: { sai: "!!!not-base64!!!", san: base64("App"), sau: base64("http://app") },
              ...transportOptions(transport),
            });
            assert.equal(malformed.message, "Invalid client handshake: sai/san/sau headers must be base64");

            const wrongToken = await connectExpectError(client.io, host.baseUrl, {
              path: "/",
              auth: { token: "wrong-token", patterns: [], events: {} },
              extraHeaders: headersFor(appId, "Registry App", "http://registry-app.local"),
              ...transportOptions(transport),
            });
            assert.equal(wrongToken.message, "Incorrect token");
          },
        );

        await ctx.test(
          {
            scenario: "registry",
            client: client.label,
            clientName: client.name,
            clientVersion: client.version,
            path: "/",
            transport,
            test: "header-auth-rooms-serverSideEmit-timeout-ack",
          },
          async () => {
            const appId = uniqueId("reg-app");
            const appUrl = `http://${appId}.local`;
            const token = REQUIRED_TOKEN;
            const patterns = [{ role: "matrix" }];
            const events = { channel: ["event-a", "event-b"] };
            let socket;
            try {
              socket = await connectClient(
                client.io,
                host.baseUrl,
                {
                  path: "/",
                  auth: { token, patterns, events },
                  extraHeaders: headersFor(appId, "Registry Matrix App", appUrl),
                  ...transportOptions(transport),
                },
                { label: "registry client" },
              );
              await waitForTransport(socket, transport);
              const state = await host.waitForState(
                (current) => current.scenarios.registry.services.some((item) => item.appId === appId),
                { label: `registry service ${appId}` },
              );
              const service = state.scenarios.registry.services.find((item) => item.appId === appId);
              assert.equal(service.socketId, socket.id);
              assert.equal(service.appName, "Registry Matrix App");
              assert.equal(service.appURL, appUrl);
              assert.deepEqual(service.patterns, patterns);
              assert.deepEqual(service.events, events);
              assert.ok(service.rooms.includes(appId));
              assert.ok(service.rooms.includes(socket.id));
              const registryRooms = state.scenarios.registry.rooms;
              assert.ok(Array.isArray(registryRooms[appId]) && registryRooms[appId].includes(socket.id));
              assert.equal(state.scenarios.registry.adapter.serverCount, 1);

              const ping = await emitWithTimeout(
                socket,
                "$SPE",
                [{ latency: 7, tasks: 2, events: { channel: ["updated"] } }],
                2000,
              );
              assert.equal(ping.error ?? null, null);
              assert.equal(ping.args.length, 0);
              await host.waitForState(
                (current) => {
                  const item = current.scenarios.registry.services.find((entry) => entry.appId === appId);
                  return item && item.latency === 7 && item.tasks === 2 && item.events.channel[0] === "updated";
                },
                { label: "registry $SPE update" },
              );

              const invokePacket = JSON.stringify({ $SERVICE_ID: appId });
              const direct = await emitWithTimeout(socket, "$SDIPE", [invokePacket], 2000);
              assert.equal(direct.error ?? null, null);
              assert.deepEqual(JSON.parse(direct.args[0]), [appUrl]);

              const fetchedServices = await emitWithTimeout(socket, "$FSE", [], 2000);
              assert.equal(fetchedServices.error ?? null, null);
              const servicesByApp = JSON.parse(fetchedServices.args[0]);
              assert.ok(Array.isArray(servicesByApp[appId]));
              assert.equal(servicesByApp[appId][0].socketId, socket.id);
              assert.equal(servicesByApp[appId][0].appName, "Registry Matrix App");

              const invokeEcho = await emitWithTimeout(socket, "$SIE", ['{"payload":1}'], 2000);
              assert.equal(invokeEcho.error ?? null, null);
              assert.deepEqual(invokeEcho.args, ['{"payload":1}']);
              const proxyEcho = await emitWithTimeout(socket, "$SPIE", ['{"proxy":true}'], 2000);
              assert.equal(proxyEcho.error ?? null, null);
              assert.deepEqual(proxyEcho.args, ['{"proxy":true}']);

              socket.on("$SIE", (...all) => {
                const callback = all.find((item) => typeof item === "function");
                const args = all.filter((item) => typeof item !== "function");
                if (callback) callback(args[0]);
              });
              const targeted = await host.postControlEmit({
                scenario: "registry",
                targetSocketId: socket.id,
                event: "$SIE",
                args: ['{"targeted":true}'],
                timeoutMs: 1500,
                ack: true,
              });
              assert.equal(targeted.ok, true);
              assert.equal(targeted.success, true);
              assert.equal(targeted.timedOut, false);
              assert.deepEqual(targeted.args, ['{"targeted":true}']);

              const timedOut = await host.postControlEmit({
                scenario: "registry",
                targetSocketId: socket.id,
                event: "$UNANSWERED",
                args: [],
                timeoutMs: 120,
                ack: true,
              });
              assert.equal(timedOut.ok, true);
              assert.equal(timedOut.success, false);
              assert.equal(timedOut.timedOut, true);
              assert.match(timedOut.error, /timed out/i);

              const serverSide = await host.postJson("/control/server-side-emit", {
                scenario: "registry",
                event: "echo",
                args: ["from-test"],
                ack: true,
              });
              assert.equal(serverSide.ok, true);
              assert.deepEqual(serverSide.responses, []);

              const fetched = await host.postJson("/control/fetch", {
                scenario: "registry",
                room: appId,
                timeoutMs: 1500,
              });
              assert.equal(fetched.ok, true);
              assert.equal(fetched.sockets.length, 1);
              assert.equal(fetched.sockets[0].id, socket.id);
            } finally {
              await closeSocket(socket);
            }
          },
        );
      }
    }
  } finally {
    await host.postJson("/control/registry/token", { token: "" });
  }
}
