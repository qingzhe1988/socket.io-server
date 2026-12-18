import {
  assert,
  closeSocket,
  connectClient,
  connectExpectError,
  emitWithTimeout,
  transportOptions,
  uniqueId,
  waitForEvent,
  waitForTransport,
} from "./helpers.mjs";

const TRANSPORTS = ["websocket", "polling", "polling-to-upgrade"];
const AUTH_ERROR = "用户信息验证失败";

export async function run(ctx) {
  const host = ctx.hosts.all;

  for (const client of ctx.clients) {
    for (const transport of TRANSPORTS) {
      await ctx.test(
        {
          scenario: "gateway-api",
          client: client.label,
          clientName: client.name,
          clientVersion: client.version,
          path: "/socket",
          transport,
          test: "middleware-auth-connect-error",
        },
        async () => {
          for (const token of [uniqueId("invalid-token"), undefined]) {
            const auth = token === undefined ? {} : { token };
            const error = await connectExpectError(client.io, host.baseUrl, {
              path: "/socket",
              auth,
              ...transportOptions(transport),
            });
            assert.equal(error.message, AUTH_ERROR);
          }
        },
      );

      await ctx.test(
        {
          scenario: "gateway-api",
          client: client.label,
          clientName: client.name,
          clientVersion: client.version,
          path: "/socket",
          transport,
          test: "auth-headers-rooms-subscribe-local-emit",
        },
        async () => {
          const token = uniqueId("api-token");
          const secondToken = uniqueId("api-second");
          const headerValue = uniqueId("api-header");
          const queryValue = uniqueId("api-query");
          const localEvent = uniqueId("local-event");
          const uid = `${token}-uid`;
          let socket;
          let second;
          try {
            socket = await connectClient(
              client.io,
              host.baseUrl,
              {
                path: "/socket",
                auth: {
                  token,
                  oid: "$system",
                  clientType: "console-main",
                  account: "matrix-account",
                  name: "Matrix User",
                  loginIp: "10.0.0.8",
                },
                extraHeaders: { "x-gateway-api": headerValue },
                query: { q: queryValue },
                ...transportOptions(transport),
              },
              { label: "gateway api primary" },
            );
            await waitForTransport(socket, transport);
            const state = await host.waitForState(
              (current) => {
                const entry = current.scenarios.gatewayApi.clients.find((item) => item.socketId === socket.id);
                return Boolean(entry) && entry.rooms.includes(`MESSAGE&message&${uid}`);
              },
              { label: "gateway api default message room" },
            );
            const clientEntry = state.scenarios.gatewayApi.clients.find((item) => item.socketId === socket.id);
            assert.equal(clientEntry.data.uid, uid);
            assert.equal(clientEntry.data.clientType, "console-main");
            assert.equal(clientEntry.data.oid, "$system");
            assert.equal(clientEntry.data.isSystemAdmin, true);
            assert.equal(clientEntry.data.loginIp, "10.0.0.8");
            assert.equal(clientEntry.handshake.address, "127.0.0.1");
            assert.equal(clientEntry.handshake.auth.token, token);
            assert.equal(clientEntry.handshake.headers["x-gateway-api"], headerValue);
            assert.equal(clientEntry.handshake.query.q, queryValue);
            assert.equal(
              clientEntry.handshake.query.transport,
              transport === "websocket" ? "websocket" : "polling",
            );
            assert.equal(state.scenarios.gatewayApi.adapter.serverCount, 1);

            const subscribe = await emitWithTimeout(
              socket,
              "subscribe",
              [{ type: "DATA", event: "DATA", sn: ["sn-1", "sn-2"] }],
              2000,
            );
            assert.equal(subscribe.error ?? null, null);
            assert.equal(subscribe.args[0], null);
            const subscribeResponse = subscribe.args[1];
            assert.equal(subscribeResponse.result, true);
            assert.equal(subscribeResponse.data.res, true);
            assert.deepEqual(subscribeResponse.data.data.sort(), ["DATA&DATA&sn-1", "DATA&DATA&sn-2"]);
            await host.waitForState(
              (current) => {
                const entry = current.scenarios.gatewayApi.clients.find((item) => item.socketId === socket.id);
                return (
                  entry &&
                  entry.rooms.includes("DATA&DATA&sn-1") &&
                  entry.rooms.includes("DATA&DATA&sn-2")
                );
              },
              { label: "gateway api data rooms" },
            );

            const invalidSubscribe = await emitWithTimeout(socket, "subscribe", [{ event: "message" }], 2000);
            assert.equal(invalidSubscribe.error ?? null, null);
            assert.equal(invalidSubscribe.args[0], null);
            assert.equal(invalidSubscribe.args[1].result, false);
            assert.equal(invalidSubscribe.args[1].data, "subscribe.type is required");

            const unsubscribe = await emitWithTimeout(
              socket,
              "unsubscribe",
              [{ type: "DATA", event: "DATA", sn: ["sn-1"] }],
              2000,
            );
            assert.equal(unsubscribe.error ?? null, null);
            assert.equal(unsubscribe.args[0], null);
            assert.equal(unsubscribe.args[1], true);
            await host.waitForState(
              (current) => {
                const entry = current.scenarios.gatewayApi.clients.find((item) => item.socketId === socket.id);
                return entry && !entry.rooms.includes("DATA&DATA&sn-1") && entry.rooms.includes("DATA&DATA&sn-2");
              },
              { label: "gateway api unsubscribe room" },
            );

            const ping = await emitWithTimeout(socket, "ping", [], 2000);
            assert.equal(ping.error ?? null, null);
            assert.deepEqual(ping.args[0], { pong: true });

            let receivedPromise = null;
            second = await connectClient(
              client.io,
              host.baseUrl,
              {
                path: "/socket",
                auth: { token: secondToken, clientType: "monitor-frame" },
                ...transportOptions(transport),
                setup: (created) => {
                  receivedPromise = waitForEvent(created, localEvent, 3000);
                },
              },
              { label: "gateway api second" },
            );
            await waitForTransport(second, transport);
            const localEmit = await emitWithTimeout(
              socket,
              "local-emit",
              [localEvent, [{ id: 1, text: "local" }]],
              2000,
            );
            assert.equal(localEmit.error ?? null, null);
            assert.deepEqual(localEmit.args[0], { ok: true, emitted: true });
            const received = await receivedPromise;
            assert.deepEqual(received[0], { id: 1, text: "local" });
          } finally {
            await closeSocket(socket);
            await closeSocket(second);
          }
        },
      );
    }
  }
}
