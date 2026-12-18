import {
  assert,
  assertBinaryEqual,
  closeSocket,
  connectClient,
  emitWithTimeout,
  transportOptions,
  uniqueId,
  waitForDisconnect,
  waitForTransport,
} from "./helpers.mjs";
import { rawHttpRequest } from "./runtime.mjs";
import { runBoundaryFixture } from "./boundary-fixture.mjs";
import { runBoundaryLarge } from "./boundary-large.mjs";

const LIVE_LIMIT = 262_144;

function terminalAuth(prefix) {
  return {
    configured: true,
    id: uniqueId(prefix),
    version: "2.0.0",
    sn: uniqueId("sn"),
    key: "boundary-key",
    bc: "SDTU",
    model: "M-BOUNDARY",
    name: "Boundary Unit",
  };
}

export async function run(ctx) {
  await runBoundaryFixture(ctx);

  for (const client of ctx.clients) {
    await ctx.test(
      {
        scenario: "boundary",
        client: client.label,
        clientName: client.name,
        clientVersion: client.version,
        path: "/SDTU",
        transport: "websocket",
        test: "ws-binary-262144-exact-and-262145-one-over",
      },
      async () => {
        const host = ctx.hosts.all;
        let exactSocket;
        let overSocket;
        try {
          exactSocket = await connectClient(
            client.io,
            host.baseUrl,
            {
              path: "/SDTU",
              auth: terminalAuth("boundary-exact"),
              ...transportOptions("websocket"),
            },
            { label: "boundary exact" },
          );
          await waitForTransport(exactSocket, "websocket");
          const exactPayload = Buffer.alloc(LIVE_LIMIT, 0x61);
          const exact = await emitWithTimeout(exactSocket, "echo", [exactPayload], 4000);
          assert.equal(exact.error ?? null, null);
          assert.equal(exact.args.length, 1);
          assertBinaryEqual(exact.args[0], exactPayload, "262144 exact binary echo");
          assert.equal(exactSocket.connected, true);
          await closeSocket(exactSocket);
          exactSocket = null;

          overSocket = await connectClient(
            client.io,
            host.baseUrl,
            {
              path: "/SDTU",
              auth: terminalAuth("boundary-over"),
              ...transportOptions("websocket"),
            },
            { label: "boundary one over" },
          );
          await waitForTransport(overSocket, "websocket");
          const overPayload = Buffer.alloc(LIVE_LIMIT + 1, 0x62);
          const disconnected = await waitForDisconnect(
            overSocket,
            () => {
              overSocket.timeout(2500).emit("echo", overPayload, () => {});
            },
            5000,
          );
          assert.equal(disconnected.reason, "transport close");
          assert.equal(overSocket.connected, false);
          await closeSocket(overSocket);
          overSocket = null;
        } finally {
          await closeSocket(exactSocket);
          await closeSocket(overSocket);
        }
      },
    );
  }

  await ctx.test(
    {
      scenario: "boundary",
      client: "node:http raw-engineio-wire",
      clientName: "raw-wire",
      clientVersion: "http",
      path: "/socket.io",
      transport: "polling",
      test: "polling-262144-exact-and-262145-one-over",
    },
    async () => {
      const host = ctx.hosts.all;
      const handshakeResponse = await rawHttpRequest(host.port, {
        method: "GET",
        path: "/socket.io/?EIO=4&transport=polling",
      });
      assert.equal(handshakeResponse.status, 200);
      assert.ok(handshakeResponse.text.startsWith("0"));
      const sid = JSON.parse(handshakeResponse.text.slice(1)).sid;

      const exactBody = Buffer.alloc(LIVE_LIMIT, 0x78);
      exactBody[0] = 0x34;
      const exact = await rawHttpRequest(host.port, {
        method: "POST",
        path: `/socket.io/?EIO=4&transport=polling&sid=${encodeURIComponent(sid)}`,
        headers: { "content-type": "text/plain;charset=UTF-8" },
        body: exactBody,
      });
      assert.equal(exact.status, 200);
      assert.equal(exact.text, "ok");

      const overHandshake = await rawHttpRequest(host.port, {
        method: "GET",
        path: "/socket.io/?EIO=4&transport=polling",
      });
      assert.equal(overHandshake.status, 200);
      const overSid = JSON.parse(overHandshake.text.slice(1)).sid;
      const overBody = Buffer.alloc(LIVE_LIMIT + 1, 0x78);
      overBody[0] = 0x34;
      const over = await rawHttpRequest(host.port, {
        method: "POST",
        path: `/socket.io/?EIO=4&transport=polling&sid=${encodeURIComponent(overSid)}`,
        headers: { "content-type": "text/plain;charset=UTF-8" },
        body: overBody,
      });
      assert.equal(over.status, 413);
      assert.equal(over.text, "");
    },
  );

  await runBoundaryLarge(ctx);
}
