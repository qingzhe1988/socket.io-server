import {
  assert,
  closeSocket,
  connectClient,
  emitWithTimeout,
  transportOptions,
  uniqueId,
  waitForTransport,
} from "./helpers.mjs";

const TRANSPORTS = ["websocket", "polling", "polling-to-upgrade"];

async function invoke(socket, payload) {
  const response = await emitWithTimeout(socket, "invoke", [payload], 2500);
  assert.equal(response.error ?? null, null);
  return response.args[0];
}

export async function run(ctx) {
  const host = ctx.hosts.all;

  for (const client of ctx.clients) {
    for (const transport of TRANSPORTS) {
      await ctx.test(
        {
          scenario: "rpc",
          client: client.label,
          clientName: client.name,
          clientVersion: client.version,
          path: "/rpc",
          transport,
          test: "invoke-ack-object",
        },
        async () => {
          const rci = uniqueId("rpc-run");
          let socket;
          try {
            socket = await connectClient(
              client.io,
              host.baseUrl,
              { path: "/rpc", ...transportOptions(transport) },
              { label: "rpc client" },
            );
            await waitForTransport(socket, transport);

            const echo = await invoke(socket, { $rci: rci, name: "echo", args: ["hello"] });
            assert.deepEqual(echo, { error: null, result: "hello" });

            const echoArgs = await invoke(socket, {
              $rci: rci,
              name: "echoArgs",
              args: ["a", 2, { nested: true }],
            });
            assert.deepEqual(echoArgs, { error: null, result: ["a", 2, { nested: true }] });

            const ping = await invoke(socket, { $rci: rci, name: "ping", args: [] });
            assert.deepEqual(ping, { error: null, result: "pong" });

            const sum = await invoke(socket, { $rci: rci, name: "sum", args: [1, 2, 3] });
            assert.deepEqual(sum, { error: null, result: 6 });

            const reportLike = await invoke(socket, {
              $rci: rci,
              name: "queryRawData",
              args: [{ metric: "voltage" }],
            });
            assert.deepEqual(reportLike, { error: null, result: { metric: "voltage" } });

            const missing = await invoke(socket, { $rci: rci, name: "notARealFunction", args: [] });
            assert.deepEqual(missing, {
              error: "notARealFunction is not a function",
              result: null,
            });

            const invalid = await invoke(socket, { $rci: rci, args: [] });
            assert.deepEqual(invalid, { error: "Invalid invoke payload", result: null });

            await host.waitForState(
              (current) =>
                current.scenarios.rpc.invocations.some(
                  (entry) => entry.rci === rci && entry.name === "echo" && entry.result === "hello",
                ),
              { label: "rpc invocation state" },
            );
          } finally {
            await closeSocket(socket);
          }
        },
      );
    }
  }

  const reference = ctx.reference;
  await ctx.test(
    {
      scenario: "rpc",
      client: reference.label,
      clientName: reference.name,
      clientVersion: reference.version,
      path: "/LCCR_RPC/",
      transport: "websocket",
      test: "lccr-rpc-path-alias",
    },
    async () => {
      let socket;
      try {
        socket = await connectClient(
          reference.io,
          host.baseUrl,
          { path: "/LCCR_RPC/", ...transportOptions("websocket") },
          { label: "rpc alias client" },
        );
        const result = await invoke(socket, {
          $rci: uniqueId("rpc-alias"),
          name: "echo",
          args: ["alias"],
        });
        assert.deepEqual(result, { error: null, result: "alias" });
      } finally {
        await closeSocket(socket);
      }
    },
  );
}
