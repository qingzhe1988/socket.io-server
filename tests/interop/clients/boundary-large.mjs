import {
  assert,
  assertBinaryEqual,
  closeSocket,
  connectClient,
  emitWithTimeout,
  transportOptions,
  uniqueId,
} from "./helpers.mjs";

const LARGE_BOUNDED = 1_100_000;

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

export async function runBoundaryLarge(ctx) {
  const reference = ctx.reference;

  await ctx.test(
    {
      scenario: "boundary",
      client: reference.label,
      clientName: reference.name,
      clientVersion: reference.version,
      path: "/",
      transport: "websocket",
      test: "bounds-root-1e8-accepts-1.1MB-bounded",
    },
    async () => {
      const host = ctx.hosts.all;
      let socket;
      try {
        socket = await connectClient(
          reference.io,
          host.baseUrl,
          {
            path: "/",
            auth: { sn: uniqueId("bound-1e8"), version: "2.0.0" },
            ...transportOptions("websocket"),
          },
          { label: "bounded 1e8" },
        );
        const payload = Buffer.alloc(LARGE_BOUNDED, 0x41);
        const echoed = await emitWithTimeout(socket, "echo", [payload], 6000);
        assert.equal(echoed.error ?? null, null);
        assertBinaryEqual(echoed.args[0], payload, "1e8 bounded echo");
      } finally {
        await closeSocket(socket);
      }
    },
  );

  await ctx.test(
    {
      scenario: "boundary",
      client: reference.label,
      clientName: reference.name,
      clientVersion: reference.version,
      path: "/SDTU",
      transport: "websocket",
      test: "bounds-terminal-infinity-accepts-1.1MB-bounded",
    },
    async () => {
      const host = ctx.hosts.terminal;
      let socket;
      try {
        socket = await connectClient(
          reference.io,
          host.baseUrl,
          {
            path: "/SDTU",
            auth: terminalAuth("bound-infinity"),
            ...transportOptions("websocket"),
          },
          { label: "bounded infinity" },
        );
        const payload = Buffer.alloc(LARGE_BOUNDED, 0x42);
        const echoed = await emitWithTimeout(socket, "echo", [payload], 6000);
        assert.equal(echoed.error ?? null, null);
        assertBinaryEqual(echoed.args[0], payload, "Infinity bounded echo");
      } finally {
        await closeSocket(socket);
      }
    },
  );

  await ctx.test(
    {
      scenario: "boundary",
      client: reference.label,
      clientName: reference.name,
      clientVersion: reference.version,
      path: "/SDTU",
      transport: "websocket",
      test: "bounds-electric-1e8-accepts-1.1MB-bounded",
    },
    async () => {
      const host = ctx.hosts.electric;
      let socket;
      try {
        socket = await connectClient(
          reference.io,
          host.baseUrl,
          {
            path: "/SDTU",
            auth: terminalAuth("bound-electric"),
            ...transportOptions("websocket"),
          },
          { label: "bounded electric" },
        );
        const payload = Buffer.alloc(LARGE_BOUNDED, 0x43);
        const echoed = await emitWithTimeout(socket, "echo", [payload], 6000);
        assert.equal(echoed.error ?? null, null);
        assertBinaryEqual(echoed.args[0], payload, "electric bounded echo");
      } finally {
        await closeSocket(socket);
      }
    },
  );
}
