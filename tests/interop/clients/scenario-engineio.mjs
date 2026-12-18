import { assert } from "./helpers.mjs";

const ALL_PATHS = [
  { path: "/", expectedMaxPayload: 100_000_000 },
  { path: "/SDTU", expectedMaxPayload: 262_144 },
  { path: "/socket.io", expectedMaxPayload: 262_144 },
  { path: "/socket-tunnel", expectedMaxPayload: 1_000_000 },
  { path: "/socket", expectedMaxPayload: 100_000_000 },
  { path: "/rpc", expectedMaxPayload: 1_000_000 },
];

async function handshake(engine, baseUrl, path, transport, { upgrade = false } = {}) {
  const socket = new engine.Socket(baseUrl, {
    path,
    transports: upgrade ? ["polling", "websocket"] : [transport],
    upgrade,
  });
  try {
    const handshakeValue = await new Promise((resolve, reject) => {
      let settled = false;
      const finish = (error, value) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        if (error) reject(error);
        else resolve(value);
      };
      const timer = setTimeout(() => finish(new Error(`engine.io handshake timed out for ${path}`)), 6000);
      socket.once("error", (error) => finish(new Error(`engine.io error: ${error?.message ?? error}`)));
      socket.once("handshake", (data) => finish(null, data));
    });
    if (upgrade) {
      await new Promise((resolve, reject) => {
        let settled = false;
        const finish = (error) => {
          if (settled) return;
          settled = true;
          clearTimeout(timer);
          if (error) reject(error);
          else resolve();
        };
        const timer = setTimeout(() => finish(new Error(`engine.io upgrade timed out for ${path}`)), 5000);
        if (socket.transport?.name === "websocket") {
          finish();
          return;
        }
        socket.once("upgrade", () => finish());
        socket.once("close", () => finish(new Error("engine.io closed before upgrade")));
      });
      assert.equal(socket.transport.name, "websocket");
    }
    return { handshake: handshakeValue, transportName: socket.transport?.name ?? null };
  } finally {
    try {
      socket.close();
    } catch {
      // Engine.IO socket cleanup.
    }
  }
}

function assertHandshakeShape(handshakeValue, expectedMaxPayload, expectedKeyOrder, label) {
  assert.deepEqual(Object.keys(handshakeValue), expectedKeyOrder, `${label} open packet key order`);
  assert.ok(typeof handshakeValue.sid === "string" && handshakeValue.sid.length > 0, `${label} sid`);
  assert.ok(Array.isArray(handshakeValue.upgrades), `${label} upgrades`);
  assert.ok(handshakeValue.pingInterval > 0, `${label} pingInterval`);
  assert.ok(handshakeValue.pingTimeout > 0, `${label} pingTimeout`);
  assert.equal(handshakeValue.maxPayload, expectedMaxPayload, `${label} maxPayload`);
}

export async function run(ctx) {
  const engine = ctx.engineClient;
  const fixture = ctx.fixture;
  const expectedKeyOrder = fixture.engineIo.openHandshake.values[0].openPacketKeyOrder;

  for (const pathCase of ALL_PATHS) {
    for (const transport of ["polling", "websocket"]) {
      await ctx.test(
        {
          scenario: "engineio",
          client: engine.label,
          clientName: engine.name,
          clientVersion: engine.version,
          path: pathCase.path,
          transport,
          test: `handshake-open-packet:${transport}`,
        },
        async () => {
          const result = await handshake(engine, ctx.hosts.all.baseUrl, pathCase.path, transport);
          assertHandshakeShape(result.handshake, pathCase.expectedMaxPayload, expectedKeyOrder, pathCase.path);
          assert.equal(result.transportName, transport);
          return { sid: result.handshake.sid, maxPayload: result.handshake.maxPayload };
        },
      );
    }
  }

  for (const path of ["/socket", "/SDTU"]) {
    await ctx.test(
      {
        scenario: "engineio",
        client: engine.label,
        clientName: engine.name,
        clientVersion: engine.version,
        path,
        transport: "polling-to-upgrade",
        test: "handshake-and-upgrade",
      },
      async () => {
        const result = await handshake(engine, ctx.hosts.all.baseUrl, path, "polling", { upgrade: true });
        assert.ok(Array.isArray(result.handshake.upgrades));
        assert.ok(result.handshake.upgrades.includes("websocket"));
        assert.equal(result.transportName, "websocket");
      },
    );
  }

  await ctx.test(
    {
      scenario: "engineio",
      client: engine.label,
      clientName: engine.name,
      clientVersion: engine.version,
      path: "/SDTU",
      transport: "polling+websocket",
      test: "terminal-mode-infinity-handshake",
    },
    async () => {
      for (const transport of ["polling", "websocket"]) {
        const result = await handshake(engine, ctx.hosts.terminal.baseUrl, "/SDTU", transport);
        assertHandshakeShape(result.handshake, null, expectedKeyOrder, `terminal ${transport}`);
      }
    },
  );

  await ctx.test(
    {
      scenario: "engineio",
      client: engine.label,
      clientName: engine.name,
      clientVersion: engine.version,
      path: "/SDTU",
      transport: "websocket",
      test: "electric-mode-1e8-handshake",
    },
    async () => {
      const result = await handshake(engine, ctx.hosts.electric.baseUrl, "/SDTU", "websocket");
      assertHandshakeShape(result.handshake, 100_000_000, expectedKeyOrder, "electric");
    },
  );

}
