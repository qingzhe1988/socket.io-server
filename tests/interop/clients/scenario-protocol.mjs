import {
  assert,
  assertBinaryEqual,
  closeSocket,
  connectClient,
  emitWithTimeout,
  transportOptions,
  uniqueId,
  waitForDisconnect,
  waitForEvent,
  waitForTransport,
} from "./helpers.mjs";
import { getFreePort, waitForPortClosed } from "./runtime.mjs";

const TRANSPORTS = ["websocket", "polling", "polling-to-upgrade"];

async function malformedPacketTest(ctx, host, transport) {
  const engine = ctx.engineClient;
  const auth = { id: uniqueId("term"), sn: uniqueId("sn"), version: "2.0.0" };
  const socket = new engine.Socket(host.baseUrl, {
    path: "/SDTU",
    transports: [transport === "polling-to-upgrade" ? "polling" : transport],
    upgrade: false,
  });
  let sid = null;
  try {
    await new Promise((resolve, reject) => {
      let settled = false;
      const finish = (error) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        if (error) reject(error);
        else resolve();
      };
      const timer = setTimeout(() => finish(new Error("engine.io malformed close timed out")), 6000);
      socket.on("error", () => {});
      socket.once("open", () => {
        socket.on("message", (message) => {
          if (typeof message !== "string" || !message.startsWith("0")) return;
          try {
            sid = JSON.parse(message.slice(1)).sid;
          } catch {
            return;
          }
          socket.send("not-a-valid-socketio-packet");
        });
        socket.once("close", () => finish());
        socket.send("0" + JSON.stringify(auth));
      });
    });
    assert.ok(sid, "malformed test should observe SIO connect ack sid");
    await host.waitForState(
      (current) => {
        const entry = current.scenarios.terminal.sockets.find((item) => item.socketId === sid);
        return entry && entry.connected === false && entry.disconnectReason === "parse error";
      },
      { label: `terminal parse error state ${sid}` },
    );
    const health = await host.getJson("/health");
    assert.equal(health.status, "ok");
  } finally {
    try {
      socket.close();
    } catch {
      // Engine.IO socket cleanup.
    }
  }
}

async function reconnectionTest(host, client, { url, path: returnPath, port }, transport = "websocket") {
  let socket = null;
  try {
    const ensured = await host.postJson("/control/listener/restart", {});
    assert.equal(ensured.running, true);
    assert.equal(ensured.port, port);
    assert.equal(ensured.path, returnPath);

    socket = client.io(url, {
      path: returnPath,
      transports: transport === "polling" ? ["polling"] : ["websocket"],
      upgrade: false,
      autoConnect: false,
      reconnection: true,
      reconnectionDelay: 100,
      reconnectionDelayMax: 200,
      randomizationFactor: 0,
      reconnectionAttempts: 10,
    });
    const connects = [];
    const disconnects = [];
    let reconnectAttempts = 0;
    socket.on("connect", () => connects.push(socket.id));
    socket.on("disconnect", (reason, description) => disconnects.push({ reason, description }));
    socket.io.on("reconnect_attempt", () => {
      reconnectAttempts += 1;
    });
    const firstConnect = waitForEvent(socket, "connect", 4000);
    socket.connect();
    await firstConnect;
    assert.equal(connects.length, 1);
    const firstId = connects[0];

    const disconnected = waitForEvent(socket, "disconnect", 5000);
    const paused = await host.postJson("/control/listener/pause", {});
    assert.equal(paused.paused, true);
    assert.equal(paused.running, false);
    const disconnectArgs = await disconnected;
    assert.equal(disconnectArgs[0], "transport close");
    assert.equal(await waitForPortClosed(port, 3000), true);

    const reconnected = waitForEvent(socket, "connect", 6000);
    const restarted = await host.postJson("/control/listener/restart", {});
    assert.equal(restarted.running, true);
    await reconnected;
    assert.ok(connects.length >= 2, "client should reconnect after listener restart");
    assert.notEqual(connects[connects.length - 1], firstId, "reconnected socket id should be new");
    assert.ok(reconnectAttempts >= 1, "reconnection attempt should be observed");
    assert.equal(disconnects[0].reason, "transport close");
  } finally {
    if (socket) {
      try {
        socket.removeAllListeners();
        socket.close();
      } catch {
        // Socket cleanup.
      }
    }
  }
}

export async function run(ctx) {
  const host = ctx.hosts.all;

  for (const client of ctx.clients) {
    for (const transport of TRANSPORTS) {
      await ctx.test(
        {
          scenario: "protocol",
          client: client.label,
          clientName: client.name,
          clientVersion: client.version,
          path: "/",
          transport,
          test: "multi-arg-json-binary-and-client-disconnect-reason",
        },
        async () => {
          const serial = uniqueId("proto-device");
          let socket;
          try {
            socket = await connectClient(
              client.io,
              host.baseUrl,
              {
                path: "/",
                auth: { sn: serial, version: "2.0.0" },
                ...transportOptions(transport),
              },
              { label: "protocol client" },
            );
            await waitForTransport(socket, transport);
            const args = [
              "text",
              42,
              true,
              null,
              { nested: [1, 2], flag: false },
              [3, 4, { inner: "value" }],
              Buffer.from([0, 1, 2, 253]),
              Buffer.from([9, 8, 7, 6]),
            ];
            const echoed = await emitWithTimeout(socket, "echo", args, 2500);
            assert.equal(echoed.error ?? null, null);
            assert.equal(echoed.args.length, args.length);
            assert.deepEqual(echoed.args.slice(0, 6), args.slice(0, 6));
            assertBinaryEqual(echoed.args[6], args[6], "first binary attachment");
            assertBinaryEqual(echoed.args[7], args[7], "second binary attachment");

            const disconnect = await waitForDisconnect(socket, () => socket.disconnect(), 3000);
            assert.equal(disconnect.reason, "io client disconnect");
          } finally {
            await closeSocket(socket);
          }
        },
      );
    }
  }

  const engine = ctx.engineClient;
  for (const transport of ["websocket", "polling"]) {
    await ctx.test(
      {
        scenario: "protocol",
        client: engine.label,
        clientName: engine.name,
        clientVersion: engine.version,
        path: "/SDTU",
        transport,
        test: "malformed-packet-close-parse-error",
      },
      () => malformedPacketTest(ctx, host, transport),
    );
  }

  const reference = ctx.reference;
  const port = await getFreePort();
  const returnPath = "/managed-reconnect/";
  const started = await host.postJson("/control/listener/start", {
    host: "127.0.0.1",
    port,
    path: returnPath,
  });
  if (!started.running || started.port !== port || started.path !== returnPath) {
    await host.postJson("/control/listener/stop", {}).catch(() => {});
    throw new Error(`Managed reconnection listener did not start as requested: ${JSON.stringify(started)}`);
  }
  const listener = { url: started.url, path: returnPath, port };
  try {
    for (const client of ctx.clients) {
      await ctx.test(
        {
          scenario: "protocol",
          client: client.label,
          clientName: client.name,
          clientVersion: client.version,
          path: returnPath,
          transport: "websocket",
          test: "reconnection-after-transport-close",
        },
        () => reconnectionTest(host, client, listener, "websocket"),
      );
    }

    await ctx.test(
      {
        scenario: "protocol",
        client: reference.label,
        clientName: reference.name,
        clientVersion: reference.version,
        path: returnPath,
        transport: "polling",
        test: "reconnection-polling-after-transport-close",
      },
      () => reconnectionTest(host, reference, listener, "polling"),
    );
  } finally {
    try {
      const stopped = await host.postJson("/control/listener/stop", {});
      assert.equal(stopped.running, false);
      assert.equal(await waitForPortClosed(port, 3000), true);
    } catch {
      // Preserve test failures while always releasing the managed listener.
    }
  }
}
