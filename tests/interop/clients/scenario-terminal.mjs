import {
  assert,
  assertBinaryEqual,
  clientEngine,
  closeSocket,
  connectClient,
  connectExpectError,
  emitWithTimeout,
  isTimeoutError,
  transportOptions,
  uniqueId,
  waitForDisconnect,
  waitForEvent,
  waitForTransport,
} from "./helpers.mjs";

const TRANSPORTS = ["websocket", "polling", "polling-to-upgrade"];

function terminalAuth(prefix) {
  const id = uniqueId(prefix);
  return {
    configured: true,
    id,
    version: "2.0.0",
    sn: uniqueId("sn"),
    key: "terminal-key",
    bc: "SDTU",
    model: "M-TERM",
    name: `Terminal ${id}`,
    isPaused: false,
    control: true,
    automation: true,
    encrypt: { socket: false, serial: false },
  };
}

function terminalHeaders(auth) {
  return {
    "sdtu-version": auth.version,
    "sdtu-model": auth.model,
    "sdtu-id": auth.id,
    "sdtu-name": encodeURIComponent(auth.name),
    "sdtu-bc": auth.bc,
    "sdtu-sn": auth.sn,
    "sdtu-key": auth.key,
    "sdtu-configured": "true",
    "sdtu-is-paused": "false",
    "sdtu-control": "true",
    "sdtu-automation": "true",
  };
}

function terminalStateEntry(state, mode, socketId) {
  const scenario = state.scenarios[mode] ?? state.scenarios.terminal;
  return scenario.sockets.find((entry) => entry.socketId === socketId);
}

async function terminalFlow(ctx, host, scenarioName, client, transport, { includeTimeoutNegatives }) {
  const auth = terminalAuth("terminal");
  let socket;
  let cmdPromise = null;
  try {
    const invalid = await connectExpectError(client.io, host.baseUrl, {
      path: "/SDTU",
      auth: { token: "invalid", version: "2.0.0" },
      extraHeaders: { "x-sdtu-deny": "0" },
      ...transportOptions(transport),
    });
    assert.equal(invalid.message, "Device validation failed");

    socket = await connectClient(
      client.io,
      host.baseUrl,
      {
        path: "/SDTU",
        auth,
        extraHeaders: terminalHeaders(auth),
        query: { tsp: String(Date.now()) },
        ...transportOptions(transport),
        setup: (created) => {
          cmdPromise = waitForEvent(created, "CMD", 3000);
        },
      },
      { label: "terminal client" },
    );
    await waitForTransport(socket, transport);
    const clientPackets = [];
    clientEngine(socket).on("packet", (packet) => {
      clientPackets.push({
        type: packet.type,
        hasData: typeof packet.data === "string" && packet.data.length > 0,
        data: typeof packet.data === "string" ? packet.data : null,
      });
    });

    const ping = await emitWithTimeout(socket, "ping", [{ name: auth.name, sdtus: [] }], 2000);
    assert.equal(ping.error ?? null, null);
    assert.deepEqual(ping.args[0], { errno: 0, result: { status: "ok" } });

    const jsonArgs = ["alpha", 7, { nested: [1, 2] }, null];
    const echoJson = await emitWithTimeout(socket, "echo", jsonArgs, 2000);
    assert.equal(echoJson.error ?? null, null);
    assert.deepEqual(echoJson.args, jsonArgs);

    const binary = Buffer.from([0, 1, 2, 250, 251, 255]);
    const echoBinary = await emitWithTimeout(socket, "echo", [binary], 2000);
    assert.equal(echoBinary.error ?? null, null);
    assertBinaryEqual(echoBinary.args[0], binary, "terminal binary echo");

    const subscribe = await emitWithTimeout(
      socket,
      "subscribe",
      [{ type: "MESSAGE", event: "message" }],
      2000,
    );
    assert.equal(subscribe.error ?? null, null);
    assert.equal(subscribe.args[0], null);
    assert.equal(subscribe.args[1].result, true);
    assert.deepEqual(subscribe.args[1].data.data, ["MESSAGE&message"]);

    const unsubscribe = await emitWithTimeout(
      socket,
      "unsubscribe",
      [{ type: "MESSAGE", event: "message" }],
      2000,
    );
    assert.equal(unsubscribe.error ?? null, null);
    assert.deepEqual(unsubscribe.args, [null, true]);

    const clientTimeoutEvent = uniqueId("no-handler");
    const timeoutResult = await emitWithTimeout(socket, clientTimeoutEvent, ["x"], 120);
    assert.ok(isTimeoutError(timeoutResult.error), "client timeout().emit should receive timeout error");
    assert.deepEqual(timeoutResult.args, []);

    const commandPayload = { cmd: "system", action: "info", token: uniqueId("cmd") };
    socket.on("CMD", (...all) => {
      const callback = all.find((item) => typeof item === "function");
      const args = all.filter((item) => typeof item !== "function");
      if (callback) callback({ errno: 0, result: { ok: true, cmd: args[0] } });
    });
    const commandResult = await host.postControlEmit({
      scenario: scenarioName,
      targetSocketId: socket.id,
      event: "CMD",
      args: [commandPayload],
      timeoutMs: 1500,
      ack: true,
      broadcast: false,
    });
    assert.equal(commandResult.ok, true);
    assert.equal(commandResult.success, true);
    assert.equal(commandResult.timedOut, false);
    assert.equal(commandResult.args[0].errno, 0);
    assert.deepEqual(commandResult.args[0].result.cmd, commandPayload);
    await cmdPromise;

    if (includeTimeoutNegatives) {
      const serverTimeout = await host.postControlEmit({
        scenario: scenarioName,
        targetSocketId: socket.id,
        event: uniqueId("NO_ACK_CMD"),
        args: [{ ignore: true }],
        timeoutMs: 120,
        ack: true,
        broadcast: false,
      });
      assert.equal(serverTimeout.ok, true);
      assert.equal(serverTimeout.success, false);
      assert.equal(serverTimeout.timedOut, true);
      assert.match(serverTimeout.error, /timed out/i);
    }

    const state = await host.waitForState(
      (current) => {
        const entry = terminalStateEntry(current, scenarioName, socket.id);
        return (
          entry &&
          entry.connected === true &&
          entry.connPackets.some((packet) => packet.type === "message") &&
          entry.connPackets.some((packet) => packet.binary === true && packet.length === binary.length)
        );
      },
      { label: `terminal conn packets ${socket.id}` },
    );
    const entry = terminalStateEntry(state, scenarioName, socket.id);
    assert.equal(entry.auth.id, auth.id);
    assert.equal(entry.auth.sn, auth.sn);
    assert.equal(entry.auth.key, undefined, "state must not expose auth key");
    assert.ok(entry.rooms.includes(socket.id));
    assert.ok(clientPackets.some((packet) => packet.type === "message" && packet.hasData));
    assert.ok(!clientPackets.some((packet) => packet.type === "ping"));

    const disconnect = await waitForDisconnect(socket, () => socket.disconnect(), 3000);
    assert.equal(disconnect.reason, "io client disconnect");
  } finally {
    await closeSocket(socket);
  }
}

export async function run(ctx) {
  for (const client of ctx.clients) {
    for (const transport of TRANSPORTS) {
      await ctx.test(
        {
          scenario: "terminal",
          client: client.label,
          clientName: client.name,
          clientVersion: client.version,
          path: "/SDTU",
          transport,
          test: "timeout-emit-acks-conn-packets",
        },
        () =>
          terminalFlow(ctx, ctx.hosts.all, "terminal", client, transport, {
            includeTimeoutNegatives: true,
          }),
      );
    }

    await ctx.test(
      {
        scenario: "electric",
        client: client.label,
        clientName: client.name,
        clientVersion: client.version,
        path: "/SDTU",
        transport: "websocket",
        test: "electric-mode-websocket-acks-conn-packets",
      },
      () =>
        terminalFlow(ctx, ctx.hosts.electric, "electric", client, "websocket", {
          includeTimeoutNegatives: false,
        }),
    );
  }
}
