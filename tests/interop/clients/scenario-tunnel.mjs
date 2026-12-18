import {
  assert,
  assertBinaryEqual,
  closeSocket,
  connectClient,
  emitWithTimeout,
  sleep,
  transportOptions,
  uniqueId,
  waitFor,
  waitForEvent,
  waitForTransport,
} from "./helpers.mjs";
import { tunnelAuth } from "./tunnel-auth.mjs";
import { runTunnelErrors } from "./tunnel-errors.mjs";

const TRANSPORTS = ["websocket", "polling", "polling-to-upgrade"];

export async function run(ctx) {
  const host = ctx.hosts.all;

  for (const client of ctx.clients) {
    for (const transport of TRANSPORTS) {
      await ctx.test(
        {
          scenario: "tunnel",
          client: client.label,
          clientName: client.name,
          clientVersion: client.version,
          path: "/socket-tunnel",
          transport,
          test: "open-stream-data-fetch",
        },
        async () => {
          const auth = tunnelAuth();
          const subdomain = auth.subdomain;
          const streamId = uniqueId("stream");
          const writeEvents = [];
          const streamEvents = [];
          const endEvents = [];
          let openPromise = null;
          let socket;
          try {
            socket = await connectClient(
              client.io,
              host.baseUrl,
              {
                path: "/socket-tunnel",
                auth,
                ...transportOptions(transport),
                setup: (created) => {
                  openPromise = waitForEvent(created, "open", 4000);
                  created.on("$stream", (...all) => {
                    const cb = all.find((item) => typeof item === "function");
                    const args = all.filter((item) => typeof item !== "function");
                    streamEvents.push(args);
                    if (cb) cb();
                  });
                  created.on("$stream-write", (...all) => {
                    const cb = all.find((item) => typeof item === "function");
                    const args = all.filter((item) => typeof item !== "function");
                    writeEvents.push(args);
                    if (cb) cb();
                  });
                  created.on("$stream-end", (...all) => {
                    const cb = all.find((item) => typeof item === "function");
                    const args = all.filter((item) => typeof item !== "function");
                    endEvents.push(args);
                    if (cb) cb();
                  });
                },
              },
              { label: "tunnel client" },
            );
            await waitForTransport(socket, transport);
            const open = await openPromise;
            assert.deepEqual(open[0], {
              clientDomain: `${subdomain}.tunnel.test`,
              subdomain,
            });

            const state = await host.waitForState(
              (current) =>
                current.scenarios.tunnel.tunnels.some(
                  (entry) => entry.socketId === socket.id && entry.subdomain === subdomain,
                ),
              { label: `tunnel registered ${subdomain}` },
            );
            const entry = state.scenarios.tunnel.tunnels.find((item) => item.socketId === socket.id);
            assert.ok(entry.rooms.includes(subdomain));
            assert.ok(entry.rooms.includes(socket.id));
            assert.equal(entry.data.subdomain, subdomain);
            assert.equal(entry.data.connectedServerIP, "127.0.0.1");
            assert.equal(entry.data.connectedServerPort, 9001);
            assert.equal(entry.data.hostname, "127.0.0.1");
            assert.equal(entry.data.clientId, auth.id);
            assert.equal(entry.data.protocol, "http:");
            assert.equal(entry.handshake.auth.id, auth.id);
            assert.equal(entry.handshake.auth.subdomain, subdomain);
            assert.equal(entry.handshake.auth.authToken, "local");
            assert.equal(entry.handshake.auth.hostname, "127.0.0.1");
            assert.equal(entry.handshake.auth.port, 9001);

            const fetched = await host.postJson("/control/fetch", {
              scenario: "tunnel",
              room: subdomain,
              timeoutMs: 1500,
            });
            assert.equal(fetched.ok, true);
            assert.equal(fetched.sockets.length, 1);
            assert.equal(fetched.sockets[0].id, socket.id);
            assert.equal(fetched.sockets[0].data.subdomain, subdomain);

            const openStream = await host.postJson("/control/tunnel/stream/open", {
              socketId: socket.id,
              streamId,
              event: "@SSE",
            });
            assert.equal(openStream.id, streamId);
            assert.equal(openStream.eventName, "@SSE");
            await waitFor(() => streamEvents.some((args) => args[0] === "@SSE"), {
              label: "client $stream event",
            });
            const streamEvent = streamEvents.find((args) => args[0] === "@SSE");
            assert.deepEqual(streamEvent[1], { $stream: streamId });

            const controlChunk = Buffer.from("server-chunk", "utf8");
            const controlWritePromise = host.request(
              "POST",
              "/control/tunnel/stream/write",
              {
                socketId: socket.id,
                streamId,
                dataBase64: controlChunk.toString("base64"),
                timeoutMs: 2500,
              },
              { timeoutMs: 6000 },
            );
            await waitFor(
              () =>
                writeEvents.some(
                  (args) =>
                    args[0] === streamId &&
                    args[2] === "base64" &&
                    Buffer.isBuffer(args[1]) &&
                    args[1].equals(controlChunk),
                ),
              { label: "client server-stream write" },
            );
            const controlWrite = await controlWritePromise;
            assert.equal(controlWrite.success, true);
            assert.equal(controlWrite.timedOut, false);

            const clientChunk = Buffer.from([9, 8, 7, 6, 5]);
            const clientWrite = await emitWithTimeout(
              socket,
              "$stream-write",
              [streamId, clientChunk, "buffer"],
              2500,
            );
            assert.equal(clientWrite.error ?? null, null);
            assert.deepEqual(clientWrite.args, []);
            await waitFor(
              () =>
                writeEvents.some(
                  (args) =>
                    args[0] === streamId &&
                    args[2] === "buffer" &&
                    Buffer.isBuffer(args[1]) &&
                    args[1].equals(clientChunk),
                ),
              { label: "client echo of $stream-write" },
            );
            const echoed = writeEvents.find(
              (args) => args[0] === streamId && args[2] === "buffer" && Buffer.isBuffer(args[1]),
            );
            assertBinaryEqual(echoed[1], clientChunk, "tunnel echoed chunk");

            const streamState = await host.waitForState(
              (current) => {
                const tunnel = current.scenarios.tunnel.tunnels.find((item) => item.socketId === socket.id);
                const stream = tunnel?.streams.find((item) => item.id === streamId);
                return (
                  stream &&
                  stream.writesReceived === 1 &&
                  stream.bytes === clientChunk.length &&
                  stream.serverWrites >= 2 &&
                  stream.serverAcksReceived >= 2
                );
              },
              { label: `tunnel stream state ${streamId}` },
            );
            const tunnelState = streamState.scenarios.tunnel.tunnels.find(
              (item) => item.socketId === socket.id,
            );
            assert.deepEqual(tunnelState.streams[0].errors, []);

            const ended = await host.postJson("/control/tunnel/stream/end", {
              socketId: socket.id,
              streamId,
            });
            assert.equal(ended.ok, true);
            await waitFor(() => endEvents.some((args) => args[0] === streamId), {
              label: "client $stream-end",
            });
            await host.waitForState(
              (current) => {
                const tunnel = current.scenarios.tunnel.tunnels.find((item) => item.socketId === socket.id);
                const stream = tunnel?.streams.find((item) => item.id === streamId);
                return stream && stream.ended === true;
              },
              { label: `tunnel stream ended ${streamId}` },
            );
            await sleep(10);
          } finally {
            await closeSocket(socket);
          }
        },
      );
    }

    // Tunnel consumers use WebSocket transport; tunnel_error is verified there.
    await runTunnelErrors(ctx, host, client, "websocket");
  }
}
