import {
  assert,
  closeSocket,
  connectClient,
  emitWithTimeout,
  sleep,
  transportOptions,
  uniqueId,
  waitForTransport,
} from "./helpers.mjs";

export async function runGatewayDeviceBroadcast(ctx, host, client, transport) {
  await ctx.test(
    {
      scenario: "gateway-device",
      client: client.label,
      clientName: client.name,
      clientVersion: client.version,
      path: "/",
      transport,
      test: "rooms-broadcast-ack-fetch",
    },
    async () => {
      const serialA = uniqueId("gw-a");
      const serialB = uniqueId("gw-b");
      const room = uniqueId("gw-room");
      const receivedByB = [];
      let socketA;
      let socketB;
      try {
        socketA = await connectClient(
          client.io,
          host.baseUrl,
          { path: "/", auth: { sn: serialA, version: "2.0.0" }, ...transportOptions(transport) },
          { label: "gateway device A" },
        );
        socketB = await connectClient(
          client.io,
          host.baseUrl,
          {
            path: "/",
            auth: { sn: serialB, version: "2.0.0" },
            ...transportOptions(transport),
            setup: (created) => {
              created.on("device.cmd", (...all) => {
                const callback = all.find((item) => typeof item === "function");
                const args = all.filter((item) => typeof item !== "function");
                receivedByB.push(args);
                if (callback) callback({ ok: true, args });
              });
            },
          },
          { label: "gateway device B" },
        );
        await waitForTransport(socketA, transport);
        await waitForTransport(socketB, transport);
        await host.waitForState(
          (current) => {
            const rooms = current.scenarios.gatewayDevice.rooms;
            return (
              Array.isArray(rooms[serialA]) &&
              rooms[serialA].includes(socketA.id) &&
              Array.isArray(rooms[serialB]) &&
              rooms[serialB].includes(socketB.id)
            );
          },
          { label: "gateway device serial rooms" },
        );

        for (const [socket, label] of [
          [socketA, "A"],
          [socketB, "B"],
        ]) {
          const joined = await emitWithTimeout(socket, "join", [room], 2000);
          assert.equal(joined.error ?? null, null);
          const ack = joined.args[0];
          assert.equal(ack.ok, true);
          assert.equal(ack.room, room);
          assert.ok(ack.rooms.includes(socket.id), `join ${label} ack should include socket id`);
          assert.ok(ack.rooms.includes(room), `join ${label} ack should include custom room`);
        }
        await host.waitForState(
          (current) => {
            const members = current.scenarios.gatewayDevice.rooms[room] ?? [];
            return members.includes(socketA.id) && members.includes(socketB.id);
          },
          { label: `gateway device room members ${room}` },
        );

        const controlBroadcast = await host.postControlEmit({
          scenario: "gatewayDevice",
          room,
          except: serialA,
          event: "device.cmd",
          args: [{ n: 1 }, "two"],
          timeoutMs: 2000,
          ack: true,
        });
        assert.equal(controlBroadcast.ok, true);
        assert.equal(controlBroadcast.ack, true);
        assert.equal(controlBroadcast.success, true);
        assert.equal(controlBroadcast.timedOut, false);
        assert.equal(controlBroadcast.error, null);
        assert.equal(controlBroadcast.responses.length, 1);
        assert.deepEqual(controlBroadcast.responses[0], [
          { ok: true, args: [{ n: 1 }, "two"] },
        ]);
        assert.deepEqual(receivedByB[0], [{ n: 1 }, "two"]);

        const clientBroadcast = await emitWithTimeout(
          socketA,
          "broadcast",
          [
            {
              room,
              except: serialA,
              event: "device.cmd",
              args: [{ n: 2 }],
              timeoutMs: 2000,
            },
          ],
          3000,
        );
        assert.equal(clientBroadcast.error ?? null, null);
        const clientBroadcastAck = clientBroadcast.args[0];
        assert.equal(clientBroadcastAck.ok, true);
        assert.equal(clientBroadcastAck.success, true);
        assert.equal(clientBroadcastAck.timedOut, false);
        assert.equal(clientBroadcastAck.responses.length, 1);
        assert.deepEqual(receivedByB[1], [{ n: 2 }]);

        const controlFetch = await host.postJson("/control/fetch", {
          scenario: "gatewayDevice",
          room,
          timeoutMs: 1500,
        });
        assert.equal(controlFetch.ok, true);
        const fetchedIds = controlFetch.sockets.map((item) => item.id).sort();
        assert.deepEqual(fetchedIds, [socketA.id, socketB.id].sort());

        const left = await emitWithTimeout(socketB, "leave", [room], 2000);
        assert.equal(left.error ?? null, null);
        assert.equal(left.args[0].ok, true);
        assert.ok(!left.args[0].rooms.includes(room), "leave ack should remove room");
        await host.waitForState(
          (current) => {
            const members = current.scenarios.gatewayDevice.rooms[room] ?? [];
            return !members.includes(socketB.id);
          },
          { label: `gateway device leave room ${room}` },
        );
        await sleep(10);
      } finally {
        await closeSocket(socketA);
        await closeSocket(socketB);
      }
    },
  );
}
