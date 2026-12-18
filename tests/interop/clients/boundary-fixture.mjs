import { assert } from "./helpers.mjs";

function boundaryByRequest(fixture) {
  return new Map(
    fixture.engineIo.maxPayloadBoundaries.values.map((entry) => [
      String(entry.requestedMaxHttpBufferSize),
      entry,
    ]),
  );
}

function handshakeByRequest(fixture) {
  return new Map(
    fixture.engineIo.openHandshake.values.map((entry) => [
      String(entry.requestedMaxHttpBufferSize),
      entry,
    ]),
  );
}

export async function runBoundaryFixture(ctx) {
  const fixture = ctx.fixture;
  await ctx.test(
    {
      scenario: "boundary",
      client: "fixture:node-behavior.json",
      clientName: "fixture",
      clientVersion: "node-behavior.json",
      path: "fixture",
      transport: "fixture",
      test: "maxPayload-fixture-semantics",
    },
    async () => {
      const boundaries = boundaryByRequest(fixture);
      const handshakes = handshakeByRequest(fixture);
      assert.deepEqual([...boundaries.keys()].sort(), ["100000000", "104857600", "262144", "Infinity"]);
      const live = fixture.engineIo.maxPayloadBoundaries.live;
      assert.equal(live.maxHttpBufferSize, 262_144);
      assert.equal(live.pollingPost.exact.status, 200);
      assert.equal(live.pollingPost.exact.body, "ok");
      assert.equal(live.pollingPost.oneOver.status, 413);
      assert.equal(live.pollingPost.oneOver.body, "");
      assert.equal(live.wsText.exact.accepted, true);
      assert.equal(live.wsText.oneOver.accepted, false);
      assert.equal(live.wsText.oneOver.closeCode, 1009);
      assert.equal(live.wsText.oneOver.closeReason, "");
      assert.equal(live.wsBinary.exact.accepted, true);
      assert.equal(live.wsBinary.oneOver.accepted, false);
      assert.equal(live.wsBinary.oneOver.closeCode, 1009);
      assert.equal(live.wsBinary.oneOver.closeReason, "");

      for (const limit of ["262144", "100000000", "104857600"]) {
        const entry = boundaries.get(limit);
        assert.equal(entry.isInfinity, false);
        assert.equal(entry.openHandshakeMaxPayload, Number(limit));
        assert.equal(entry.pollingPost.exactRejected, false);
        assert.equal(entry.pollingPost.oneOverRejected, true);
        assert.equal(entry.pollingPost.oneOverStatus, 413);
        assert.equal(entry.websocket.bounded, true);
        assert.equal(entry.websocket.exactAccepted, true);
        assert.equal(entry.websocket.oneOverRejected, true);
        assert.equal(handshakes.get(limit).maxPayloadJsonValue, Number(limit));
        assert.equal(handshakes.get(limit).maxPayloadSerializedAsNull, false);
      }
      const infinity = boundaries.get("Infinity");
      assert.equal(infinity.isInfinity, true);
      assert.equal(infinity.openHandshakeMaxPayload, null);
      assert.equal(infinity.pollingPost.exactRejected, false);
      assert.equal(infinity.pollingPost.oneOverRejected, false);
      assert.equal(infinity.pollingPost.exactLimit, "Number.MAX_SAFE_INTEGER");
      assert.equal(infinity.websocket.bounded, false);
      assert.equal(infinity.websocket.oneOverRejected, false);
      assert.equal(infinity.websocket.wsReceiverMaxPayloadAfterBitwiseOrZero, 0);
      assert.equal(infinity.websocket.wsServerOptionMaxPayload, "Infinity");
      const infinityHandshake = handshakes.get("Infinity");
      assert.equal(infinityHandshake.requestedMaxHttpBufferSizeIsInfinity, true);
      assert.equal(infinityHandshake.maxPayloadJsonValue, null);
      assert.equal(infinityHandshake.maxPayloadRawToken, "null");
      assert.equal(infinityHandshake.maxPayloadSerializedAsNull, true);
      for (const packet of fixture.engineIo.openHandshake.values) {
        assert.deepEqual(packet.openPacketKeyOrder, [
          "sid",
          "upgrades",
          "pingInterval",
          "pingTimeout",
          "maxPayload",
        ]);
      }
    },
  );
}
