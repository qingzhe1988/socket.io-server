#!/usr/bin/env node
// allow: SIZE_OK — Todo 1 requires one exhaustive fixture verifier assertion table naming every required key; the bulk is pure data-driven assertions, not branching logic.
import fs from "node:fs";
import path from "node:path";
import assert from "node:assert/strict";
import {
  FIXTURES_DIR,
  NODE_BEHAVIOR_FIXTURE,
  NOTEPACK_REDIS_FIXTURE,
  getRefRoot,
  requireFrom,
} from "./lib.mjs";

const fixtureDir = process.env.SOCKETIO_FIXTURE_DIR
  ? path.resolve(process.env.SOCKETIO_FIXTURE_DIR)
  : FIXTURES_DIR;
const nodeBehaviorFile = path.join(fixtureDir, "node-behavior.json");
const notepackFile = path.join(fixtureDir, "notepack-redis-wire.json");

function parsePath(dotted) {
  const parts = [];
  let index = 0;
  while (index < dotted.length) {
    if (dotted[index] === ".") {
      index += 1;
      continue;
    }
    if (dotted[index] === "[") {
      const end = dotted.indexOf("]", index);
      if (end === -1) throw new Error(`Invalid fixture path: ${dotted}`);
      const inner = dotted.slice(index + 1, end);
      parts.push(inner.startsWith('"') ? JSON.parse(inner) : inner);
      index = end + 1;
      continue;
    }
    const start = index;
    while (index < dotted.length && dotted[index] !== "." && dotted[index] !== "[") {
      index += 1;
    }
    parts.push(dotted.slice(start, index));
  }
  return parts;
}

function getAt(label, root, dotted) {
  let current = root;
  const parts = parsePath(dotted);
  for (const part of parts) {
    if (
      current === null ||
      current === undefined ||
      (typeof current !== "object" && typeof current !== "string") ||
      !(part in Object(current))
    ) {
      throw new Error(`Missing required key "${label}:${dotted}" (segment "${part}")`);
    }
    current = current[part];
  }
  return current;
}

function eq(label, root, dotted, expected) {
  const actual = getAt(label, root, dotted);
  try {
    assert.deepStrictEqual(actual, expected);
  } catch {
    throw new Error(
      `Mismatched fixture value at "${label}:${dotted}": expected ${JSON.stringify(expected)}, got ${JSON.stringify(actual)}`
    );
  }
}

function check(label, root, dotted, predicate, description) {
  const actual = getAt(label, root, dotted);
  let ok = false;
  try {
    ok = Boolean(predicate(actual));
  } catch {
    ok = false;
  }
  if (!ok) {
    throw new Error(
      `Mismatched fixture value at "${label}:${dotted}": expected ${description}, got ${JSON.stringify(actual)}`
    );
  }
}

function requireFile(file, label) {
  if (!fs.existsSync(file)) {
    throw new Error(`Missing fixture file "${file}". Run node tests/interop/probes/run-all.mjs first.`);
  }
  const raw = fs.readFileSync(file, "utf8");
  for (const forbidden of ["/Users/", "/private/var/folders/", "/var/folders/"]) {
    if (raw.includes(forbidden)) {
      throw new Error(`Corrupt fixture path in "${file}": found forbidden absolute path fragment "${forbidden}"`);
    }
  }
  try {
    return { raw, data: JSON.parse(raw) };
  } catch (error) {
    throw new Error(`Corrupt fixture JSON in "${file}": ${error.message}`);
  }
}

function citationPattern(value) {
  return typeof value === "string" && /@\d+\.\d+\.\d+:.+:\d+(-\d+)?$/.test(value);
}

function verifyCitationArray(label, root, dotted) {
  const list = getAt(label, root, dotted);
  if (!Array.isArray(list) || list.length === 0) {
    throw new Error(`Missing source citations at "${label}:${dotted}"`);
  }
  list.forEach((item, index) => {
    if (!citationPattern(item)) {
      throw new Error(
        `Corrupt source citation at "${label}:${dotted}[${index}]": got ${JSON.stringify(item)}`
      );
    }
  });
}

function fromFixtureValue(value) {
  if (Array.isArray(value)) return value.map(fromFixtureValue);
  if (value && typeof value === "object") {
    if (value.type === "Buffer" && typeof value.hex === "string") {
      return Buffer.from(value.hex, "hex");
    }
    const out = {};
    for (const key of Object.keys(value)) out[key] = fromFixtureValue(value[key]);
    return out;
  }
  return value;
}

function verifyWireEntry(label, root, dotted, notepack) {
  const encoding = getAt(label, root, `${dotted}.encoding`);
  const entryValue = getAt(label, root, `${dotted}.value`);
  const entryHex = getAt(label, root, `${dotted}.hex`);
  if (!/^[0-9a-f]*$/.test(entryHex) || entryHex.length % 2 !== 0) {
    throw new Error(`Corrupt hex at "${label}:${dotted}.hex": ${JSON.stringify(entryHex)}`);
  }
  let decoded;
  try {
    const bytes = Buffer.from(entryHex, "hex");
    if (encoding === "json") {
      const text = getAt(label, root, `${dotted}.text`);
      if (Buffer.from(text, "utf8").toString("hex") !== entryHex) {
        throw new Error("JSON text and hex disagree");
      }
      decoded = JSON.parse(bytes.toString("utf8"));
    } else if (encoding === "msgpack") {
      const byteLength = getAt(label, root, `${dotted}.byteLength`);
      if (byteLength !== entryHex.length / 2) {
        throw new Error(`byteLength ${byteLength} != ${entryHex.length / 2}`);
      }
      decoded = notepack.decode(bytes);
    } else {
      throw new Error(`unknown encoding ${JSON.stringify(encoding)}`);
    }
  } catch (error) {
    throw new Error(`Corrupt wire bytes at "${label}:${dotted}.hex": ${error.message}`);
  }
  try {
    assert.deepStrictEqual(decoded, fromFixtureValue(entryValue));
  } catch {
    throw new Error(
      `Mismatched wire value at "${label}:${dotted}": hex decodes to ${JSON.stringify(decoded)} but value is ${JSON.stringify(entryValue)}`
    );
  }
}

function verifyNodeBehavior(data) {
  const label = "node-behavior.json";
  eq(label, data, "meta.deterministic", true);
  check(label, data, "meta.nodeVersion", (v) => typeof v === "string" && v.length > 0, "non-empty string");
  check(label, data, "meta.commands", (v) => Array.isArray(v) && v.length >= 2, "array with >=2 commands");
  eq(label, data, "referenceVersions[\"socket.io\"]", "4.8.4");
  eq(label, data, "referenceVersions[\"engine.io\"]", "6.6.13");
  eq(label, data, "referenceVersions[\"@socket.io/redis-adapter\"]", "8.3.0");
  eq(label, data, "referenceVersions[\"@socket.io/redis-adapter-8.1.0\"]", "8.1.0");
  eq(label, data, "referenceVersions[\"notepack.io\"]", "3.0.1");
  eq(label, data, "engineIo.meta.referenceVersions[\"socket.io\"]", "4.8.4");
  eq(label, data, "engineIo.meta.referenceVersions[\"engine.io\"]", "6.6.13");
  eq(label, data, "socketIo.meta.referenceVersions[\"socket.io\"]", "4.8.4");

  const citationIndex = getAt(label, data, "sourceCitationIndex");
  for (const key of Object.keys(citationIndex)) {
    verifyCitationArray(label, data, citationIndex[key]);
  }

  // Engine.IO defaults, paths and error table.
  eq(label, data, "engineIo.defaults.value.pingTimeout", 20000);
  eq(label, data, "engineIo.defaults.value.pingInterval", 25000);
  eq(label, data, "engineIo.defaults.value.upgradeTimeout", 10000);
  eq(label, data, "engineIo.defaults.value.maxHttpBufferSize", 1000000);
  eq(label, data, "engineIo.defaults.value.transports", ["polling", "websocket"]);
  eq(label, data, "engineIo.defaults.value.allowUpgrades", true);
  eq(label, data, "engineIo.defaults.value.httpCompression", { threshold: 1024 });
  eq(label, data, "engineIo.defaults.value.cors", false);
  eq(label, data, "engineIo.defaults.value.allowEIO3", false);
  eq(label, data, "engineIo.defaults.value.maxBufferedChunks", 10000);
  eq(label, data, "engineIo.defaults.value.httpRequestBodyTimeout", 30000);
  eq(label, data, "engineIo.defaults.pathComputation.defaultPath", "/engine.io/");
  eq(label, data, "engineIo.defaults.pathComputation.pathWithoutTrailingSlash", "/socket.io");
  eq(label, data, "engineIo.defaults.pathComputation.customPathWithTrailingSlash", "/SDTU/");
  eq(label, data, "engineIo.defaults.errorCodes", {
    UNKNOWN_TRANSPORT: 0,
    UNKNOWN_SID: 1,
    BAD_HANDSHAKE_METHOD: 2,
    BAD_REQUEST: 3,
    FORBIDDEN: 4,
    UNSUPPORTED_PROTOCOL_VERSION: 5,
  });
  eq(label, data, "engineIo.defaults.errorMessages", {
    0: "Transport unknown",
    1: "Session ID unknown",
    2: "Bad handshake method",
    3: "Bad request",
    4: "Forbidden",
    5: "Unsupported protocol version",
  });
  verifyCitationArray(label, data, "engineIo.defaults.sources");

  // Open handshake maxPayload serialization.
  eq(label, data, "engineIo.openHandshake.values.length", 5);
  const open = getAt(label, data, "engineIo.openHandshake.values");
  const expectedOpen = [
    ["Infinity", null, "null", "Infinity"],
    [262144, 262144, "262144", 262144],
    [1000000, 1000000, "1000000", 1000000],
    [100000000, 100000000, "100000000", 100000000],
    [104857600, 104857600, "104857600", 104857600],
  ];
  expectedOpen.forEach(([requested, maxPayload, token, wsMax], index) => {
    eq(label, data, `engineIo.openHandshake.values[${index}].requestedMaxHttpBufferSize`, requested);
    eq(label, data, `engineIo.openHandshake.values[${index}].maxPayloadJsonValue`, maxPayload);
    eq(label, data, `engineIo.openHandshake.values[${index}].maxPayloadRawToken`, token);
    eq(label, data, `engineIo.openHandshake.values[${index}].wsServerOptionMaxPayload`, wsMax);
    eq(label, data, `engineIo.openHandshake.values[${index}].httpStatus`, 200);
    eq(label, data, `engineIo.openHandshake.values[${index}].packetType`, "0");
    eq(label, data, `engineIo.openHandshake.values[${index}].openPacketKeyOrder`, [
      "sid",
      "upgrades",
      "pingInterval",
      "pingTimeout",
      "maxPayload",
    ]);
    eq(label, data, `engineIo.openHandshake.values[${index}].upgrades`, ["websocket"]);
  });
  eq(label, data, "engineIo.openHandshake.values[0].maxPayloadSerializedAsNull", true);
  check(label, data, "engineIo.openHandshake.values", (v) => open.length === 5, "5 handshake rows");
  verifyCitationArray(label, data, "engineIo.openHandshake.sources");

  // Byte-limit boundaries.
  eq(label, data, "engineIo.maxPayloadBoundaries.live.maxHttpBufferSize", 262144);
  eq(label, data, "engineIo.maxPayloadBoundaries.live.pollingPost.exact.status", 200);
  eq(label, data, "engineIo.maxPayloadBoundaries.live.pollingPost.oneOver.status", 413);
  eq(label, data, "engineIo.maxPayloadBoundaries.live.wsText.exact.accepted", true);
  eq(label, data, "engineIo.maxPayloadBoundaries.live.wsText.oneOver.closeCode", 1009);
  eq(label, data, "engineIo.maxPayloadBoundaries.live.wsBinary.exact.accepted", true);
  eq(label, data, "engineIo.maxPayloadBoundaries.live.wsBinary.oneOver.closeCode", 1009);
  const boundary = getAt(label, data, "engineIo.maxPayloadBoundaries.values");
  const expectedBoundary = [
    { requested: 262144, receiver: 262144, bounded: true, live: true },
    { requested: 100000000, receiver: 100000000, bounded: true, live: false },
    { requested: 104857600, receiver: 104857600, bounded: true, live: false },
    { requested: "Infinity", receiver: 0, bounded: false, live: false },
  ];
  expectedBoundary.forEach((row, index) => {
    const base = `engineIo.maxPayloadBoundaries.values[${index}]`;
    eq(label, data, `${base}.requestedMaxHttpBufferSize`, row.requested);
    eq(label, data, `${base}.pollingPost.exactRejected`, false);
    eq(label, data, `${base}.pollingPost.oneOverRejected`, row.bounded);
    eq(label, data, `${base}.pollingPost.oneOverStatus`, row.bounded ? 413 : null);
    eq(label, data, `${base}.websocket.wsReceiverMaxPayloadAfterBitwiseOrZero`, row.receiver);
    eq(label, data, `${base}.websocket.bounded`, row.bounded);
    eq(label, data, `${base}.websocket.exactAccepted`, true);
    eq(label, data, `${base}.websocket.oneOverRejected`, row.bounded);
    eq(label, data, `${base}.websocket.liveVerifiedExact`, row.live);
    eq(label, data, `${base}.websocket.liveVerifiedOneOver`, row.live);
  });
  eq(label, data, "engineIo.maxPayloadBoundaries.values[0].pollingPost.liveExactStatus", 200);
  eq(label, data, "engineIo.maxPayloadBoundaries.values[0].pollingPost.liveOneOverStatus", 413);
  eq(label, data, "engineIo.maxPayloadBoundaries.values[0].websocket.liveTextExactAccepted", true);
  eq(label, data, "engineIo.maxPayloadBoundaries.values[0].websocket.liveTextOneOverCloseCode", 1009);
  eq(label, data, "engineIo.maxPayloadBoundaries.values[0].websocket.liveBinaryExactAccepted", true);
  eq(label, data, "engineIo.maxPayloadBoundaries.values[0].websocket.liveBinaryOneOverCloseCode", 1009);
  eq(label, data, "engineIo.maxPayloadBoundaries.values[3].websocket.wsServerOptionMaxPayload", "Infinity");
  verifyCitationArray(label, data, "engineIo.maxPayloadBoundaries.sources");

  // Heartbeat fake-clock behavior.
  const hb = "engineIo.heartbeat";
  eq(label, data, `${hb}.pingInterval`, 25000);
  eq(label, data, `${hb}.pingTimeout`, 20000);
  eq(label, data, `${hb}.openPacketData.keyOrder`, [
    "sid",
    "upgrades",
    "pingInterval",
    "pingTimeout",
    "maxPayload",
  ]);
  eq(label, data, `${hb}.openPacketData.maxPayload`, 1000000);
  eq(label, data, `${hb}.stateBeforeInterval`, "open");
  eq(label, data, `${hb}.packetsAtInterval`, ["open", "ping"]);
  eq(label, data, `${hb}.timersAfterPing[0].delay`, 20000);
  eq(label, data, `${hb}.timersAfterPing[0].due`, 45000);
  eq(label, data, `${hb}.stateOneMsBeforeTimeout`, "open");
  eq(label, data, `${hb}.stateAtTimeout`, "closed");
  eq(label, data, `${hb}.packetsAtTimeout`, ["open", "ping"]);
  eq(label, data, `${hb}.closeEvents[0].reason`, "ping timeout");
  eq(label, data, `${hb}.noSecondPingWhileOutstanding`, true);
  eq(label, data, `${hb}.anyPacketRefresh.refreshedFlagAfterFirst`, true);
  eq(label, data, `${hb}.anyPacketRefresh.dueAfterFirstRefreshMs`, 50000);
  eq(label, data, `${hb}.anyPacketRefresh.stateAtOriginalTimeoutMs`, "open");
  eq(label, data, `${hb}.anyPacketRefresh.secondNonPongRefreshIgnored`, true);
  eq(label, data, `${hb}.anyPacketRefresh.dueAfterSecondNonPongMs`, 50000);
  eq(label, data, `${hb}.anyPacketRefresh.stateAtRefreshedTimeoutMinus1Ms`, "open");
  eq(label, data, `${hb}.anyPacketRefresh.stateAtRefreshedTimeoutMs`, "closed");
  eq(label, data, `${hb}.anyPacketRefresh.closeEvents[0].reason`, "ping timeout");
  eq(label, data, `${hb}.pongCycle.pingsBeforePong`, 1);
  eq(label, data, `${hb}.pongCycle.pingTimeoutTimerCleared`, true);
  eq(label, data, `${hb}.pongCycle.nextPingDueMs`, 50000);
  eq(label, data, `${hb}.pongCycle.pingsAtNextIntervalMinus1Ms`, 1);
  eq(label, data, `${hb}.pongCycle.pingsAtNextIntervalMs`, 2);
  eq(label, data, `${hb}.pongCycle.heartbeatEvents`, 1);
  eq(label, data, `${hb}.invalidPingInV4.state`, "closed");
  eq(label, data, `${hb}.invalidPingInV4.closes[0].reason`, "transport error");
  eq(label, data, `${hb}.invalidPingInV4.closes[0].description`, "invalid heartbeat direction");
  eq(label, data, `${hb}.serverClose.state`, "closed");
  eq(label, data, `${hb}.serverClose.closes[0].reason`, "forced close");
  verifyCitationArray(label, data, `${hb}.sources`);

  // connectTimeout source defaults and upgrade probes.
  eq(label, data, "engineIo.connectTimeout.defaultConnectTimeout", 45000);
  verifyCitationArray(label, data, "engineIo.connectTimeout.sources");
  eq(label, data, "engineIo.upgrade.probeAndUpgrade.initialUpgrades", ["websocket"]);
  eq(label, data, "engineIo.upgrade.probeAndUpgrade.probeSent", "2probe");
  eq(label, data, "engineIo.upgrade.probeAndUpgrade.probeReply", "3probe");
  eq(label, data, "engineIo.upgrade.probeAndUpgrade.pendingPollStatus", 200);
  eq(label, data, "engineIo.upgrade.probeAndUpgrade.pendingPollBody", "6");
  eq(label, data, "engineIo.upgrade.probeAndUpgrade.pendingPollContainsNoop", true);
  eq(label, data, "engineIo.upgrade.probeAndUpgrade.upgradingEventTransport", "websocket");
  eq(label, data, "engineIo.upgrade.probeAndUpgrade.upgradeEventTransport", "websocket");
  eq(label, data, "engineIo.upgrade.probeAndUpgrade.transportAfterUpgrade", "websocket");
  eq(label, data, "engineIo.upgrade.probeAndUpgrade.upgradedFlag", true);
  eq(label, data, "engineIo.upgrade.upgradeTimeout.upgradeTimeoutMs", 80);
  eq(label, data, "engineIo.upgrade.upgradeTimeout.probeReply", "3probe");
  eq(label, data, "engineIo.upgrade.upgradeTimeout.upgradePacketSent", false);
  eq(label, data, "engineIo.upgrade.upgradeTimeout.websocketCloseCode", 1005);
  eq(label, data, "engineIo.upgrade.upgradeTimeout.upgradedEventFired", false);
  eq(label, data, "engineIo.upgrade.upgradeTimeout.connectionStillOpen", true);
  eq(label, data, "engineIo.upgrade.upgradeTimeout.transportAfterTimeout", "polling");
  eq(label, data, "engineIo.upgrade.allowUpgradesFalse.initialUpgrades", []);
  verifyCitationArray(label, data, "engineIo.upgrade.sources");

  // Engine.IO option effects.
  eq(label, data, "engineIo.optionEffects.cookie.whenTrueNormalizedOption", {
    name: "io",
    path: "/",
    httpOnly: true,
    sameSite: "lax",
  });
  eq(label, data, "engineIo.optionEffects.cookie.setCookieHeaders", [
    "io=<sid>; Path=/; HttpOnly; SameSite=Lax",
  ]);
  eq(label, data, "engineIo.optionEffects.cookie.hasSetCookie", true);
  eq(label, data, "engineIo.optionEffects.cookie.whenFalseHasSetCookie", false);
  eq(label, data, "engineIo.optionEffects.perMessageDeflate.enabled.normalizedOption", {
    threshold: 1024,
  });
  eq(label, data, "engineIo.optionEffects.perMessageDeflate.enabled.clientNegotiatedExtensions", "permessage-deflate");
  eq(label, data, "engineIo.optionEffects.perMessageDeflate.disabled.normalizedOption", false);
  eq(label, data, "engineIo.optionEffects.perMessageDeflate.disabled.clientNegotiatedExtensions", "");
  eq(label, data, "engineIo.optionEffects.perMessageDeflate.enabledNegotiated", true);
  eq(label, data, "engineIo.optionEffects.perMessageDeflate.disabledNegotiated", false);
  eq(label, data, "engineIo.optionEffects.httpCompression.enabled.normalizedOption", {
    threshold: 1024,
  });
  eq(label, data, "engineIo.optionEffects.httpCompression.enabled.status", 200);
  eq(label, data, "engineIo.optionEffects.httpCompression.enabled.contentEncoding", "gzip");
  eq(label, data, "engineIo.optionEffects.httpCompression.enabled.contentType", "text/plain; charset=UTF-8");
  eq(label, data, "engineIo.optionEffects.httpCompression.enabled.decodedPacketType", "4");
  eq(label, data, "engineIo.optionEffects.httpCompression.enabled.decodedMessageLength", 2049);
  eq(label, data, "engineIo.optionEffects.httpCompression.enabled.matchesSentMessage", true);
  eq(label, data, "engineIo.optionEffects.httpCompression.disabled.normalizedOption", false);
  eq(label, data, "engineIo.optionEffects.httpCompression.disabled.contentEncoding", null);
  eq(label, data, "engineIo.optionEffects.httpCompression.disabled.matchesSentMessage", true);
  eq(label, data, "engineIo.optionEffects.httpCompression.compressedWhenEnabled", true);
  eq(label, data, "engineIo.optionEffects.httpCompression.compressedWhenDisabled", false);
  verifyCitationArray(label, data, "engineIo.optionEffects.sources");

  // Socket.IO single-socket and broadcast ack shapes.
  const a = "socketIo.acks";
  eq(label, data, `${a}.singleSocket.success.error`, null);
  eq(label, data, `${a}.singleSocket.success.args`, ["A1", "A2"]);
  eq(label, data, `${a}.singleSocket.success.acksSizeAfterCallback`, 0);
  eq(label, data, `${a}.singleSocket.timeout.error.name`, "Error");
  eq(label, data, `${a}.singleSocket.timeout.error.message`, "operation has timed out");
  eq(label, data, `${a}.singleSocket.timeout.args`, []);
  eq(label, data, `${a}.singleSocket.timeout.argCount`, 0);
  eq(label, data, `${a}.singleSocket.timeout.acksSizeAfterTimeout`, 0);
  eq(label, data, `${a}.singleSocket.emitWithAckSuccess`, "A1");
  eq(label, data, `${a}.singleSocket.emitWithAckTimeout.error.message`, "operation has timed out");
  eq(label, data, `${a}.singleSocket.emitWithAckTimeout.acksSizeAfterTimeout`, 0);
  eq(label, data, `${a}.singleSocket.emitReturnsTrue`, true);
  eq(label, data, `${a}.broadcast.allAck.error`, null);
  eq(label, data, `${a}.broadcast.allAck.responses`, ["ok", "ok"]);
  eq(label, data, `${a}.broadcast.allAck.responseCount`, 2);
  eq(label, data, `${a}.broadcast.allAck.acksSizes`, [0, 0]);
  eq(label, data, `${a}.broadcast.partialAckTimeout.error.message`, "operation has timed out");
  eq(label, data, `${a}.broadcast.partialAckTimeout.responses`, ["yes"]);
  eq(label, data, `${a}.broadcast.partialAckTimeout.responseCount`, 1);
  eq(label, data, `${a}.broadcast.partialAckTimeout.acksSizesAfterTimeout`, [0, 0]);
  eq(label, data, `${a}.broadcast.zeroRecipients.error`, null);
  eq(label, data, `${a}.broadcast.zeroRecipients.responses`, []);
  eq(label, data, `${a}.broadcast.zeroRecipients.responseCount`, 0);
  eq(label, data, `${a}.broadcast.emitReturnsTrue`, true);

  // Listeners / onAny / ack argument position.
  eq(label, data, "socketIo.listenersAndOnAny.listeners.afterOn", 2);
  eq(label, data, "socketIo.listenersAndOnAny.listeners.listenersAreSameFunctions", true);
  eq(label, data, "socketIo.listenersAndOnAny.listeners.onceListenerRegistered", 1);
  eq(label, data, "socketIo.listenersAndOnAny.listeners.afterOff", 1);
  eq(label, data, "socketIo.listenersAndOnAny.listeners.afterRemoveAllListenersEvent", 0);
  eq(label, data, "socketIo.listenersAndOnAny.listeners.afterRemoveAllListenersNoArgs", 0);
  eq(label, data, "socketIo.listenersAndOnAny.onAny.argCount", 4);
  eq(label, data, "socketIo.listenersAndOnAny.onAny.eventName", "ev");
  eq(label, data, "socketIo.listenersAndOnAny.onAny.payload", [1, "two"]);
  eq(label, data, "socketIo.listenersAndOnAny.onAny.lastArgumentIsFunction", true);
  eq(label, data, "socketIo.listenersAndOnAny.onAny.callCount", 1);
  eq(label, data, "socketIo.listenersAndOnAny.ackArgumentPosition.onAnyEventNameIndex", 0);
  eq(label, data, "socketIo.listenersAndOnAny.ackArgumentPosition.onAnyLastArgIsAckFunction", true);
  eq(label, data, "socketIo.listenersAndOnAny.ackArgumentPosition.namedListenerLastArgIsAckFunction", true);
  eq(label, data, "socketIo.listenersAndOnAny.ackArgumentPosition.ackCallbackResult", ["ok"]);
  eq(label, data, "socketIo.listenersAndOnAny.ackArgumentPosition.ackInvocationCount", 1);
  eq(label, data, "socketIo.listenersAndOnAny.ackArgumentPosition.doubleAckCallIgnored", true);
  eq(
    label,
    data,
    "socketIo.listenersAndOnAny.reservedEvents.socketEmitError.message",
    '"disconnect" is a reserved event name'
  );
  eq(
    label,
    data,
    "socketIo.listenersAndOnAny.reservedEvents.broadcastEmitError.message",
    '"connect" is a reserved event name'
  );

  // conn.packet semantics.
  eq(label, data, "socketIo.connPacket.eventName", "packet");
  eq(label, data, "socketIo.connPacket.firstMessagePacket.type", "message");
  eq(label, data, "socketIo.connPacket.firstMessagePacket.data", '2["probe","hi"]');
  eq(label, data, "socketIo.connPacket.firstMessagePacket.keys", ["type", "data"]);
  eq(label, data, "socketIo.connPacket.pongPacket.type", "pong");
  eq(label, data, "socketIo.connPacket.pongPacket.data", null);
  eq(label, data, "socketIo.connPacket.pongPacket.keys", ["type"]);
  eq(label, data, "socketIo.connPacket.observedTypes", ["message", "pong"]);
  eq(label, data, "socketIo.connPacket.includesIncomingPong", true);
  eq(label, data, "socketIo.connPacket.includesIncomingMessage", true);
  eq(label, data, "socketIo.connPacket.excludesServerPing", true);

  // fetchSockets local and RemoteSocket handshake sanitization.
  const fl = "socketIo.fetchSocketsLocal";
  eq(label, data, `${fl}.count`, 1);
  eq(label, data, `${fl}.isLocalSocket`, true);
  eq(label, data, `${fl}.constructorName`, "Socket");
  eq(label, data, `${fl}.hasOwnServerProperty`, true);
  eq(label, data, `${fl}.roomsIsSet`, true);
  eq(label, data, `${fl}.roomsNormalized`, ["<localSid>", "roomLocal"]);
  eq(label, data, `${fl}.data`, { role: "local", n: 1 });
  eq(label, data, `${fl}.handshakeKeys`, [
    "address",
    "auth",
    "headers",
    "issued",
    "query",
    "secure",
    "sessionStore",
    "time",
    "url",
    "xdomain",
  ]);
  eq(label, data, `${fl}.handshakeHasSessionStore`, true);
  eq(label, data, `${fl}.handshakeAuth`, { token: "abc" });
  eq(label, data, `${fl}.handshakeQuery`, { EIO: "4", q: "1", transport: "websocket" });
  eq(label, data, `${fl}.handshakeUrl`, "/socket.io/?q=1&EIO=4&transport=websocket");
  eq(label, data, `${fl}.handshakeAddress`, "127.0.0.1");
  eq(label, data, `${fl}.handshakeSecure`, false);
  eq(label, data, `${fl}.handshakeXdomain`, false);
  eq(label, data, `${fl}.handshakeIssuedIsNumber`, true);
  eq(label, data, `${fl}.handshakeTimeIsString`, true);
  eq(label, data, `${fl}.handshakeHeaderNames`, [
    "connection",
    "host",
    "sec-websocket-extensions",
    "sec-websocket-key",
    "sec-websocket-version",
    "upgrade",
  ]);
  const fr = "socketIo.fetchSocketsRemote";
  eq(label, data, `${fr}.local.isLocalSocket`, true);
  eq(label, data, `${fr}.local.handshakeHasSessionStore`, true);
  eq(label, data, `${fr}.remote.found`, true);
  eq(label, data, `${fr}.remote.constructorName`, "RemoteSocket");
  eq(label, data, `${fr}.remote.isRemoteSocket`, true);
  eq(label, data, `${fr}.remote.hasOwnServerProperty`, false);
  eq(label, data, `${fr}.remote.hasOperator`, true);
  eq(label, data, `${fr}.remote.operatorFlags.expectSingleResponse`, true);
  eq(label, data, `${fr}.remote.idMatchesPeerSocketId`, true);
  eq(label, data, `${fr}.remote.roomsIsSet`, true);
  eq(label, data, `${fr}.remote.roomsNormalized`, ["<remoteSid>", "roomRemote"]);
  eq(label, data, `${fr}.remote.data`, { role: "worker", n: 2 });
  eq(label, data, `${fr}.remote.handshakeKeys`, [
    "address",
    "auth",
    "headers",
    "issued",
    "query",
    "secure",
    "time",
    "url",
    "xdomain",
  ]);
  eq(label, data, `${fr}.remote.handshakeHasSessionStore`, false);
  eq(label, data, `${fr}.remote.handshakeAuth`, { token: "remote" });
  eq(label, data, `${fr}.remote.handshakeQuery`, { EIO: "4", q: "2", transport: "websocket" });
  eq(label, data, `${fr}.remote.handshakeUrl`, "/socket.io/?q=2&EIO=4&transport=websocket");
  eq(label, data, `${fr}.remote.hasJoin`, true);
  eq(label, data, `${fr}.remote.hasLeave`, true);
  eq(label, data, `${fr}.remote.hasDisconnect`, true);
  eq(label, data, `${fr}.remote.hasTimeout`, true);
  eq(label, data, `${fr}.remote.emitReturnsTrue`, true);
  eq(label, data, `${fr}.remote.emittedArgsReceivedByClient`, ["payload"]);
  eq(label, data, `${fr}.remoteFetchResponseWire.found`, true);
  eq(label, data, `${fr}.remoteFetchResponseWire.socketKeys`, ["id", "handshake", "rooms", "data"]);
  eq(label, data, `${fr}.remoteFetchResponseWire.handshakeHasSessionStore`, false);
  eq(label, data, `${fr}.remoteFetchResponseWire.rooms`, ["<remoteSid>", "roomRemote"]);
  eq(label, data, `${fr}.remoteFetchResponseWire.data`, { role: "worker", n: 2 });
  eq(label, data, `${fr}.roomFetch.count`, 1);
  eq(label, data, `${fr}.roomFetch.isRemote`, true);

  // serverSideEmit(+Ack) zero / one / multi / timeout / self-exclusion.
  const se = "socketIo.serverSideEmit";
  eq(label, data, `${se}.zeroPeers.promiseResponses`, []);
  eq(label, data, `${se}.zeroPeers.callbackForm.ret`, true);
  eq(label, data, `${se}.zeroPeers.callbackForm.err`, null);
  eq(label, data, `${se}.zeroPeers.callbackForm.responses`, []);
  eq(label, data, `${se}.zeroPeers.localHandlerCalls`, 0);
  eq(label, data, `${se}.onePeer.promiseResponses`, ["pong:x"]);
  eq(label, data, `${se}.onePeer.callbackForm.responses`, ["pong:x"]);
  eq(label, data, `${se}.onePeer.localHandlerCalls`, 0);
  eq(label, data, `${se}.onePeer.peerNotifyArgs`, ["hello"]);
  eq(label, data, `${se}.onePeer.notifyReturnTrue`, true);
  eq(label, data, `${se}.onePeer.reservedEventError.message`, '"connect" is a reserved event name');
  eq(label, data, `${se}.multiPeer.responsesSorted`, ["p2", "p3"]);
  eq(label, data, `${se}.multiPeer.responsesCount`, 2);
  eq(label, data, `${se}.multiPeer.localHandlerCalls`, 0);
  eq(label, data, `${se}.multiPeer.peerHandlerCallsSorted`, ["peer1:arg", "peer2:arg"]);
  eq(
    label,
    data,
    `${se}.timeout.noResponses.error.message`,
    "timeout reached: only 0 responses received out of 2"
  );
  eq(label, data, `${se}.timeout.noResponses.responses`, []);
  eq(label, data, `${se}.timeout.noResponses.requestsMapSizeAfter`, 0);
  eq(
    label,
    data,
    `${se}.timeout.partialResponses.error.message`,
    "timeout reached: only 1 responses received out of 2"
  );
  eq(label, data, `${se}.timeout.partialResponses.responses`, ["ok"]);
  eq(label, data, `${se}.timeout.partialResponses.requestsMapSizeAfter`, 0);

  // CORS.
  const cors = "socketIo.cors";
  eq(label, data, `${cors}.disabledDefault.handshake.status`, 200);
  eq(label, data, `${cors}.disabledDefault.handshake.headers`, {
    "content-type": "text/plain; charset=UTF-8",
  });
  eq(label, data, `${cors}.disabledDefault.preflight.status`, 400);
  eq(label, data, `${cors}.disabledDefault.preflight.body`, {
    code: 2,
    message: "Bad handshake method",
  });
  eq(label, data, `${cors}.originFalse.handshake.status`, 200);
  eq(label, data, `${cors}.originFalse.handshake.headers`, {
    "content-type": "text/plain; charset=UTF-8",
  });
  eq(label, data, `${cors}.originFalse.preflight.status`, 400);
  eq(label, data, `${cors}.wildcardWithCredentials.handshake.headers`, {
    "access-control-allow-credentials": "true",
    "access-control-allow-origin": "*",
    "content-type": "text/plain; charset=UTF-8",
  });
  eq(label, data, `${cors}.wildcardWithCredentials.preflight.status`, 204);
  eq(label, data, `${cors}.wildcardWithCredentials.preflight.headers`, {
    "access-control-allow-credentials": "true",
    "access-control-allow-headers": "x-custom",
    "access-control-allow-methods": "GET,HEAD,PUT,PATCH,POST,DELETE",
    "access-control-allow-origin": "*",
    vary: "Access-Control-Request-Headers",
  });
  eq(label, data, `${cors}.originArrayWithCredentials.allowedHandshake.headers`, {
    "access-control-allow-credentials": "true",
    "access-control-allow-origin": "https://a.example",
    "content-type": "text/plain; charset=UTF-8",
    vary: "Origin",
  });
  eq(label, data, `${cors}.originArrayWithCredentials.disallowedHandshake.headers`, {
    "access-control-allow-credentials": "true",
    "content-type": "text/plain; charset=UTF-8",
    vary: "Origin",
  });
  eq(label, data, `${cors}.originArrayWithCredentials.allowedPreflight.status`, 204);
  eq(label, data, `${cors}.originArrayWithCredentials.allowedPreflight.headers`, {
    "access-control-allow-credentials": "true",
    "access-control-allow-headers": "x-custom",
    "access-control-allow-methods": "GET,HEAD,PUT,PATCH,POST,DELETE",
    "access-control-allow-origin": "https://a.example",
    vary: "Origin, Access-Control-Request-Headers",
  });
  eq(label, data, `${cors}.originArrayWithCredentials.disallowedPreflight.status`, 204);
  eq(label, data, `${cors}.originArrayWithCredentials.disallowedPreflight.headers`, {
    "access-control-allow-credentials": "true",
    "access-control-allow-headers": "x-custom",
    "access-control-allow-methods": "GET,HEAD,PUT,PATCH,POST,DELETE",
    vary: "Origin, Access-Control-Request-Headers",
  });

  // Socket.IO option effects, connectTimeout and middleware.
  const opts = "socketIo.optionEffects";
  eq(label, data, `${opts}.serveClient.defaultGetterValue`, true);
  eq(label, data, `${opts}.serveClient.defaultStatus`, 200);
  eq(label, data, `${opts}.serveClient.defaultHeaders`, {
    "content-type": "application/javascript; charset=utf-8",
    "cache-control": "public, max-age=0",
    etag: '"4.8.4"',
  });
  eq(label, data, `${opts}.serveClient.defaultBodyStartsWith`, "/*!\n * Socket.IO v4.");
  eq(label, data, `${opts}.serveClient.defaultBodyNonEmpty`, true);
  eq(label, data, `${opts}.serveClient.falseGetterValue`, false);
  eq(label, data, `${opts}.serveClient.falseStatus`, 400);
  eq(label, data, `${opts}.serveClient.falseBody`, '{"code":0,"message":"Transport unknown"}');
  eq(label, data, `${opts}.optionPassthrough.engineOptions`, {
    cookie: { name: "io", path: "/", httpOnly: true, sameSite: "lax" },
    perMessageDeflate: { threshold: 1024 },
    httpCompression: false,
  });
  eq(label, data, `${opts}.optionPassthrough.serveClientGetter`, false);
  eq(label, data, `${opts}.optionPassthrough.setCookieHeaders`, [
    "io=<sid>; Path=/; HttpOnly; SameSite=Lax",
  ]);
  eq(label, data, `${opts}.connectTimeout.connectTimeoutMs`, 70);
  eq(label, data, `${opts}.connectTimeout.closedWithoutSioConnect`, true);
  eq(label, data, `${opts}.connectTimeout.websocketCloseCode`, 1005);
  eq(label, data, `${opts}.connectTimeout.engineClientsCountAfter`, 0);
  eq(label, data, `${opts}.connectTimeout.socketCountAfter`, 0);
  eq(label, data, `${opts}.middlewareSlowBeyondConnectTimeout.clientConnected`, false);
  eq(label, data, `${opts}.middlewareSlowBeyondConnectTimeout.serverSocketCount`, 0);
  eq(label, data, `${opts}.middlewareSlowBeyondConnectTimeout.preConnectSocketCount`, 0);
  eq(label, data, `${opts}.middlewareSlowBeyondConnectTimeout.disconnectInfo.reason`, "transport close");
  eq(label, data, `${opts}.middlewareSlowWithinConnectTimeout.connected`, true);
  eq(label, data, `${opts}.middlewareSlowWithinConnectTimeout.stillConnectedAfterConnectTimeout`, true);
  eq(label, data, `${opts}.middlewareSlowWithinConnectTimeout.serverSocketCount`, 1);
  eq(label, data, `${opts}.middlewareError.message`, "denied");
  eq(label, data, `${opts}.middlewareError.data`, { code: 7 });
  eq(label, data, `${opts}.middlewareError.isError`, true);

  verifyCitationArray(label, data, "socketIo.sources.ackAndBroadcast");
  verifyCitationArray(label, data, "socketIo.sources.listenersAndOnAny");
  verifyCitationArray(label, data, "socketIo.sources.connPacket");
  verifyCitationArray(label, data, "socketIo.sources.fetchSockets");
  verifyCitationArray(label, data, "socketIo.sources.serverSideEmit");
  verifyCitationArray(label, data, "socketIo.sources.cors");
  verifyCitationArray(label, data, "socketIo.sources.options");
  verifyCitationArray(label, data, "socketIo.sources.connectTimeoutAndMiddleware");
}

function verifyNotepackRedis(data) {
  const label = "notepack-redis-wire.json";
  const notepack = requireFrom(getRefRoot(), "notepack.io");
  eq(label, data, "meta.deterministic", true);
  eq(label, data, "meta.referenceVersions[\"socket.io\"]", "4.8.4");
  eq(label, data, "meta.referenceVersions[\"engine.io\"]", "6.6.13");
  eq(label, data, "meta.referenceVersions[\"@socket.io/redis-adapter\"]", "8.3.0");
  eq(label, data, "meta.referenceVersions[\"@socket.io/redis-adapter-8.1.0\"]", "8.1.0");
  eq(label, data, "meta.referenceVersions[\"notepack.io\"]", "3.0.1");
  verifyCitationArray(label, data, "sources.notepack");
  verifyCitationArray(label, data, "sources.redisAdapter830");
  verifyCitationArray(label, data, "sources.redisAdapter810");

  eq(label, data, "notepack.version", "3.0.1");
  const primitiveKeys = [
    "null",
    "booleanFalse",
    "booleanTrue",
    "positiveFixintZero",
    "positiveFixintOne",
    "positiveFixint127",
    "uint8_128",
    "uint16_256",
    "uint32_65536",
    "uint64_4294967296",
    "negativeFixintMinus1",
    "negativeFixintMinus32",
    "int8Minus33",
    "int16Minus129",
    "int32Minus32769",
    "int64Minus2147483649",
    "float64OnePointFive",
    "float64NegativeZeroPoint25",
    "stringEmpty",
    "stringFixstrA",
    "stringFixstr31",
    "stringStr8_32",
    "stringUtf8Multibyte",
    "arrayEmpty",
    "arrayFix",
    "array16",
    "mapEmpty",
    "mapFix",
    "map16",
    "binU8_3",
    "binU16_256",
    "mapKeyOrderPreserved",
  ];
  for (const key of primitiveKeys) {
    const base = `notepack.primitives.${key}`;
    const hexValue = getAt(label, data, `${base}.hex`);
    const length = getAt(label, data, `${base}.byteLength`);
    if (!/^[0-9a-f]*$/.test(hexValue) || hexValue.length % 2 !== 0) {
      throw new Error(`Corrupt notepack hex at "${label}:${base}.hex": ${JSON.stringify(hexValue)}`);
    }
    if (length * 2 !== hexValue.length) {
      throw new Error(
        `Mismatched byteLength at "${label}:${base}.byteLength": ${length} vs ${hexValue.length / 2}`
      );
    }
    let decoded;
    try {
      decoded = notepack.decode(Buffer.from(hexValue, "hex"));
    } catch (error) {
      throw new Error(`Corrupt notepack hex at "${label}:${base}.hex": ${error.message}`);
    }
    try {
      assert.deepStrictEqual(decoded, fromFixtureValue(getAt(label, data, `${base}.value`)));
    } catch {
      throw new Error(
        `Mismatched notepack value at "${label}:${base}": hex decodes to ${JSON.stringify(decoded)} but value is ${JSON.stringify(getAt(label, data, `${base}.value`))}`
      );
    }
  }
  const exactPrimitiveHex = {
    null: "c0",
    booleanFalse: "c2",
    booleanTrue: "c3",
    positiveFixintZero: "00",
    negativeFixintMinus1: "ff",
    float64OnePointFive: "cb3ff8000000000000",
    stringFixstrA: "a161",
    stringFixstr31Prefix: "bf",
    stringStr8_32Prefix: "d920",
    arrayFix: "9401a374776fc3c0",
    binU8_3: "c403010203",
  };
  eq(label, data, "notepack.primitives.null.hex", exactPrimitiveHex.null);
  eq(label, data, "notepack.primitives.booleanFalse.hex", exactPrimitiveHex.booleanFalse);
  eq(label, data, "notepack.primitives.booleanTrue.hex", exactPrimitiveHex.booleanTrue);
  eq(label, data, "notepack.primitives.float64OnePointFive.hex", exactPrimitiveHex.float64OnePointFive);
  eq(label, data, "notepack.primitives.stringFixstrA.hex", exactPrimitiveHex.stringFixstrA);
  eq(label, data, "notepack.primitives.arrayFix.hex", exactPrimitiveHex.arrayFix);
  eq(label, data, "notepack.primitives.binU8_3.hex", exactPrimitiveHex.binU8_3);
  check(
    label,
    data,
    "notepack.primitives.stringFixstr31.hex",
    (v) => v.startsWith("bf") && v.length === 2 + 31 * 2,
    "fixstr prefix 9f and 31 bytes"
  );
  check(
    label,
    data,
    "notepack.primitives.stringStr8_32.hex",
    (v) => v.startsWith("d920") && v.length === 4 + 32 * 2,
    "str8 prefix d920 and 32 bytes"
  );
  check(
    label,
    data,
    "notepack.primitives.array16.hex",
    (v) => v.startsWith("dc0010"),
    "array16 prefix dc0010"
  );
  check(
    label,
    data,
    "notepack.primitives.map16.hex",
    (v) => v.startsWith("de0010"),
    "map16 prefix de0010"
  );
  check(
    label,
    data,
    "notepack.primitives.binU16_256.hex",
    (v) => v.startsWith("c50100"),
    "bin16 prefix c50100"
  );
  eq(label, data, "notepack.primitives.mapKeyOrderPreserved.hex", "82a16202a16101");

  for (const key of ["basic", "withFlags", "empty"]) {
    const base = `notepack.rawOpts.${key}`;
    eq(label, data, `${base}.encoding`, "msgpack");
    verifyWireEntry(label, data, base, notepack);
  }
  eq(label, data, "channels.defaultKey", {
    key: "socket.io",
    requestChannel: "socket.io-request#/#",
    responseChannel: "socket.io-response#/#",
    broadcastChannel: "socket.io#/#",
    specificResponseChannel: "socket.io-response#/#UID000#",
    broadcastSingleRoomChannel: "socket.io#/#room1#",
    pattern: "socket.io#/#*",
  });
  eq(label, data, "channels.customKey", {
    key: "custom",
    requestChannel: "custom-request#/#",
    responseChannel: "custom-response#/#",
    broadcastChannel: "custom#/#",
    specificResponseChannel: "custom-response#/#UID000#",
    broadcastSingleRoomChannel: "custom#/#room1#",
    pattern: "custom#/#*",
  });
  eq(label, data, "options.defaults", {
    key: "socket.io",
    requestsTimeout: 5000,
    publishOnSpecificResponseChannel: false,
    parser: "notepack.io",
  });
  eq(label, data, "options.publishOnSpecificResponseChannel.falseChannel", "socket.io-response#/#");
  eq(label, data, "options.publishOnSpecificResponseChannel.trueChannel", "socket.io-response#/#UID000#");
  eq(label, data, "wireEncodingDetection.jsonWhenFirstByte", "0x7b");
  eq(label, data, "wireEncodingDetection.msgpackOtherwise", true);
  eq(label, data, "envelopeIndex.requestTypeValues", {
    0: "SOCKETS",
    1: "ALL_ROOMS",
    2: "REMOTE_JOIN",
    3: "REMOTE_LEAVE",
    4: "REMOTE_DISCONNECT",
    5: "REMOTE_FETCH",
    6: "SERVER_SIDE_EMIT",
    7: "BROADCAST",
    8: "BROADCAST_CLIENT_COUNT",
    9: "BROADCAST_ACK",
  });
  const expectedNames = getAt(label, data, "envelopeIndex.requestTypeValues");
  for (let type = 0; type <= 9; type += 1) {
    eq(label, data, `requestTypes.${type}.name`, expectedNames[type]);
  }
  verifyWireEntry(label, data, "requestTypes.0.request", notepack);
  verifyWireEntry(label, data, "requestTypes.0.response", notepack);
  verifyWireEntry(label, data, "requestTypes.1.request", notepack);
  verifyWireEntry(label, data, "requestTypes.1.response", notepack);
  for (const type of [2, 3, 4]) {
    verifyWireEntry(label, data, `requestTypes.${type}.modernRequest`, notepack);
    verifyWireEntry(label, data, `requestTypes.${type}.legacyRequest`, notepack);
    verifyWireEntry(label, data, `requestTypes.${type}.legacyResponse`, notepack);
  }
  verifyWireEntry(label, data, "requestTypes.5.request", notepack);
  verifyWireEntry(label, data, "requestTypes.5.response", notepack);
  eq(label, data, "requestTypes.5.sanitization.sessionStoreStripped", true);
  check(
    label,
    data,
    "requestTypes.5.sanitization.responseHandshakeKeys",
    (keys) => Array.isArray(keys) && !keys.includes("sessionStore") && keys.length === 9,
    "9 handshake keys without sessionStore"
  );
  verifyWireEntry(label, data, "requestTypes.6.noAckRequest", notepack);
  verifyWireEntry(label, data, "requestTypes.6.withAckRequest", notepack);
  verifyWireEntry(label, data, "requestTypes.6.ackResponse", notepack);
  verifyWireEntry(label, data, "requestTypes.7.request", notepack);
  verifyWireEntry(label, data, "requestTypes.8.response", notepack);
  verifyWireEntry(label, data, "requestTypes.9.response", notepack);
  eq(label, data, "broadcastPayload.singleRoom.expectedChannel", "socket.io#/#room1#");
  verifyWireEntry(label, data, "broadcastPayload.singleRoom.payload", notepack);
  eq(label, data, "broadcastPayload.multiRoomDedupedExcept.expectedChannel", "socket.io#/#");
  verifyWireEntry(label, data, "broadcastPayload.multiRoomDedupedExcept.payload", notepack);
  eq(label, data, "broadcastPayload.localFlagSuppressesPublish", true);

  eq(label, data, "adapterObserved[\"8.3.0\"].version", "8.3.0");
  eq(label, data, "adapterObserved[\"8.1.0\"].version", "8.1.0");
  eq(label, data, "validation.redis830MatchesCanonical", true);
  eq(label, data, "validation.redis810MatchesCanonical", true);
  eq(label, data, "validation.redis810ObservedEquals830", true);
  eq(label, data, "adapterObserved[\"8.1.0\"].parityWith830", true);
  eq(label, data, "adapterObserved[\"8.1.0\"].mismatches", []);
  check(
    label,
    data,
    "adapterObserved[\"8.1.0\"].observedDigestSha256",
    (v) => typeof v === "string" && /^[0-9a-f]{64}$/.test(v),
    "64-char sha256 hex"
  );
  eq(label, data, "adapterObserved[\"8.3.0\"].channels", {
    requestChannel: "socket.io-request#/#",
    responseChannel: "socket.io-response#/#",
    broadcastChannel: "socket.io#/#",
    specificResponseChannel: "socket.io-response#/#UID000#",
    pattern: "socket.io#/#*",
  });
  eq(label, data, "adapterObserved[\"8.3.0\"].defaultOptions", {
    requestsTimeout: 5000,
    publishOnSpecificResponseChannel: false,
    broadcastChannel: "socket.io#/#",
    requestChannel: "socket.io-request#/#",
    responseChannel: "socket.io-response#/#",
    parserIsNotepack: true,
  });
  eq(label, data, "adapterObserved[\"8.3.0\"].cases.broadcastSingleRoom[0].channel", "socket.io#/#room1#");
  assert.deepStrictEqual(
    getAt(label, data, "adapterObserved[\"8.3.0\"].cases.broadcastSingleRoom[0].entry"),
    fromFixtureValue(getAt(label, data, "broadcastPayload.singleRoom.payload"))
  );
  eq(label, data, "adapterObserved[\"8.3.0\"].cases.broadcastWithAck.ackRequestsSizeAfterTimeout", 0);
  eq(label, data, "adapterObserved[\"8.3.0\"].cases.broadcastWithAck.ackCallbackArgs", ["ack-value"]);
  eq(label, data, "adapterObserved[\"8.3.0\"].cases.remoteFetch.handshakeSessionStoreStripped", true);
  eq(label, data, "adapterObserved[\"8.3.0\"].cases.serverSideEmitWithAck.responses", ["pong"]);
  eq(label, data, "adapterObserved[\"8.3.0\"].cases.serverSideEmitNoAck.localCallsDelta", 0);
  eq(label, data, "adapterObserved[\"8.3.0\"].cases.customKeySpecificResponseChannel.channels", {
    key: "custom",
    requestChannel: "custom-request#/#",
    responseChannel: "custom-response#/#",
    broadcastChannel: "custom#/#",
    specificResponseChannel: "custom-response#/#UID000#",
    broadcastSingleRoomChannel: "custom#/#room1#",
    pattern: "custom#/#*",
  });

  // Verify the observed adapter wire entries too (hex/value consistency).
  for (const key of [
    "broadcastSingleRoom",
    "broadcastMultiRoom",
    "customKeySpecificResponseChannel",
  ]) {
    const caseValue = getAt(label, data, `adapterObserved[\"8.3.0\"].cases.${key}`);
    const messages = Array.isArray(caseValue) ? caseValue : caseValue.messages;
    messages.forEach((_, index) => {
      const pathPrefix =
        key === "customKeySpecificResponseChannel"
          ? `adapterObserved[\"8.3.0\"].cases.${key}.messages[${index}].entry`
          : `adapterObserved[\"8.3.0\"].cases.${key}[${index}].entry`;
      verifyWireEntry(label, data, pathPrefix, notepack);
    });
  }
  const ackMessages = getAt(label, data, "adapterObserved[\"8.3.0\"].cases.broadcastWithAck.messages");
  ackMessages.forEach((_, index) => {
    verifyWireEntry(
      label,
      data,
      `adapterObserved[\"8.3.0\"].cases.broadcastWithAck.messages[${index}].entry`,
      notepack
    );
  });
}

function main() {
  const nodeFixture = requireFile(nodeBehaviorFile, "node-behavior.json");
  const wireFixture = requireFile(notepackFile, "notepack-redis-wire.json");
  verifyNodeBehavior(nodeFixture.data);
  verifyNotepackRedis(wireFixture.data);
  process.stdout.write(
    `${JSON.stringify(
      {
        ok: true,
        fixtures: {
          nodeBehavior: path.basename(nodeBehaviorFile),
          notepackRedisWire: path.basename(notepackFile),
        },
      },
      null,
      2
    )}\n`
  );
}

try {
  main();
} catch (error) {
  process.stderr.write(`fixture verification failed: ${error.message}\n`);
  process.exit(1);
}
