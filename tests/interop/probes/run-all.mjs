#!/usr/bin/env node
import {
  getRefRoot,
  getRefRoot810,
  packageVersion,
  writeFixture,
  sha256File,
  NODE_BEHAVIOR_FIXTURE,
  NOTEPACK_REDIS_FIXTURE,
} from "./lib.mjs";
import { probeEngineIo } from "./probe-engineio.mjs";
import { probeSocketIo } from "./probe-socketio.mjs";
import { probeNotepackRedis } from "./probe-notepack-redis.mjs";

async function main() {
  const root = getRefRoot();
  const root810 = getRefRoot810();

  // Probes run sequentially: the engine.io heartbeat probe installs deterministic fake timers
  // on require("timers"), which must not overlap HTTP probes in the same process.
  const engineIo = await probeEngineIo(root);
  const socketIo = await probeSocketIo(root);
  const notepackRedis = await probeNotepackRedis();

  const referenceVersions = {
    "socket.io": packageVersion(root, "socket.io"),
    "engine.io": packageVersion(root, "engine.io"),
    "socket.io-parser": packageVersion(root, "socket.io-parser"),
    "engine.io-parser": packageVersion(root, "engine.io-parser"),
    "socket.io-client": packageVersion(root, "socket.io-client"),
    ws: packageVersion(root, "ws"),
    "@socket.io/redis-adapter": packageVersion(root, "@socket.io/redis-adapter"),
    "@socket.io/redis-adapter-8.1.0": packageVersion(root810, "@socket.io/redis-adapter"),
    "notepack.io": packageVersion(root, "notepack.io"),
  };

  const nodeBehavior = {
    meta: {
      generator: "tests/interop/probes/run-all.mjs",
      nodeVersion: process.version,
      referenceVersions,
      commands: [
        "SOCKETIO_NODE_REF_ROOT=<node_modules> node tests/interop/probes/run-all.mjs",
        "node tests/interop/probes/verify-fixture.mjs",
      ],
      deterministic: true,
      notes: [
        "No timestamps, ports, sids, uids, requestIds or temp paths are stored in fixture values.",
        "Timing behavior is probed with fake timers or short deterministic bounded waits; source-line citations are resolved from the local packages at generation time.",
        "Open-handshake maxPayload Infinity serializes to JSON null via JSON.stringify(Infinity); ws treats Infinity | 0 === 0 as unbounded.",
      ],
    },
    referenceVersions,
    sourceCitationIndex: {
      engineIoDefaults: "engineIo.defaults.sources",
      openHandshake: "engineIo.openHandshake.sources",
      maxPayloadBoundaries: "engineIo.maxPayloadBoundaries.sources",
      heartbeat: "engineIo.heartbeat.sources",
      connectTimeout: "engineIo.connectTimeout.sources",
      upgrade: "engineIo.upgrade.sources",
      optionEffects: "engineIo.optionEffects.sources",
      socketIoAcksAndBroadcast: "socketIo.sources.ackAndBroadcast",
      listenersAndOnAny: "socketIo.sources.listenersAndOnAny",
      connPacket: "socketIo.sources.connPacket",
      fetchSockets: "socketIo.sources.fetchSockets",
      serverSideEmit: "socketIo.sources.serverSideEmit",
      cors: "socketIo.sources.cors",
      socketIoOptions: "socketIo.sources.options",
      connectTimeoutAndMiddleware: "socketIo.sources.connectTimeoutAndMiddleware",
    },
    engineIo,
    socketIo,
  };

  writeFixture(NODE_BEHAVIOR_FIXTURE, nodeBehavior);
  writeFixture(NOTEPACK_REDIS_FIXTURE, notepackRedis);

  const summary = {
    ok: true,
    referenceVersions,
    fixtures: {
      nodeBehavior: {
        path: "tests/interop/fixtures/node-behavior.json",
        sha256: sha256File(NODE_BEHAVIOR_FIXTURE),
      },
      notepackRedisWire: {
        path: "tests/interop/fixtures/notepack-redis-wire.json",
        sha256: sha256File(NOTEPACK_REDIS_FIXTURE),
      },
    },
  };
  process.stdout.write(`${JSON.stringify(summary, null, 2)}\n`);
}

main().catch((error) => {
  process.stderr.write(`probe run failed: ${error.stack || error.message}\n`);
  process.exit(1);
});
