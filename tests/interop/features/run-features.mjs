#!/usr/bin/env node
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { TestHost } from "../clients/testhost.mjs";

const here = path.dirname(fileURLToPath(import.meta.url));
const interopRoot = path.resolve(here, "..");
const require = createRequire(path.join(interopRoot, "package.json"));
const { io } = require("socket.io-client-4-8-4");
const { Socket: EngineSocket } = require("engine.io-client-6-6-9");

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function waitUntil(predicate, label, timeoutMs = 7000) {
  return new Promise((resolve, reject) => {
    const start = Date.now();
    const tick = () => {
      if (predicate()) {
        resolve();
        return;
      }
      if (Date.now() - start > timeoutMs) {
        reject(new Error(`Timed out waiting for ${label}`));
        return;
      }
      setTimeout(tick, 10);
    };
    tick();
  });
}

function connectOnce(url, options) {
  return new Promise((resolve, reject) => {
    const socket = io(url, options);
    let settled = false;
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      socket.close();
      reject(new Error(`connect timeout ${url}`));
    }, 6000);
    socket.once("connect", () => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve(socket);
    });
    socket.once("connect_error", (error) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      socket.close();
      reject(error);
    });
  });
}

function emitAck(socket, event, args, timeoutMs = 7000) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`${event} ack timeout`)), timeoutMs);
    socket.emit(event, ...args, (...ackArgs) => {
      clearTimeout(timer);
      resolve(ackArgs);
    });
  });
}

async function expectDenied(url, options, label) {
  const socket = io(url, options);
  try {
    let connected = false;
    let error = null;
    socket.on("connect", () => {
      connected = true;
    });
    socket.on("connect_error", (err) => {
      error = err;
    });
    await waitUntil(() => connected || error !== null, `${label} connect_error`);
    assert.equal(connected, false, `${label} must not connect`);
    assert.ok(error instanceof Error, `${label} must emit connect_error`);
  } finally {
    socket.close();
  }
}

async function run() {
  const host = await TestHost.start("features");
  const tests = [];
  const record = async (name, fn) => {
    try {
      await fn();
      tests.push({ name, ok: true });
    } catch (error) {
      tests.push({ name, ok: false, error: error?.message ?? String(error) });
    }
  };

  try {
    await record("websocket-compression-echo", async () => {
      const socket = await connectOnce(host.baseUrl, {
        path: "/socket.io/",
        transports: ["websocket"],
        upgrade: false,
        reconnection: false,
        forceNew: true,
        perMessageDeflate: { threshold: 0 },
      });
      try {
        const payload = "w".repeat(16 * 1024);
        const ack = await emitAck(socket, "echo", [payload]);
        assert.equal(ack[0], payload);
      } finally {
        socket.close();
      }
    });

    await record("polling-compression-echo", async () => {
      const socket = await connectOnce(host.baseUrl, {
        path: "/socket.io/",
        transports: ["polling"],
        upgrade: false,
        reconnection: false,
        forceNew: true,
      });
      try {
        const payload = "p".repeat(8 * 1024);
        const ack = await emitAck(socket, "echo", [payload]);
        assert.equal(ack[0], payload);
      } finally {
        socket.close();
      }
    });

    await record("connection-state-recovery-replay", async () => {
      const socket = io(host.baseUrl, {
        path: "/socket.io/",
        transports: ["websocket"],
        upgrade: false,
        reconnection: true,
        reconnectionDelay: 500,
        reconnectionDelayMax: 500,
        randomizationFactor: 0,
        reconnectionAttempts: 5,
        forceNew: true,
        timeout: 6000,
      });
      try {
        let connects = 0;
        let disconnects = 0;
        let welcome = null;
        let missed = null;
        let recoveredState = null;
        socket.on("connect", () => {
          connects += 1;
        });
        socket.on("disconnect", () => {
          disconnects += 1;
        });
        socket.on("welcome", (...args) => {
          welcome = args;
        });
        socket.on("missed", (...args) => {
          missed = args;
        });
        socket.on("recovered-state", (...args) => {
          recoveredState = args;
        });

        await waitUntil(() => connects === 1, "first connect");
        const originalId = socket.id;
        assert.equal(socket.recovered, false);
        await waitUntil(() => welcome !== null, "welcome event");
        assert.equal(welcome[0], "hello");
        assert.equal(typeof welcome[1], "string");

        socket.emit("drop");
        await waitUntil(() => disconnects >= 1, "disconnect after drop");
        await waitUntil(() => connects >= 2, "reconnect");
        assert.equal(socket.recovered, true);
        assert.equal(socket.id, originalId);
        await waitUntil(() => missed !== null, "missed event replay");
        assert.equal(missed[0], "after-drop");
        assert.equal(typeof missed[1], "string");
        await waitUntil(() => recoveredState !== null, "recovered-state event");
        assert.equal(recoveredState[0], originalId);
        assert.equal(recoveredState[1], 1);
        assert.equal(recoveredState[2], true);
      } finally {
        socket.close();
      }
    });

    await record("allow-request-rejects-polling", async () => {
      await expectDenied(
        `${host.baseUrl}/?deny=1`,
        { path: "/socket.io/", transports: ["polling"], upgrade: false, reconnection: false, forceNew: true, timeout: 3000 },
        "polling deny",
      );
    });

    await record("allow-request-rejects-websocket", async () => {
      await expectDenied(
        `${host.baseUrl}/?deny=1`,
        { path: "/socket.io/", transports: ["websocket"], upgrade: false, reconnection: false, forceNew: true, timeout: 3000 },
        "websocket deny",
      );
    });

    await record("allow-request-allows-normal", async () => {
      const socket = await connectOnce(`${host.baseUrl}/?allow=1`, {
        path: "/socket.io/",
        transports: ["websocket"],
        upgrade: false,
        reconnection: false,
        forceNew: true,
      });
      socket.close();
    });

    await record("allow-request-async-rejects", async () => {
      await expectDenied(
        `${host.baseUrl}/?deny-async=1`,
        { path: "/socket.io/", transports: ["polling"], upgrade: false, reconnection: false, forceNew: true, timeout: 3000 },
        "async allowRequest deny",
      );
    });

    await record("engine-middleware-rejects-websocket", async () => {
      await expectDenied(
        `${host.baseUrl}/?deny-middleware=1`,
        { path: "/socket.io/", transports: ["websocket"], upgrade: false, reconnection: false, forceNew: true, timeout: 3000 },
        "engine middleware deny",
      );
    });

    await record("socket-send-message", async () => {
      const socket = await connectOnce(host.baseUrl, {
        path: "/socket.io/",
        transports: ["websocket"],
        upgrade: false,
        reconnection: false,
        forceNew: true,
      });
      try {
        let received = null;
        socket.on("message", (...args) => {
          received = args;
        });
        socket.emit("send-message");
        await waitUntil(() => received !== null, "message event from socket.SendAsync");
        assert.equal(received[0], "from-send");
      } finally {
        socket.close();
      }
    });

    await record("initial-packet-engineio-message", async () => {
      const engine = new EngineSocket(host.baseUrl, {
        path: "/initial/",
        transports: ["websocket"],
        upgrade: false,
        reconnection: false,
        forceNew: true,
        perMessageDeflate: false,
      });
      try {
        let opened = false;
        let initial = null;
        const onPacket = (packet) => {
          if (packet?.type === "message" && packet.data === "hello-initial") initial = packet.data;
          if (packet?.type === "open") opened = true;
        };
        const onMessage = (data) => {
          if (data === "hello-initial") initial = data;
        };
        engine.on("packet", onPacket);
        engine.on("message", onMessage);
        await waitUntil(() => opened, "engine open");
        await waitUntil(() => initial === "hello-initial", "initialPacket message");
      } finally {
        engine.close();
      }
    });
  } finally {
    await host.stop();
  }

  const passed = tests.filter((test) => test.ok).length;
  const failed = tests.length - passed;
  process.stdout.write(`${JSON.stringify({ ok: failed === 0, passed, failed, tests }, null, 2)}\n`);
  if (failed > 0) process.exitCode = 1;
}

run().catch((error) => {
  console.error(error?.stack ?? error);
  process.exitCode = 1;
});
