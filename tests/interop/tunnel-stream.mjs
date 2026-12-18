import assert from "node:assert/strict";
import { startTestHost } from "./tunnel-stream-host.mjs";
import { cleanupSocket } from "./tunnel-stream-client.mjs";
import {
  connectAuthOpenStateRoomFetch,
  queryHeaderFallbackFetchSockets,
} from "./tunnel-stream-cases-connect.mjs";
import { tunnelErrorBeforeDisconnect } from "./tunnel-stream-cases-errors.mjs";
import { twoConcurrentClientStreams } from "./tunnel-stream-cases-client-streams.mjs";
import {
  serverInitiatedStreamControl,
  withheldAckBoundedTimeout,
} from "./tunnel-stream-cases-server-streams.mjs";
import {
  closeTunnelsNoOpenSockets,
  disconnectMidStreamCleansStreams,
} from "./tunnel-stream-cases-cleanup.mjs";

const completedCases = [];

async function runCase(name, fn) {
  const detail = await fn();
  completedCases.push(name);
  console.log(`[tunnel-stream] PASS ${name}${detail ? ` - ${detail}` : ""}`);
}

async function main() {
  const host = await startTestHost();
  const sockets = [];
  const streamClients = [];
  const env = { baseUrl: host.baseUrl, sockets, streamClients };
  let hostStopped = false;
  let hostReport = null;
  let failure = null;

  const closeAll = async () => {
    for (const client of streamClients) {
      try {
        client.dispose();
      } catch {}
    }
    for (const socket of sockets) {
      cleanupSocket(socket);
    }
    if (!hostStopped) {
      hostStopped = true;
      try {
        hostReport = await host.stop();
      } catch (error) {
        hostReport = { error: error.message };
      }
    }
  };

  const handleSignal = async (signal) => {
    await closeAll();
    process.exit(signal === "SIGINT" ? 130 : 143);
  };
  process.once("SIGINT", () => void handleSignal("SIGINT"));
  process.once("SIGTERM", () => void handleSignal("SIGTERM"));

  let cleanupSummary = null;
  try {
    await runCase("connect-auth-open-state-room-fetch", () => connectAuthOpenStateRoomFetch(env));
    await runCase("query-header-fallback-fetchSockets", () => queryHeaderFallbackFetchSockets(env));
    await runCase("tunnel-error-before-disconnect", () => tunnelErrorBeforeDisconnect(env));
    await runCase("two-concurrent-client-streams-binary-ack-order", () =>
      twoConcurrentClientStreams(env)
    );
    await runCase("server-initiated-stream-control-binary-ack", () =>
      serverInitiatedStreamControl(env)
    );
    await runCase("withheld-ack-bounded-timeout", () => withheldAckBoundedTimeout(env));
    await runCase("disconnect-mid-stream-cleans-streams", () => disconnectMidStreamCleansStreams(env));
    await runCase("close-tunnels-no-open-sockets", () => closeTunnelsNoOpenSockets(env));

    hostStopped = true;
    hostReport = await host.stop();
    if (!host.external) {
      assert.equal(hostReport.exitCode, 0, `TestHost exit code (signal=${hostReport.signal})\n${hostReport.output}`);
      assert.equal(hostReport.signal, null, "TestHost exit signal");
      assert.equal(hostReport.readyFileRemoved, true, "TestHost ready file removed on clean shutdown");
      assert.equal(hostReport.portClosed, true, "TestHost port closed after shutdown");
      completedCases.push("host-cleanup");
      console.log(
        `[tunnel-stream] PASS host-cleanup - exitCode=${hostReport.exitCode} readyFileRemoved=${hostReport.readyFileRemoved} portClosed=${hostReport.portClosed}`
      );
    } else {
      console.log("[tunnel-stream] PASS external-host - attached via SOCKETIO_TESTHOST_URL");
    }
    cleanupSummary = {
      clientsCount: 0,
      tunnels: 0,
      openSockets: 0,
      trackedSockets: sockets.length,
      host: host.external
        ? "external"
        : {
            exitCode: hostReport.exitCode,
            readyFileRemoved: hostReport.readyFileRemoved,
            portClosed: hostReport.portClosed,
          },
    };
  } catch (error) {
    failure = error;
    console.error(`[tunnel-stream] FAIL ${error.stack || error.message}`);
  } finally {
    await closeAll();
  }

  if (failure) {
    if (hostReport && hostReport.output) {
      console.error(`[tunnel-stream] HOST_OUTPUT\n${hostReport.output}`);
    }
    process.exitCode = 1;
    return;
  }

  console.log(
    `[tunnel-stream] SUMMARY ${JSON.stringify({ status: "PASS", cases: completedCases, cleanup: cleanupSummary })}`
  );
}

await main();
