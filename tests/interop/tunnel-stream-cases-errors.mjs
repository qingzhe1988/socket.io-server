import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { controlPost, getTunnelState, STEP_TIMEOUT_MS, waitFor } from "./tunnel-stream-host.mjs";
import {
  buildTunnelAuth,
  createTunnelSocket,
  waitForTunnelRejection,
} from "./tunnel-stream-client.mjs";
import { authCallback, uniqueSubdomain } from "./tunnel-stream-cases-helpers.mjs";

export async function tunnelErrorBeforeDisconnect(env) {
  const { baseUrl, sockets, main, query } = env;
  const negatives = [
    {
      label: "duplicate",
      auth: buildTunnelAuth({ id: `dup-${randomUUID()}`, subdomain: main.subdomain }),
      expected: "Preferred subdomain unavailable",
    },
    {
      label: "deny-token",
      auth: buildTunnelAuth({
        id: `deny-${randomUUID()}`,
        subdomain: uniqueSubdomain("dn"),
        authToken: "deny",
      }),
      expected: "Tunnel access denied",
    },
    {
      label: "reject",
      auth: buildTunnelAuth({
        id: `rej-${randomUUID()}`,
        subdomain: uniqueSubdomain("rj"),
        reject: true,
      }),
      expected: "Tunnel connection rejected",
    },
    {
      label: "invalid-subdomain",
      auth: buildTunnelAuth({ id: `bad-${randomUUID()}`, subdomain: "Bad Subdomain!" }),
      expected: "Preferred subdomain unavailable",
    },
  ];
  for (const item of negatives) {
    const harness = createTunnelSocket(baseUrl, {
      label: item.label,
      auth: authCallback(item.auth),
    });
    sockets.push(harness.socket);
    const outcome = await waitForTunnelRejection(harness, item.expected);
    assert.equal(outcome.reason, "io server disconnect", `${item.label} disconnect reason`);
  }
  const state = await waitFor(async () => {
    const current = await getTunnelState(baseUrl);
    return current.clientsCount === 2 && current.tunnels.length === 2 ? current : null;
  }, STEP_TIMEOUT_MS, "state after rejected tunnels");
  assert.deepEqual(
    state.tunnels.map((entry) => entry.subdomain).sort(),
    [main.subdomain, query.subdomain].sort(),
    "rejected tunnels must not remain registered"
  );
  const fetched = await controlPost(baseUrl, "/control/fetch", {
    scenario: "tunnel",
    room: main.subdomain,
    timeoutMs: 1500,
  });
  assert.equal(fetched.sockets.length, 1, "duplicate rejection must not join subdomain room");
  return "duplicate/deny/reject/invalid-subdomain emitted tunnel_error then io server disconnect";
}
