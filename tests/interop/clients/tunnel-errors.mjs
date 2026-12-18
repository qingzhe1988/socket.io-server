import {
  assert,
  closeSocket,
  connectClient,
  transportOptions,
  waitFor,
  waitForEvent,
} from "./helpers.mjs";
import { tunnelAuth } from "./tunnel-auth.mjs";

async function expectTunnelError(client, host, auth, transport, message) {
  const observed = { error: null, disconnect: null };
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
          created.on("tunnel_error", (...args) => {
            observed.error = args;
          });
          created.on("disconnect", (reason) => {
            observed.disconnect = reason;
          });
        },
      },
      { timeoutMs: 5000, label: "tunnel rejected client" },
    );
    await waitFor(() => observed.error !== null && observed.disconnect !== null, {
      timeoutMs: 4000,
      label: `tunnel_error '${message}' and disconnect`,
    });
    assert.deepEqual(observed.error, [message]);
    assert.equal(observed.disconnect, "io server disconnect");
    assert.equal(socket.connected, false);
  } finally {
    await closeSocket(socket);
  }
}

export async function runTunnelErrors(ctx, host, client, transport) {
  await ctx.test(
    {
      scenario: "tunnel",
      client: client.label,
      clientName: client.name,
      clientVersion: client.version,
      path: "/socket-tunnel",
      transport,
      test: "tunnel-error-duplicate-and-denied",
    },
    async () => {
      const holderAuth = tunnelAuth();
      const subdomain = holderAuth.subdomain;
      let holder;
      try {
        let holderOpen = null;
        holder = await connectClient(
          client.io,
          host.baseUrl,
          {
            path: "/socket-tunnel",
            auth: holderAuth,
            ...transportOptions(transport),
            setup: (created) => {
              holderOpen = waitForEvent(created, "open", 4000);
            },
          },
          { label: "tunnel holder" },
        );
        await holderOpen;
        await host.waitForState(
          (current) =>
            current.scenarios.tunnel.tunnels.some((entry) => entry.socketId === holder.id),
          { label: "tunnel holder registered" },
        );

        await expectTunnelError(
          client,
          host,
          tunnelAuth({ subdomain }),
          transport,
          "Preferred subdomain unavailable",
        );
        await expectTunnelError(
          client,
          host,
          tunnelAuth({ authToken: "deny" }),
          transport,
          "Tunnel access denied",
        );
        const state = await host.getState();
        const remaining = state.scenarios.tunnel.tunnels.map((entry) => entry.socketId);
        assert.deepEqual(remaining, [holder.id]);
      } finally {
        await closeSocket(holder);
      }
      await host.waitForState(
        (current) =>
          !current.scenarios.tunnel.tunnels.some((entry) => entry.subdomain === subdomain),
        { label: `tunnel cleanup ${subdomain}` },
      );
    },
  );
}
