import {
  assert,
  closeSocket,
  connectClient,
  waitForEvent,
  waitForTransport,
  transportOptions,
  uniqueId,
  uniqueSubdomain,
} from "./helpers.mjs";

const TRANSPORTS = ["websocket", "polling", "polling-to-upgrade"];

function pathCases() {
  return [
    {
      name: "root",
      path: "/",
      prepare: () => ({}),
    },
    {
      name: "router-legacy",
      path: "/SDTU",
      prepare: () => ({
        auth: { id: uniqueId("sdtu"), sn: uniqueId("sn"), key: "router-key" },
        extraHeaders: { "sdtu-id": "transport-matrix", "sdtu-version": "2.1.0" },
        query: { tsp: String(Date.now()) },
      }),
    },
    {
      name: "router-dedicated",
      path: "/socket.io",
      prepare: () => ({
        auth: { token: uniqueId("router-token") },
        extraHeaders: { "sdtu-id": "transport-matrix" },
        query: { tsp: String(Date.now()) },
      }),
    },
    {
      name: "gateway-api",
      path: "/socket",
      prepare: () => ({
        auth: { token: uniqueId("api-token"), clientType: "monitor-frame" },
      }),
    },
    {
      name: "tunnel",
      path: "/socket-tunnel",
      prepare: () => {
        const subdomain = uniqueSubdomain("tr");
        const clientId = uniqueId("tunnel");
        return {
          auth: {
            id: clientId,
            subdomain,
            hostname: "127.0.0.1",
            port: 9001,
            authToken: "local",
            tls: false,
            rewriteHost: false,
            allowWildcard: false,
            authorization: null,
            protocol: "http:",
          },
          expectedOpen: {
            subdomain,
            clientDomain: `${subdomain}.tunnel.test`,
          },
        };
      },
    },
  ];
}

export async function run(ctx) {
  const host = ctx.hosts.all;
  const paths = pathCases();

  for (const client of ctx.clients) {
    for (const pathCase of paths) {
      for (const transport of TRANSPORTS) {
        const meta = {
          scenario: "transports",
          client: client.label,
          clientName: client.name,
          clientVersion: client.version,
          path: pathCase.path,
          transport,
          test: `connect:${pathCase.name}:${transport}`,
        };
        await ctx.test(meta, async () => {
          const prepared = pathCase.prepare();
          let openPromise = null;
          const setup = (socket) => {
            if (prepared.expectedOpen) openPromise = waitForEvent(socket, "open", 4000);
          };
          let socket;
          try {
            socket = await connectClient(
              client.io,
              host.baseUrl,
              {
                path: pathCase.path,
                ...prepared,
                ...transportOptions(transport),
                setup,
              },
              { label: meta.test },
            );
            const transportName = await waitForTransport(socket, transport);
            assert.equal(socket.connected, true, "client should be connected");
            assert.ok(typeof socket.id === "string" && socket.id.length > 0, "socket.id should be set");
            if (prepared.expectedOpen) {
              const openArgs = await openPromise;
              assert.deepEqual(openArgs[0], prepared.expectedOpen);
            }
            return { socketId: socket.id, transport: transportName };
          } finally {
            await closeSocket(socket);
          }
        });
      }
    }
  }
}

export { TRANSPORTS };
