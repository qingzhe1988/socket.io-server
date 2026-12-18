import { uniqueId, uniqueSubdomain } from "./helpers.mjs";

export function tunnelAuth(overrides = {}) {
  const subdomain = overrides.subdomain ?? uniqueSubdomain("tunnel");
  const id = overrides.id ?? uniqueId("tunnel-client");
  return {
    id,
    subdomain,
    hostname: "127.0.0.1",
    port: 9001,
    authToken: "local",
    tls: false,
    rewriteHost: false,
    allowWildcard: false,
    authorization: null,
    protocol: "http:",
    ...overrides,
  };
}
