// Mocha entrypoint that loads an unmodified vendored protocol suite while
// redirecting only the suite's hardcoded http://localhost:3000 target origin
// (and optional base path) to the configured TestHost URL.
//
// The vendored test-suite.js files keep their assertions and URL constants
// untouched; configuration is applied through the globals that the suite's own
// node-imports.js installs (fetch, WebSocket).

const suiteKey = process.env.SOCKETIO_PROTOCOL_SUITE;
const targetRaw = process.env.SOCKETIO_PROTOCOL_TARGET_URL;

if (!suiteKey || !targetRaw) {
  throw new Error(
    "SOCKETIO_PROTOCOL_SUITE and SOCKETIO_PROTOCOL_TARGET_URL must be set by the protocol runner.",
  );
}

const suiteFiles = {
  eio: {
    nodeImports: new URL(
      "../engine.io-protocol/v4-test-suite/node-imports.js",
      import.meta.url,
    ).href,
    testSuite: new URL(
      "../engine.io-protocol/v4-test-suite/test-suite.js",
      import.meta.url,
    ).href,
  },
  sio: {
    nodeImports: new URL(
      "../socket.io-protocol/v5-test-suite/node-imports.js",
      import.meta.url,
    ).href,
    testSuite: new URL(
      "../socket.io-protocol/v5-test-suite/test-suite.js",
      import.meta.url,
    ).href,
  },
};

const files = suiteFiles[suiteKey];
if (!files) {
  throw new Error(`Unknown protocol suite '${suiteKey}'.`);
}

const target = new URL(targetRaw);
if (target.protocol !== "http:" && target.protocol !== "https:") {
  throw new Error(
    `SOCKETIO_PROTOCOL_TARGET_URL must use http:// or https:// (received '${targetRaw}').`,
  );
}

await import(files.nodeImports);

const SOURCE_HOSTNAME = "localhost";
const SOURCE_PORT = "3000";

function rewriteUrl(input) {
  if (typeof input !== "string" && !(input instanceof URL)) {
    return input;
  }
  let parsed;
  try {
    parsed = new URL(String(input));
  } catch {
    return input;
  }
  if (parsed.hostname !== SOURCE_HOSTNAME || parsed.port !== SOURCE_PORT) {
    return input;
  }

  const isWebSocket = parsed.protocol === "ws:" || parsed.protocol === "wss:";
  const targetIsTls = target.protocol === "https:";
  parsed.protocol = isWebSocket ? (targetIsTls ? "wss:" : "ws:") : target.protocol;
  parsed.host = target.host;

  const basePath = target.pathname.replace(/\/$/, "");
  if (basePath) {
    parsed.pathname = `${basePath}${parsed.pathname}`;
  }
  return parsed.href;
}

const originalFetch = globalThis.fetch;
globalThis.fetch = (input, init) => {
  if (typeof input === "string" || input instanceof URL) {
    return originalFetch(rewriteUrl(input), init);
  }
  return originalFetch(input, init);
};

const OriginalWebSocket = globalThis.WebSocket;
globalThis.WebSocket = class ProtocolTargetWebSocket extends OriginalWebSocket {
  constructor(url, protocols, options) {
    const rewritten = rewriteUrl(String(url));
    if (arguments.length <= 1) {
      super(rewritten);
    } else if (arguments.length === 2) {
      super(rewritten, protocols);
    } else {
      super(rewritten, protocols, options);
    }
  }
};

// The vendored suite's top-level `await import("./node-imports.js")` resolves to
// the same already-cached module URL, so the wrappers above stay installed.
await import(files.testSuite);
