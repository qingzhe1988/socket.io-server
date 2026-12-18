import net from "node:net";

const activeChildren = new Set();
let signalHandlersInstalled = false;

export function trackChild(child) {
  activeChildren.add(child);
  child.once("exit", () => activeChildren.delete(child));
  child.once("error", () => activeChildren.delete(child));
}

export function installSignalHandlers() {
  if (signalHandlersInstalled) {
    return;
  }
  signalHandlersInstalled = true;
  for (const [signal, exitCode] of [
    ["SIGINT", 130],
    ["SIGTERM", 143],
  ]) {
    process.once(signal, () => {
      process.exitCode = exitCode;
      for (const child of activeChildren) {
        try {
          child.kill("SIGTERM");
        } catch {
          // Already exited.
        }
      }
      const killTimer = setTimeout(() => {
        for (const child of activeChildren) {
          try {
            child.kill("SIGKILL");
          } catch {
            // Already exited.
          }
        }
      }, 2000);
      killTimer.unref();
    });
  }
}

export function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export function tail(text, maxLength = 4000) {
  const trimmed = (text || "").trim();
  return trimmed.length > maxLength ? `...${trimmed.slice(-maxLength)}` : trimmed;
}

export async function assertPortFree(host, port) {
  const available = await new Promise((resolve) => {
    const server = net.createServer();
    server.once("error", () => resolve(false));
    server.listen({ host, port, exclusive: true }, () => {
      server.close(() => resolve(true));
    });
  });
  if (!available) {
    throw new Error(
      `TestHost port ${host}:${port} is already in use; refusing to launch over another process. Set SOCKETIO_PROTOCOL_PORT to a free port or stop the listener.`,
    );
  }
}

async function canConnect(host, port) {
  return new Promise((resolve) => {
    const socket = net.connect({ host, port });
    let settled = false;
    const finish = (value) => {
      if (settled) {
        return;
      }
      settled = true;
      socket.destroy();
      resolve(value);
    };
    socket.setTimeout(300, () => finish(false));
    socket.once("connect", () => finish(true));
    socket.once("error", () => finish(false));
  });
}

export async function waitForPortReleased(host, port, timeoutMs = 3000) {
  const started = Date.now();
  while (Date.now() - started <= timeoutMs) {
    if (!(await canConnect(host, port))) {
      return { released: true, elapsedMs: Date.now() - started };
    }
    await sleep(50);
  }
  return { released: false, elapsedMs: Date.now() - started };
}
