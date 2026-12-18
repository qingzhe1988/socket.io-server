import http from "node:http";
import net from "node:net";

export function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export function rawHttpRequest(port, { method = "GET", path: requestPath = "/", headers = {}, body = null, timeoutMs = 10000 } = {}) {
  return new Promise((resolve, reject) => {
    const requestHeaders = { connection: "close", ...headers };
    if (body !== null) {
      requestHeaders["content-length"] = String(Buffer.byteLength(body));
    }
    const request = http.request(
      { host: "127.0.0.1", port, method, path: requestPath, headers: requestHeaders },
      (response) => {
        const chunks = [];
        response.on("data", (chunk) => chunks.push(chunk));
        response.on("end", () => {
          const buffer = Buffer.concat(chunks);
          resolve({
            status: response.statusCode,
            headers: response.headers,
            text: buffer.toString("utf8"),
            buffer,
          });
        });
      },
    );
    request.setTimeout(timeoutMs, () => request.destroy(new Error(`raw HTTP request timed out after ${timeoutMs}ms`)));
    request.on("error", reject);
    if (body !== null) request.write(body);
    request.end();
  });
}

export function getFreePort() {
  return new Promise((resolve, reject) => {
    const server = net.createServer();
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      const port = typeof address === "object" && address ? address.port : 0;
      server.close(() => resolve(port));
    });
  });
}

export function isPortOpen(port) {
  return new Promise((resolve) => {
    const socket = net.createConnection({ host: "127.0.0.1", port });
    let settled = false;
    const finish = (open) => {
      if (settled) return;
      settled = true;
      socket.destroy();
      resolve(open);
    };
    socket.setTimeout(250);
    socket.once("connect", () => finish(true));
    socket.once("timeout", () => finish(false));
    socket.once("error", () => finish(false));
  });
}

export async function waitForPortClosed(port, timeoutMs = 3000) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    if (!(await isPortOpen(port))) return true;
    if (Date.now() >= deadline) return false;
    await sleep(25);
  }
}
