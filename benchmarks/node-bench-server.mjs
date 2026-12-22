import http from "node:http";
import path from "node:path";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const require = createRequire(path.join(root, "tests", "interop", "package.json"));
const { Server } = require("socket.io-4-8-4");

function memorySnapshot() {
  const usage = process.memoryUsage();
  return {
    rssBytes: usage.rss,
    heapUsedBytes: usage.heapUsed,
    heapTotalBytes: usage.heapTotal,
    externalBytes: usage.external,
    arrayBuffersBytes: usage.arrayBuffers,
  };
}

let memoryPeak = memorySnapshot();
setInterval(() => {
  const current = memorySnapshot();
  for (const key of Object.keys(current)) {
    if (current[key] > memoryPeak[key]) memoryPeak[key] = current[key];
  }
}, 50).unref();

const httpServer = http.createServer((req, res) => {
  if (req.url === "/health") {
    res.writeHead(200, { "content-type": "text/plain" });
    res.end("ok");
    return;
  }
  if (req.url?.startsWith("/bench-memory")) {
    const requestUrl = new URL(req.url, "http://127.0.0.1");
    const reset = requestUrl.searchParams.get("reset") === "true";
    const current = memorySnapshot();
    if (reset) {
      memoryPeak = { ...current };
    } else {
      for (const key of Object.keys(current)) {
        if (current[key] > memoryPeak[key]) memoryPeak[key] = current[key];
      }
    }
    res.writeHead(200, { "content-type": "application/json" });
    res.end(
      JSON.stringify({
        server: "node",
        ...current,
        peakRssBytes: memoryPeak.rssBytes,
        peakHeapUsedBytes: memoryPeak.heapUsedBytes,
        peakHeapTotalBytes: memoryPeak.heapTotalBytes,
        peakExternalBytes: memoryPeak.externalBytes,
        peakArrayBuffersBytes: memoryPeak.arrayBuffersBytes,
      }),
    );
    return;
  }
  res.writeHead(404);
  res.end();
});

const io = new Server(httpServer, {
  path: "/socket.io/",
  serveClient: false,
  perMessageDeflate: false,
  httpCompression: false,
  maxHttpBufferSize: 1_000_000,
});
const benchRoom = io.to("bench");

io.on("connection", (socket) => {
  socket.on("join", (room, cb) => {
    socket.join(typeof room === "string" ? room : "bench");
    if (typeof cb === "function") cb();
  });

  socket.on("echo", (...args) => {
    const cb = typeof args[args.length - 1] === "function" ? args.pop() : null;
    if (cb) cb(...args);
  });

  socket.on("broadcast", (count, payload, cb) => {
    for (let i = 0; i < count; i += 1) {
      benchRoom.emit("bench-broadcast", payload);
    }
    if (typeof cb === "function") cb();
  });
});

httpServer.listen({ port: 0, host: "127.0.0.1", backlog: 4096 }, () => {
  console.log(`BENCH_READY ${httpServer.address().port}`);
});

const shutdown = () => {
  io.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 1000).unref();
};
process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);
