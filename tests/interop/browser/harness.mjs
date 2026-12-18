import { spawn, spawnSync } from "node:child_process";
import { existsSync, readFileSync, statSync, unlinkSync } from "node:fs";
import http from "node:http";
import net from "node:net";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { attachCdpNetwork } from "./cdp-network.mjs";

const HERE = dirname(fileURLToPath(import.meta.url));
export const INTEROP_DIR = resolve(HERE, "..");

export function findRepoRoot(startDir = HERE) {
  let current = startDir;
  while (true) {
    if (existsSync(join(current, "SocketIoServer.slnx"))) {
      return current;
    }
    const parent = dirname(current);
    if (parent === current) {
      throw new Error(`Could not locate SocketIoServer.slnx above ${startDir}`);
    }
    current = parent;
  }
}

function newestSourceTime(sourceDirectory) {
  let newest = 0;
  for (const pattern of ["*.cs", "*.csproj"]) {
    const result = spawnSync("find", [sourceDirectory, "-name", pattern, "-type", "f"]);
    if (result.status !== 0) {
      continue;
    }
    for (const file of result.stdout.toString().trim().split("\n")) {
      if (!file || file.includes("/obj/") || file.includes("/bin/")) {
        continue;
      }
      newest = Math.max(newest, statSync(file).mtimeMs);
    }
  }
  return newest;
}

export function ensureTestHostBuilt(
  root,
  dotnetBin = process.env.SOCKETIO_DOTNET_BIN || "dotnet",
) {
  const projectDir = join(root, "tests", "SocketIoServer.TestHost");
  const dll = join(projectDir, "bin", "Debug", "net10.0", "SocketIoServer.TestHost.dll");
  if (existsSync(dll) && newestSourceTime(projectDir) <= statSync(dll).mtimeMs) {
    return dll;
  }
  const result = spawnSync(
    dotnetBin,
    [
      "build",
      join(projectDir, "SocketIoServer.TestHost.csproj"),
      "-c",
      "Debug",
      "--nologo",
      "-v",
      "quiet",
    ],
    { cwd: root, encoding: "utf8", timeout: 180000 },
  );
  if (result.error || result.status !== 0 || !existsSync(dll)) {
    throw new Error(
      `Failed to build TestHost (${result.error?.message || `exit ${result.status}`}): ${result.stdout || ""}${result.stderr || ""}`,
    );
  }
  return dll;
}

function appendBounded(target, chunk) {
  target.text += chunk.toString();
  if (target.text.length > 12000) {
    target.text = target.text.slice(-12000);
  }
}

export async function startTestHost({ root, dll, tmpDir, mode, extraArgs = [] }) {
  const dotnetBin = process.env.SOCKETIO_DOTNET_BIN || "dotnet";
  const readyFile = join(tmpDir, `ready-${mode}-${process.pid}-${Date.now()}.txt`);
  const args = [
    dll,
    "--mode",
    mode,
    "--urls",
    "http://127.0.0.1:0",
    "--ready-file",
    readyFile,
    ...extraArgs,
  ];
  const stdout = { text: "" };
  const stderr = { text: "" };
  const child = spawn(dotnetBin, args, {
    cwd: root,
    stdio: ["ignore", "pipe", "pipe"],
  });
  child.stdout.on("data", (chunk) => appendBounded(stdout, chunk));
  child.stderr.on("data", (chunk) => appendBounded(stderr, chunk));
  const exitPromise = new Promise((resolveExit) => {
    child.once("exit", (code, signal) => resolveExit({ code, signal }));
  });

  const deadline = Date.now() + 30000;
  let url = null;
  while (Date.now() < deadline) {
    if (child.exitCode !== null) {
      throw new Error(
        `TestHost --mode ${mode} exited early (${child.exitCode}): ${stdout.text}${stderr.text}`,
      );
    }
    if (existsSync(readyFile)) {
      const content = readFileSync(readyFile, "utf8").trim();
      if (/^http:\/\/127\.0\.0\.1:\d+$/.test(content)) {
        url = content;
        break;
      }
    }
    await new Promise((resolveSleep) => setTimeout(resolveSleep, 25));
  }
  if (!url) {
    child.kill("SIGKILL");
    throw new Error(
      `TestHost --mode ${mode} did not become ready within 30s: ${stdout.text}${stderr.text}`,
    );
  }
  const port = Number.parseInt(new URL(url).port, 10);

  return {
    mode,
    args: ["--mode", mode, "--urls", "http://127.0.0.1:0", ...extraArgs],
    url,
    port,
    readyFile,
    stdout,
    stderr,
    async stop() {
      if (child.exitCode === null) {
        child.kill("SIGTERM");
        const timer = setTimeout(() => {
          if (child.exitCode === null) {
            child.kill("SIGKILL");
          }
        }, 8000);
        await exitPromise;
        clearTimeout(timer);
      }
      const exit = await exitPromise;
      try {
        if (existsSync(readyFile)) {
          unlinkSync(readyFile);
        }
      } catch {
        // Ready file cleanup is best-effort; tmpDir removal follows.
      }
      const portClosed = await waitForPortClosed(port, 3000);
      return { exitCode: exit.code, signal: exit.signal, portClosed };
    },
  };
}

export async function waitForPortClosed(port, timeoutMs) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const open = await new Promise((resolveOpen) => {
      const socket = net.connect({ host: "127.0.0.1", port });
      const done = (value) => {
        socket.removeAllListeners();
        socket.destroy();
        resolveOpen(value);
      };
      socket.setTimeout(300, () => done(false));
      socket.once("connect", () => done(true));
      socket.once("error", () => done(false));
    });
    if (!open) {
      return true;
    }
    await new Promise((resolveSleep) => setTimeout(resolveSleep, 50));
  }
  return false;
}

export async function startPageServer(bundlePath) {
  const bundle = readFileSync(bundlePath, "utf8");
  const html =
    "<!doctype html><html><head><meta charset=\"utf-8\"><title>browser-interop</title>" +
    "<script src=\"/socket.io.js\"></script></head><body><p>local browser interop page</p></body></html>";
  const server = http.createServer((request, response) => {
    if (request.url === "/socket.io.js") {
      response.writeHead(200, {
        "content-type": "application/javascript; charset=utf-8",
        "cache-control": "no-store",
      });
      response.end(bundle);
      return;
    }
    if (request.url === "/" || request.url?.startsWith("/?")) {
      response.writeHead(200, {
        "content-type": "text/html; charset=utf-8",
        "cache-control": "no-store",
      });
      response.end(html);
      return;
    }
    response.writeHead(404, { "content-type": "text/plain" });
    response.end("not found");
  });
  await new Promise((resolveListen, rejectListen) => {
    server.once("error", rejectListen);
    server.listen(0, "127.0.0.1", resolveListen);
  });
  const port = server.address().port;
  return {
    port,
    origin: `http://127.0.0.1:${port}`,
    async close() {
      await new Promise((resolveClose) => {
        server.closeAllConnections?.();
        server.close(() => resolveClose());
      });
    },
  };
}

export async function openPage(browser, pageServer) {
  const context = await browser.newContext();
  const page = await context.newPage();
  page.setDefaultTimeout(8000);
  const network = await attachCdpNetwork(context, page);
  await page.goto(`${pageServer.origin}/`, { waitUntil: "load", timeout: 8000 });
  return {
    context,
    page,
    network,
    async close() {
      await context.close();
    },
  };
}

export async function apiCapture(apiContext, path, { method = "GET", headers = {} } = {}) {
  const response = await apiContext.fetch(path, {
    method,
    headers,
    failOnStatusCode: false,
    timeout: 8000,
  });
  const body = await response.text();
  return { status: response.status(), headers: response.headers(), body };
}
