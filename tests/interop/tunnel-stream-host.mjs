import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

export const REPO_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");
export const STEP_TIMEOUT_MS = 4000;
const HTTP_TIMEOUT_MS = 5000;

export function delay(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export async function waitFor(predicate, timeoutMs, label) {
  const deadline = Date.now() + timeoutMs;
  let lastError = null;
  while (true) {
    try {
      const result = await predicate();
      if (result) return result;
    } catch (error) {
      lastError = error;
    }
    if (Date.now() >= deadline) {
      const suffix = lastError ? ` (last error: ${lastError.message})` : "";
      throw new Error(`Timed out after ${timeoutMs}ms waiting for ${label}${suffix}`);
    }
    await delay(20);
  }
}

export async function httpJson(baseUrl, method, pathname, body, timeoutMs = HTTP_TIMEOUT_MS) {
  const response = await fetch(`${baseUrl}${pathname}`, {
    method,
    headers: body === undefined ? undefined : { "content-type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
    signal: AbortSignal.timeout(timeoutMs),
  });
  const text = await response.text();
  let parsed = null;
  if (text.length > 0) {
    try {
      parsed = JSON.parse(text);
    } catch {
      parsed = null;
    }
  }
  return { status: response.status, body: parsed, text };
}

export async function controlPost(baseUrl, pathname, body, options = {}) {
  const { expectStatus = 200, timeoutMs = HTTP_TIMEOUT_MS } = options;
  const response = await httpJson(baseUrl, "POST", pathname, body, timeoutMs);
  assert.equal(
    response.status,
    expectStatus,
    `${pathname} expected HTTP ${expectStatus}, got ${response.status}: ${response.text}`
  );
  return response.body;
}

export async function getTunnelState(baseUrl) {
  const response = await httpJson(baseUrl, "GET", "/control/state");
  assert.equal(response.status, 200, `/control/state failed: ${response.status} ${response.text}`);
  const tunnel = response.body?.scenarios?.tunnel;
  assert.ok(tunnel && typeof tunnel === "object", "/control/state missing scenarios.tunnel");
  return tunnel;
}

function checkPortClosed(host, port, timeoutMs = 300) {
  return new Promise((resolve) => {
    const socket = net.createConnection({ host, port });
    let settled = false;
    const finish = (closed) => {
      if (settled) return;
      settled = true;
      socket.destroy();
      resolve(closed);
    };
    socket.setTimeout(timeoutMs, () => finish(true));
    socket.once("connect", () => finish(false));
    socket.once("error", () => finish(true));
  });
}

export async function startTestHost() {
  const externalUrl = process.env.SOCKETIO_TESTHOST_URL;
  if (externalUrl) {
    const baseUrl = externalUrl.replace(/\/+$/, "");
    const health = await httpJson(baseUrl, "GET", "/health");
    assert.equal(health.status, 200, `external TestHost health failed: ${health.text}`);
    assert.equal(health.body?.mode, "tunnel", "external TestHost must run with --mode tunnel");
    return { baseUrl, external: true, output: () => "", stop: async () => null };
  }

  const dllPath = path.join(
    REPO_ROOT,
    "tests/SocketIoServer.TestHost/bin/Debug/net10.0/SocketIoServer.TestHost.dll"
  );
  if (!fs.existsSync(dllPath)) {
    const build = spawnSync(
      "dotnet",
      [
        "build",
        path.join(REPO_ROOT, "tests/SocketIoServer.TestHost/SocketIoServer.TestHost.csproj"),
        "--nologo",
        "-v",
        "minimal",
      ],
      { cwd: REPO_ROOT, encoding: "utf8" }
    );
    if (build.status !== 0) {
      throw new Error(`TestHost build failed (exit ${build.status})\n${build.stdout}\n${build.stderr}`);
    }
  }

  const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), "socketio-tunnel-stream-"));
  const readyFile = path.join(tempDir, "ready.txt");
  let stdout = "";
  let stderr = "";
  let exitInfo = null;
  const child = spawn(
    "dotnet",
    [dllPath, "--mode", "tunnel", "--urls", "http://127.0.0.1:0", "--ready-file", readyFile],
    {
      cwd: REPO_ROOT,
      stdio: ["ignore", "pipe", "pipe"],
      env: { ...process.env, DOTNET_NOLOGO: "1" },
    }
  );
  child.stdout.setEncoding("utf8");
  child.stderr.setEncoding("utf8");
  child.stdout.on("data", (chunk) => {
    stdout = (stdout + chunk).slice(-8000);
  });
  child.stderr.on("data", (chunk) => {
    stderr = (stderr + chunk).slice(-8000);
  });
  const exitPromise = new Promise((resolve) => {
    child.once("exit", (code, signal) => {
      exitInfo = { code, signal };
      resolve(exitInfo);
    });
  });
  const output = () => `stdout:\n${stdout}\nstderr:\n${stderr}`;
  const startupSignal = (signal) => {
    try {
      child.kill("SIGKILL");
    } catch {}
    fs.rmSync(tempDir, { recursive: true, force: true });
    process.exit(signal === "SIGINT" ? 130 : 143);
  };
  process.once("SIGINT", startupSignal);
  process.once("SIGTERM", startupSignal);

  let baseUrl;
  try {
    baseUrl = await waitFor(
      () => {
        if (exitInfo) {
          throw new Error(
            `TestHost exited early (code=${exitInfo.code}, signal=${exitInfo.signal})\n${output()}`
          );
        }
        if (!fs.existsSync(readyFile)) return null;
        const text = fs.readFileSync(readyFile, "utf8").trim();
        return text.length > 0 ? text.replace(/\/+$/, "") : null;
      },
      20000,
      "TestHost ready file"
    );
    const health = await httpJson(baseUrl, "GET", "/health");
    assert.equal(health.status, 200, `TestHost /health failed: ${health.status} ${health.text}`);
    assert.equal(health.body?.mode, "tunnel", "TestHost mode must be tunnel");
  } catch (error) {
    try {
      child.kill("SIGKILL");
    } catch {}
    try {
      await exitPromise;
    } catch {}
    fs.rmSync(tempDir, { recursive: true, force: true });
    throw error;
  } finally {
    process.off("SIGINT", startupSignal);
    process.off("SIGTERM", startupSignal);
  }

  const stop = async () => {
    if (!exitInfo) {
      child.kill("SIGTERM");
      const stopped = await Promise.race([
        exitPromise.then(() => true),
        delay(5000).then(() => false),
      ]);
      if (!stopped) {
        child.kill("SIGKILL");
        await exitPromise;
      }
    }
    const exit = exitInfo;
    const readyFileRemoved = !fs.existsSync(readyFile);
    const port = Number(new URL(baseUrl).port);
    const portClosed = await checkPortClosed("127.0.0.1", port);
    fs.rmSync(tempDir, { recursive: true, force: true });
    return {
      exitCode: exit?.code ?? null,
      signal: exit?.signal ?? null,
      readyFileRemoved,
      portClosed,
      output: output(),
    };
  };

  return { baseUrl, external: false, output, stop };
}
