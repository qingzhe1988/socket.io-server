import { spawn, spawnSync } from "node:child_process";
import crypto from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { CLIENTS_DIR } from "./clients.mjs";
import { sleep, waitForPortClosed } from "./runtime.mjs";

export const REPO_ROOT = path.resolve(CLIENTS_DIR, "..", "..", "..");
const TESTHOST_PROJECT = path.join(REPO_ROOT, "tests", "SocketIoServer.TestHost", "SocketIoServer.TestHost.csproj");
const TESTHOST_DLL_CANDIDATES = [
  path.join(REPO_ROOT, "tests", "SocketIoServer.TestHost", "bin", "Debug", "net10.0", "SocketIoServer.TestHost.dll"),
  path.join(REPO_ROOT, "tests", "SocketIoServer.TestHost", "bin", "Release", "net10.0", "SocketIoServer.TestHost.dll"),
];
const hosts = new Set();

export function ensureDotnetPrereq() {
  const result = spawnSync("dotnet", ["--version"], { encoding: "utf8", timeout: 15000 });
  if (result.error || result.status !== 0) {
    throw new Error(
      `Missing prerequisite: dotnet SDK is unavailable (${result.error?.message ?? `exit ${result.status}`}).`,
    );
  }
  return result.stdout.trim();
}

export function findTestHostDll() {
  const existing = TESTHOST_DLL_CANDIDATES.find((candidate) => fs.existsSync(candidate));
  if (existing) return existing;
  if (!fs.existsSync(TESTHOST_PROJECT)) {
    throw new Error(`Missing TestHost project prerequisite: ${TESTHOST_PROJECT}`);
  }
  const build = spawnSync(
    "dotnet",
    ["build", TESTHOST_PROJECT, "--nologo", "-v", "minimal"],
    { encoding: "utf8", timeout: 120000, cwd: REPO_ROOT },
  );
  if (build.error || build.status !== 0) {
    throw new Error(
      `Failed to build TestHost prerequisite: ${build.error?.message ?? ""} ${build.stdout ?? ""} ${build.stderr ?? ""}`.trim(),
    );
  }
  const built = TESTHOST_DLL_CANDIDATES.find((candidate) => fs.existsSync(candidate));
  if (!built) {
    throw new Error(`TestHost build succeeded but ${TESTHOST_DLL_CANDIDATES.join(" / ")} was not produced.`);
  }
  return built;
}

export class TestHost {
  constructor(mode, processHandle, dll) {
    this.mode = mode;
    this.process = processHandle;
    this.dll = dll;
    this.stdout = "";
    this.stderr = "";
    this.readyFile = "";
    this.baseUrl = "";
    this.port = 0;
    this.stopInfo = null;
  }

  static async start(mode, { timeoutMs = 20000 } = {}) {
    ensureDotnetPrereq();
    const dll = findTestHostDll();
    const readyFile = path.join(os.tmpdir(), `socketio-clients-${mode}-${crypto.randomUUID()}.ready`);
    const args = [
      dll,
      "--mode", mode,
      "--urls", "http://127.0.0.1:0",
      "--ready-file", readyFile,
    ];
    const child = spawn("dotnet", args, {
      cwd: REPO_ROOT,
      stdio: ["ignore", "pipe", "pipe"],
      detached: process.platform !== "win32",
    });
    const host = new TestHost(mode, child, dll);
    host.readyFile = readyFile;
    child.stdout.on("data", (chunk) => {
      host.stdout = (host.stdout + chunk.toString()).slice(-20000);
    });
    child.stderr.on("data", (chunk) => {
      host.stderr = (host.stderr + chunk.toString()).slice(-20000);
    });
    hosts.add(host);
    try {
      host.baseUrl = await host.waitForReady(timeoutMs);
      const parsed = new URL(host.baseUrl);
      if (parsed.port <= 0) throw new Error(`TestHost reported invalid URL '${host.baseUrl}'.`);
      host.port = Number(parsed.port);
      return host;
    } catch (error) {
      await host.stop();
      throw error;
    }
  }

  async waitForReady(timeoutMs) {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      if (this.processHasExited()) {
        throw new Error(
          `TestHost mode=${this.mode} exited early (code ${this.process.exitCode}). stderr: ${this.stderr.trim()} stdout: ${this.stdout.trim()}`,
        );
      }
      if (fs.existsSync(this.readyFile)) {
        const content = fs.readFileSync(this.readyFile, "utf8").trim().split(/\r?\n/)[0];
        if (/^https?:\/\/[^\s]+$/.test(content)) return content.replace(/\/$/, "");
      }
      await sleep(25);
    }
    throw new Error(
      `TestHost mode=${this.mode} did not become ready within ${timeoutMs}ms. stderr: ${this.stderr.trim()} stdout: ${this.stdout.trim()}`,
    );
  }

  processHasExited() {
    return this.process.exitCode !== null || this.process.signalCode !== null;
  }

  async request(method, requestPath, body, { timeoutMs = 10000 } = {}) {
    const init = {
      method,
      headers: { accept: "application/json" },
      signal: AbortSignal.timeout(timeoutMs),
    };
    if (body !== undefined) {
      init.headers["content-type"] = "application/json";
      init.body = JSON.stringify(body);
    }
    let response;
    try {
      response = await fetch(`${this.baseUrl}${requestPath}`, init);
    } catch (error) {
      throw new Error(
        `TestHost ${method} ${requestPath} failed: ${error.message}. hostExit=${this.process.exitCode} stderr=${this.stderr.trim()}`,
      );
    }
    const text = await response.text();
    let parsed = null;
    if (text.length > 0) {
      try {
        parsed = JSON.parse(text);
      } catch {
        parsed = text;
      }
    }
    if (!response.ok) {
      throw new Error(`TestHost ${method} ${requestPath} returned ${response.status}: ${text}`);
    }
    return parsed;
  }

  getJson(requestPath) {
    return this.request("GET", requestPath);
  }

  postJson(requestPath, body) {
    return this.request("POST", requestPath, body);
  }

  getState() {
    return this.getJson("/control/state");
  }

  async waitForState(predicate, { timeoutMs = 6000, intervalMs = 20, label = "state condition" } = {}) {
    const deadline = Date.now() + timeoutMs;
    for (;;) {
      const state = await this.getState();
      if (await predicate(state)) return state;
      if (Date.now() >= deadline) {
        throw new Error(`Timed out after ${timeoutMs}ms waiting for ${label} (mode=${this.mode}).`);
      }
      await sleep(intervalMs);
    }
  }

  async waitForEmitResult(initial, { timeoutMs = 6000 } = {}) {
    if (!initial || initial.pending !== true) return initial;
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      const current = await this.getJson(`/control/emit/${encodeURIComponent(initial.requestId)}`);
      if (current.pending === false) return current;
      await sleep(20);
    }
    throw new Error(`Timed out waiting for control emit ${initial.requestId}.`);
  }

  async postControlEmit(body, options) {
    const initial = await this.postJson("/control/emit", body);
    return this.waitForEmitResult(initial, options);
  }

  async stop() {
    if (this.stopInfo) return this.stopInfo;
    const stop = { mode: this.mode, port: this.port, signalSent: false, forcedKill: false };
    if (!this.processHasExited()) {
      this.signalProcess("SIGTERM");
      stop.signalSent = true;
      if (!(await this.waitForExit(8000))) {
        this.signalProcess("SIGKILL");
        stop.forcedKill = true;
        await this.waitForExit(2000);
      }
    }
    stop.exitCode = this.process.exitCode;
    stop.signal = this.process.signalCode;
    stop.portClosed = this.port > 0 ? await waitForPortClosed(this.port, 3000) : true;
    try {
      if (fs.existsSync(this.readyFile)) fs.unlinkSync(this.readyFile);
    } catch {
      // The ready file may already be removed by TestHost shutdown.
    }
    stop.readyFileRemoved = !fs.existsSync(this.readyFile);
    stop.hostExited = this.processHasExited();
    hosts.delete(this);
    this.stopInfo = stop;
    return stop;
  }

  signalProcess(signal) {
    try {
      if (process.platform === "win32") {
        if (signal === "SIGKILL") {
          spawnSync("taskkill", ["/pid", String(this.process.pid), "/T", "/F"], { stdio: "ignore" });
        } else {
          this.process.kill(signal);
        }
        return;
      }
      process.kill(-this.process.pid, signal);
    } catch {
      try {
        this.process.kill(signal);
      } catch {
        // Process already exited.
      }
    }
  }

  async waitForExit(timeoutMs) {
    const deadline = Date.now() + timeoutMs;
    while (!this.processHasExited() && Date.now() < deadline) {
      await sleep(25);
    }
    return this.processHasExited();
  }
}

export async function stopAllTestHosts() {
  const results = [];
  for (const host of [...hosts]) {
    results.push(await host.stop());
  }
  return results;
}
