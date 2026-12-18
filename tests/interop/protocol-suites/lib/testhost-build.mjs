import { spawn } from "node:child_process";
import { existsSync, readdirSync, statSync } from "node:fs";
import { join, resolve } from "node:path";

import { REPO_ROOT } from "./config.mjs";

function isTestHostSourceNewer(sourceDirectory, dll) {
  const dllTime = statSync(dll).mtimeMs;
  const candidates = [];
  for (const entry of readdirSync(sourceDirectory, { withFileTypes: true })) {
    if (entry.name === "bin" || entry.name === "obj") {
      continue;
    }
    const fullPath = join(sourceDirectory, entry.name);
    if (entry.isDirectory()) {
      for (const nested of readdirSync(fullPath, { withFileTypes: true })) {
        if (nested.isFile() && (nested.name.endsWith(".cs") || nested.name.endsWith(".csproj"))) {
          candidates.push(join(fullPath, nested.name));
        }
      }
    } else if (entry.isFile() && (entry.name.endsWith(".cs") || entry.name.endsWith(".csproj"))) {
      candidates.push(fullPath);
    }
  }
  return candidates.some((file) => statSync(file).mtimeMs > dllTime);
}

export async function ensureTestHostDll(config) {
  if (config.testhostDllOverride) {
    const overridePath = resolve(REPO_ROOT, config.testhostDllOverride);
    if (!existsSync(overridePath)) {
      throw new Error(`SOCKETIO_TESTHOST_DLL does not exist: ${overridePath}`);
    }
    return overridePath;
  }

  const projectDir = join(REPO_ROOT, "tests", "SocketIoServer.TestHost");
  const csproj = join(projectDir, "SocketIoServer.TestHost.csproj");
  const dll = join(
    projectDir,
    "bin",
    config.configuration,
    "net10.0",
    "SocketIoServer.TestHost.dll",
  );

  if (!existsSync(csproj)) {
    throw new Error(`TestHost project not found: ${csproj}`);
  }
  if (existsSync(dll) && !isTestHostSourceNewer(projectDir, dll)) {
    return dll;
  }

  const buildArgs = [
    "build",
    csproj,
    "-c",
    config.configuration,
    "--nologo",
    "-v",
    "quiet",
  ];
  const build = spawn(config.dotnetBin, buildArgs, {
    cwd: REPO_ROOT,
    stdio: ["ignore", "pipe", "pipe"],
  });
  let stdout = "";
  let stderr = "";
  build.stdout.on("data", (chunk) => {
    stdout += chunk.toString();
  });
  build.stderr.on("data", (chunk) => {
    stderr += chunk.toString();
  });
  const exitCode = await new Promise((resolveExit, rejectExit) => {
    let settled = false;
    const timer = setTimeout(() => {
      if (!settled) {
        settled = true;
        try {
          build.kill("SIGKILL");
        } catch {
          // Process already exited.
        }
        rejectExit(new Error("Timed out building SocketIoServer.TestHost after 120000ms."));
      }
    }, 120000);
    build.on("error", (error) => {
      if (!settled) {
        settled = true;
        clearTimeout(timer);
        rejectExit(new Error(`Could not start '${config.dotnetBin} build': ${error.message}`));
      }
    });
    build.on("exit", (code) => {
      if (!settled) {
        settled = true;
        clearTimeout(timer);
        resolveExit(code ?? 1);
      }
    });
  });

  if (exitCode !== 0 || !existsSync(dll)) {
    throw new Error(
      `Could not build SocketIoServer.TestHost (exit ${exitCode}). Stdout: ${stdout.trim()} Stderr: ${stderr.trim()}`,
    );
  }
  return dll;
}
