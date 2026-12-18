import { spawn } from "node:child_process";
import { existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";

import { MOCHA_BIN, REPO_ROOT, SUITE_ENTRY } from "./config.mjs";
import { tail, trackChild } from "./process-utils.mjs";

export async function runMocha(suite, suiteKey, targetUrl, config, runDir) {
  const mochaJsonPath = join(runDir, `${suite.id}-mocha.json`);
  const mochaStdoutPath = join(runDir, `${suite.id}-mocha.stdout.log`);
  const mochaStderrPath = join(runDir, `${suite.id}-mocha.stderr.log`);
  rmSync(mochaJsonPath, { force: true });
  mkdirSync(runDir, { recursive: true });

  const args = [
    MOCHA_BIN,
    "--reporter",
    "json",
    "--reporter-option",
    `output=${mochaJsonPath}`,
    "--timeout",
    String(config.mochaTimeoutMs),
    "--exit",
    SUITE_ENTRY,
  ];
  const env = {
    ...process.env,
    SOCKETIO_PROTOCOL_SUITE: suiteKey,
    SOCKETIO_PROTOCOL_TARGET_URL: targetUrl,
  };
  const started = Date.now();
  const child = spawn(process.execPath, args, {
    cwd: REPO_ROOT,
    env,
    stdio: ["ignore", "pipe", "pipe"],
  });
  trackChild(child);

  let stdout = "";
  let stderr = "";
  let timedOut = false;
  child.stdout.on("data", (chunk) => {
    stdout += chunk.toString();
  });
  child.stderr.on("data", (chunk) => {
    stderr += chunk.toString();
  });

  const exit = await new Promise((resolve) => {
    let settled = false;
    const finish = (value) => {
      if (settled) {
        return;
      }
      settled = true;
      clearTimeout(timer);
      resolve(value);
    };
    const timer = setTimeout(() => {
      timedOut = true;
      try {
        child.kill("SIGTERM");
      } catch {
        // Already exited.
      }
      const killTimer = setTimeout(() => {
        try {
          child.kill("SIGKILL");
        } catch {
          // Already exited.
        }
      }, 2000);
      killTimer.unref();
    }, config.suiteTimeoutMs);
    child.once("error", (error) => {
      finish({ code: null, signal: null, spawnError: error });
    });
    child.once("close", (code, signal) => {
      finish({ code, signal, spawnError: null });
    });
  });

  writeFileSync(mochaStdoutPath, stdout);
  writeFileSync(mochaStderrPath, stderr);
  const durationMs = Date.now() - started;

  if (timedOut) {
    throw new Error(
      `Mocha suite '${suite.id}' timed out after ${config.suiteTimeoutMs}ms. Stdout: ${tail(stdout)} Stderr: ${tail(stderr)}`,
    );
  }
  if (exit.spawnError) {
    throw new Error(`Could not start Mocha: ${exit.spawnError.message}`);
  }
  if (!existsSync(mochaJsonPath)) {
    throw new Error(
      `Mocha did not write JSON results for '${suite.id}' (exit ${exit.code}, signal ${exit.signal ?? "none"}). Stdout: ${tail(stdout)} Stderr: ${tail(stderr)}`,
    );
  }
  let mochaResult;
  try {
    mochaResult = JSON.parse(readFileSync(mochaJsonPath, "utf8"));
  } catch (error) {
    throw new Error(
      `Could not parse Mocha JSON results for '${suite.id}': ${error.message}. Stdout: ${tail(stdout)} Stderr: ${tail(stderr)}`,
    );
  }

  return {
    mochaResult,
    exitCode: exit.code,
    signal: exit.signal,
    timedOut,
    durationMs,
    stdout,
    stderr,
    logs: {
      mochaJson: mochaJsonPath,
      mochaStdout: mochaStdoutPath,
      mochaStderr: mochaStderrPath,
    },
  };
}

export function buildTestList(mochaResult) {
  const groupByTitle = (list) => {
    const map = new Map();
    for (const test of list || []) {
      const key = test.fullTitle || test.title || "";
      if (!map.has(key)) {
        map.set(key, []);
      }
      map.get(key).push(test);
    }
    return map;
  };
  const passByTitle = groupByTitle(mochaResult.passes);
  const failByTitle = groupByTitle(mochaResult.failures);
  const pendingByTitle = groupByTitle(mochaResult.pending);

  const tests = [];
  for (const test of mochaResult.tests || []) {
    const key = test.fullTitle || test.title || "";
    let state = "passed";
    let source = null;
    if (failByTitle.get(key)?.length) {
      state = "failed";
      source = failByTitle.get(key).shift();
    } else if (pendingByTitle.get(key)?.length) {
      state = "pending";
      source = pendingByTitle.get(key).shift();
    } else if (passByTitle.get(key)?.length) {
      state = "passed";
      source = passByTitle.get(key).shift();
    }
    const entry = {
      fullTitle: key,
      title: test.title ?? "",
      state,
      durationMs: test.duration ?? null,
    };
    if (state === "failed") {
      const err = (source && source.err) || test.err || {};
      entry.error = {
        message: err.message ?? "",
        stack: err.stack ?? null,
      };
    }
    tests.push(entry);
  }
  return tests;
}
