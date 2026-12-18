import { openPage, startTestHost } from "./harness.mjs";

export function createRuntime({
  report,
  root,
  dll,
  playwright,
  browser,
  allowedServer,
  blockedServer,
  tmpDir,
  fixture,
  cleanup,
}) {
  async function runScenario(name, fn) {
    const started = Date.now();
    let assertions = 0;
    const evidence = [];
    const ctx = {
      check(condition, message) {
        assertions += 1;
        if (!condition) {
          throw new Error(message);
        }
      },
      capture(entry) {
        evidence.push(entry);
      },
    };
    try {
      const details = await fn(ctx);
      report.scenarios.push({
        name,
        ok: true,
        assertions,
        durationMs: Date.now() - started,
        details: details ?? null,
      });
    } catch (error) {
      const message = error?.message || String(error);
      report.scenarios.push({
        name,
        ok: false,
        assertions,
        durationMs: Date.now() - started,
        error: message,
        stack: error?.stack || null,
      });
      report.failures.push({ scenario: name, error: message });
    } finally {
      for (const entry of evidence) {
        report.headersEvidence.push({ scenario: name, ...entry });
      }
    }
  }

  async function withPage(pageServer, fn) {
    const opened = await openPage(browser, pageServer);
    try {
      return await fn(opened);
    } finally {
      try {
        await opened.close();
      } finally {
        cleanup.contextsClosed = (cleanup.contextsClosed || 0) + 1;
      }
    }
  }

  async function stopHost(host) {
    const stop = await host.stop();
    cleanup.testHostsStopped = (cleanup.testHostsStopped || 0) + 1;
    report.testHosts.push({
      mode: host.mode,
      args: host.args,
      url: host.url,
      exitCode: stop.exitCode,
      signal: stop.signal,
      portClosed: stop.portClosed,
      stdoutTail: host.stdout.text.slice(-800),
      stderrTail: host.stderr.text.slice(-800),
    });
    if (!stop.portClosed) {
      report.failures.push({
        scenario: `cleanup.testhost.${host.port}`,
        error: `TestHost port ${host.port} still accepting connections after stop`,
      });
    }
    if (stop.signal === "SIGKILL") {
      report.failures.push({
        scenario: `cleanup.testhost.${host.port}`,
        error: `TestHost required SIGKILL after SIGTERM timeout`,
      });
    }
  }

  async function runConfig(name, extraArgs, fn) {
    let host = null;
    let api = null;
    try {
      host = await startTestHost({
        root,
        dll,
        tmpDir,
        mode: "gateway-api",
        extraArgs,
      });
      api = await playwright.request.newContext({
        baseURL: host.url,
        ignoreHTTPSErrors: true,
        timeout: 8000,
      });
      report.configs.push({ name, args: host.args, url: host.url });
      await fn({
        host,
        api,
        fixture,
        browser,
        allowedServer,
        blockedServer,
        runScenario,
        withPage,
      });
    } catch (error) {
      const message = error?.message || String(error);
      report.failures.push({ scenario: `config.${name}`, error: message });
      report.scenarios.push({
        name: `config.${name}`,
        ok: false,
        assertions: 0,
        durationMs: 0,
        error: message,
      });
    } finally {
      if (api) {
        try {
          await api.dispose();
        } catch (error) {
          report.failures.push({
            scenario: `config.${name}.apiDispose`,
            error: error.message,
          });
        }
      }
      if (host) {
        try {
          await stopHost(host);
        } catch (error) {
          report.failures.push({
            scenario: `config.${name}.testHostStop`,
            error: error.message,
          });
        }
      }
    }
  }

  return { runScenario, withPage, runConfig };
}
