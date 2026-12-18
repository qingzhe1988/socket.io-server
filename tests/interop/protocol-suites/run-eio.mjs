#!/usr/bin/env node
import { join, resolve } from "node:path";

import { REPO_ROOT, readConfig } from "./lib/config.mjs";
import {
  buildEnvelope,
  installSignalHandlers,
  printSummary,
  runSuite,
  writeResults,
} from "./lib/runner.mjs";

installSignalHandlers();

async function main() {
  const config = readConfig();
  const resultsFile = process.env.SOCKETIO_PROTOCOL_RESULTS_FILE
    ? resolve(REPO_ROOT, process.env.SOCKETIO_PROTOCOL_RESULTS_FILE)
    : join(config.resultsDir, "eio-results.json");
  const result = await runSuite("eio", config);
  const envelope = buildEnvelope([result], config);
  writeResults(resultsFile, envelope);
  printSummary(envelope, resultsFile);
  process.exitCode = envelope.summary.ok ? 0 : 1;
}

main().catch((error) => {
  console.error(`ERROR: ${error.message}`);
  process.exitCode = 1;
});
