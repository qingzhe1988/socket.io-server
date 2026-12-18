import { createHash } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import { join } from "node:path";

import { PROVENANCE, PROTOCOL_SUITES_DIR, SUITES } from "./config.mjs";

export function sha256File(path) {
  return createHash("sha256").update(readFileSync(path)).digest("hex");
}

export function verifySuiteIntegrity(suiteKey) {
  const suite = SUITES[suiteKey];
  if (!suite) {
    throw new Error(`Unknown protocol suite '${suiteKey}'.`);
  }
  const provenancePath = join(PROTOCOL_SUITES_DIR, "PROVENANCE.md");
  if (!existsSync(provenancePath)) {
    throw new Error(`Missing protocol suite provenance file: ${provenancePath}`);
  }
  const provenanceText = readFileSync(provenancePath, "utf8");
  if (!provenanceText.includes(PROVENANCE.commit)) {
    throw new Error(
      `PROVENANCE.md does not reference pinned Socket.IO commit ${PROVENANCE.commit}.`,
    );
  }
  for (const [fileName, expectedHash] of Object.entries(suite.expectedHashes)) {
    const filePath = join(suite.dir, fileName);
    if (!existsSync(filePath)) {
      throw new Error(`Missing vendored suite file: ${filePath}`);
    }
    const actualHash = sha256File(filePath);
    if (actualHash !== expectedHash) {
      throw new Error(
        `Vendored ${suite.label} suite file ${fileName} was modified (sha256 ${actualHash}, expected ${expectedHash}). Restore the pinned vendored file; use env/config or the runner for adaptation.`,
      );
    }
  }
  return {
    repository: PROVENANCE.repository,
    commit: PROVENANCE.commit,
    testSuiteSha256: sha256File(join(suite.dir, "test-suite.js")),
    nodeImportsSha256: sha256File(join(suite.dir, "node-imports.js")),
  };
}
