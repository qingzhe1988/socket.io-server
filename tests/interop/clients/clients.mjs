import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

export const CLIENTS_DIR = path.dirname(fileURLToPath(import.meta.url));
export const INTEROP_DIR = path.resolve(CLIENTS_DIR, "..");
export const NODE_MODULES_DIR = path.join(INTEROP_DIR, "node_modules");
export const FIXTURE_PATH = path.join(INTEROP_DIR, "fixtures", "node-behavior.json");

const SOCKET_IO_CLIENT_PINS = [
  { version: "4.4.1", alias: "socket.io-client-4-4-1" },
  { version: "4.6.0", alias: "socket.io-client-4-6-0" },
  { version: "4.6.1", alias: "socket.io-client-4-6-1" },
  { version: "4.6.2", alias: "socket.io-client-4-6-2" },
  { version: "4.7.0", alias: "socket.io-client-4-7-0" },
  { version: "4.7.2", alias: "socket.io-client-4-7-2" },
  { version: "4.8.1", alias: "socket.io-client-4-8-1" },
  { version: "4.8.3", alias: "socket.io-client-4-8-3" },
  { version: "4.8.4", alias: "socket.io-client-4-8-4", reference: true },
];

const ENGINE_IO_CLIENT_PINS = [
  { version: "6.6.9", alias: "engine.io-client-6-6-9" },
];

function readInstalledPackage(alias, expectedName, expectedVersion) {
  const packageFile = path.join(NODE_MODULES_DIR, alias, "package.json");
  if (!fs.existsSync(packageFile)) {
    throw new Error(
      `Missing pinned alias '${alias}' at ${packageFile}. ` +
        `tests/interop/node_modules is a required prerequisite; do not run npm install from this harness.`,
    );
  }
  const pkg = JSON.parse(fs.readFileSync(packageFile, "utf8"));
  if (pkg.name !== expectedName || pkg.version !== expectedVersion) {
    throw new Error(
      `Pinned alias '${alias}' resolved to ${pkg.name}@${pkg.version}, expected ${expectedName}@${expectedVersion}.`,
    );
  }
  return pkg;
}

async function loadAlias(pin, expectedName) {
  readInstalledPackage(pin.alias, expectedName, pin.version);
  let module;
  try {
    module = await import(pin.alias);
  } catch (error) {
    throw new Error(
      `Cannot load pinned alias '${pin.alias}' (${expectedName}@${pin.version}): ${error.message}`,
    );
  }
  return module;
}

export async function loadClients() {
  if (!fs.existsSync(NODE_MODULES_DIR)) {
    throw new Error(
      `Missing prerequisites: ${NODE_MODULES_DIR} does not exist. Install pinned tests/interop packages before running the client matrix.`,
    );
  }

  const socketClients = [];
  for (const pin of SOCKET_IO_CLIENT_PINS) {
    const module = await loadAlias(pin, "socket.io-client");
    if (typeof module.io !== "function") {
      throw new Error(`Pinned ${pin.alias} does not export io().`);
    }
    socketClients.push({
      name: "socket.io-client",
      version: pin.version,
      alias: pin.alias,
      reference: pin.reference === true,
      label: `socket.io-client@${pin.version}`,
      io: module.io,
    });
  }

  const engineClients = [];
  for (const pin of ENGINE_IO_CLIENT_PINS) {
    const module = await loadAlias(pin, "engine.io-client");
    if (typeof module.Socket !== "function") {
      throw new Error(`Pinned ${pin.alias} does not export Socket.`);
    }
    engineClients.push({
      name: "engine.io-client",
      version: pin.version,
      alias: pin.alias,
      reference: false,
      label: `engine.io-client@${pin.version}`,
      Socket: module.Socket,
    });
  }

  return {
    socketClients,
    engineClients,
    referenceClient: socketClients.find((client) => client.reference),
    engineClient: engineClients[0],
  };
}

export function loadFixture() {
  if (!fs.existsSync(FIXTURE_PATH)) {
    throw new Error(`Missing fixture prerequisite: ${FIXTURE_PATH}`);
  }
  return JSON.parse(fs.readFileSync(FIXTURE_PATH, "utf8"));
}
