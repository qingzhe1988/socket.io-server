# Interop fixtures and pinned Node dependencies

This directory holds recorded Node reference fixtures. The fixture JSON files
(`node-behavior.json`, `notepack-redis-wire.json`) are produced by the Todo 1
probe scripts and are not authored here.

## Pinned npm aliases (`tests/interop/package.json` + `package-lock.json`)

Install with `npm ci --prefix tests/interop`. All versions are exact pins; no
ranges or unpinned packages are allowed. Aliases use the `-` separated version
suffix so scripts can import exact versions unambiguously, for example
`import { io } from "socket.io-client-4-8-4"`.

| Package | Version | Alias key in `tests/interop/package.json` |
| --- | --- | --- |
| `socket.io-client` | `4.4.1` | `socket.io-client-4-4-1` |
| `socket.io-client` | `4.6.0` | `socket.io-client-4-6-0` |
| `socket.io-client` | `4.6.1` | `socket.io-client-4-6-1` |
| `socket.io-client` | `4.6.2` | `socket.io-client-4-6-2` |
| `socket.io-client` | `4.7.0` | `socket.io-client-4-7-0` |
| `socket.io-client` | `4.7.2` | `socket.io-client-4-7-2` |
| `socket.io-client` | `4.8.1` | `socket.io-client-4-8-1` |
| `socket.io-client` | `4.8.3` | `socket.io-client-4-8-3` |
| `socket.io-client` | `4.8.4` | `socket.io-client-4-8-4` |
| `engine.io-client` | `6.6.9` | `engine.io-client-6-6-9` |
| `socket.io` | `4.6.1` | `socket.io-4-6-1` |
| `socket.io` | `4.8.1` | `socket.io-4-8-1` |
| `socket.io` | `4.8.4` | `socket.io-4-8-4` |
| `@socket.io/redis-adapter` | `8.1.0` | `socket.io-redis-adapter-8-1-0` |
| `@socket.io/redis-adapter` | `8.3.0` | `socket.io-redis-adapter-8-3-0` |
| `ioredis` | `5.3.1` | `ioredis-5-3-1` |
| `@playwright/test` | `1.54.1` | `@playwright/test` (direct pin) |

## Vendored raw-wire suite dependencies

The official Engine.IO v4 and Socket.IO v5 suites are vendored at
`tests/interop/protocol-suites/` (see `PROVENANCE.md` for commit
`c239eb5d8945cee40a696a26e4aca00016f9565f`). Their required dependencies are
pinned exactly in `tests/interop/package.json`:

| Package | Version |
| --- | --- |
| `mocha` | `9.2.1` |
| `chai` | `4.3.6` |
| `chai-string` | `1.5.0` |
| `node-fetch` | `3.2.0` |
| `ws` | `8.21.0` |
| `prettier` | `2.5.1` |

## Harness prerequisites and helpers

- `node tests/interop/verify-prereqs.mjs` prints a JSON report and exits
  non-zero naming the exact missing prerequisite (Node, npm, .NET SDK, Docker
  CLI/daemon, pinned `redis:7.4-alpine` image, Playwright Chromium, vendored
  suite files, or pinned npm dependencies).
- `bash tests/interop/scripts/redis-up.sh` starts the pinned
  `redis:7.4-alpine` container on `SOCKETIO_TEST_REDIS_PORT` (default `6399`)
  bound to `127.0.0.1`, with bounded health checks and cleanup on failure.
- `bash tests/interop/scripts/redis-down.sh` removes only that managed
  container (`socketio-test-redis-<port>`).
- Playwright browser install (once per machine): `tests/interop/node_modules/.bin/playwright install chromium`
  after `npm ci --prefix tests/interop`.

No runtime step relies on `/Users/.../node_modules` or any local Node project.
