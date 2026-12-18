# Protocol suite provenance

The two raw-wire protocol test suites under this directory are unmodified
vendored copies of the official Socket.IO repository test suites.

- Source repository: <https://github.com/socketio/socket.io>
- Source commit: `c239eb5d8945cee40a696a26e4aca00016f9565f`
- Archive fetched: <https://codeload.github.com/socketio/socket.io/tar.gz/c239eb5d8945cee40a696a26e4aca00016f9565f>
- Fetch date (UTC): `2026-12-18T10:07:19Z`
- Upstream license: MIT (see the Socket.IO repository `LICENSE` file)

## Vendored path mapping

| Upstream path at the pinned commit | Vendored path in this repository | Expected tests |
| --- | --- | --- |
| `docs/socket.io-protocol/v5-test-suite` | `tests/interop/protocol-suites/socket.io-protocol/v5-test-suite` | 32 |
| `docs/engine.io-protocol/v4-test-suite` | `tests/interop/protocol-suites/engine.io-protocol/v4-test-suite` | 25 |

No suite source file was edited. The suites keep their own `package.json` and
`package-lock.json` only as provenance references; runtime dependencies are
installed once in `tests/interop/package.json` (pinned exactly to the versions
resolved by the suite lockfiles) and resolved by Node from
`tests/interop/node_modules`.

Suite runtime dependencies pinned in `tests/interop/package.json`:

| Package | Version |
| --- | --- |
| `mocha` | `9.2.1` |
| `chai` | `4.3.6` |
| `chai-string` | `1.5.0` |
| `node-fetch` | `3.2.0` |
| `ws` | `8.21.0` |
| `prettier` | `2.5.1` |

Suite configuration (target URL/port) is adapted later by the suite runner,
not by editing the vendored assertions.

## File checksums (SHA-256)

```text
16d30e4462189fb14dd611bdb708c510630c576a1f35b9383e89a4352da36c97  engine.io-protocol/v4-test-suite/.gitignore
cae8a90309b084cf0e64cd004853e04fb1173c15771b9998abe9d24df08e6916  engine.io-protocol/v4-test-suite/index.html
b58b920155ab14c14c78594f457cc8bc8e201f4e7c4400a53d78d483541cfbf7  engine.io-protocol/v4-test-suite/node-imports.js
cd1619a120a3a169a3b1bf9cc1109d1d2632019f385f4cea89f49c5e36a6dbf3  engine.io-protocol/v4-test-suite/package-lock.json
0b6cdf44127a89eaa5a315da7fd4f89871a118f1ea15b1546c00ad285a049254  engine.io-protocol/v4-test-suite/package.json
3f4b32add9837659dcf48af0bb5b8b203b636784d856134046d85f391b15bc88  engine.io-protocol/v4-test-suite/test-suite.js
16d30e4462189fb14dd611bdb708c510630c576a1f35b9383e89a4352da36c97  socket.io-protocol/v5-test-suite/.gitignore
fd6a027c00dc020a847e9ab2f63c95c28534d4aac87e4575391b7adc46a41e03  socket.io-protocol/v5-test-suite/index.html
b58b920155ab14c14c78594f457cc8bc8e201f4e7c4400a53d78d483541cfbf7  socket.io-protocol/v5-test-suite/node-imports.js
33973e91c076ef721dd52822fd401263cbe7b238dc99d54feca5eb6e77f91ff3  socket.io-protocol/v5-test-suite/package-lock.json
0f30c1f5661c80f2ed251a360a59a34b1cf5c376b49558de22fe4a200b306614  socket.io-protocol/v5-test-suite/package.json
79d6cebaec1e367da5c441e67d4364686bc26937698f644194ddc9e34456dd11  socket.io-protocol/v5-test-suite/test-suite.js
```
