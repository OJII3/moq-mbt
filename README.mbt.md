# moq-mbt

Media over QUIC (MoQ) Transport implementation in [MoonBit](https://www.moonbitlang.com/), targeting [draft-ietf-moq-transport-22](https://datatracker.ietf.org/doc/draft-ietf-moq-transport/22/).

## Quick Start

Run `nix develop` for the full toolchain. Without Nix, install the [MoonBit CLI](https://www.moonbitlang.com/download/), `libmsquic` (native), Node.js 20+ with Chromium (browser), and Docker (interop scripts).

### Native probes

```sh
moon build --target native src/cmd/setup_probe
moon build --target native src/cmd/track_probe

# Verify connection and SETUP handshake
moon run src/cmd/setup_probe -- 127.0.0.1 4443 /interop --tls-disable-verify

# Publish / subscribe (HOST PORT PATH NAMESPACE TRACK GROUPS OBJECTS_PER_GROUP)
moon run src/cmd/track_probe -- publish 127.0.0.1 4443 /interop my-namespace track0 2 5 --tls-disable-verify --no-wait-forward
moon run src/cmd/track_probe -- subscribe 127.0.0.1 4443 /interop my-namespace track0 2 5 --tls-disable-verify
```

`track_probe publish` waits for the peer's first forwarding update (`REQUEST_UPDATE`) before sending Objects or Datagrams by default; forwarding updates pause and resume publishing. `--wait-for-start` instead blocks on stdin readiness before sending, and `--no-wait-forward` starts immediately after PUBLISH acceptance for relays that never send updates (including the native relay).

Native clients verify the server against system roots by default. `setup_probe`, `track_probe` (normal subcommands and interop client), and `src/examples/native` accept `--tls-root=PATH` (repeatable PEM root files), `--tls-fingerprint=HEX` (repeatable lowercase or uppercase SHA-256 leaf pins), and `--tls-system-roots=true|false`, which is only valid together with at least one `--tls-root`. Specifying `--tls-root` excludes system roots unless `--tls-system-roots=true` is also given. `--tls-disable-verify` selects `Trust::Insecure` and must not be combined with any trust option; pins must not be combined with roots. Invalid trust options exit with status 2 and a formatted error message; unknown options exit with status 2. Custom roots (`--tls-root`) are supported on Linux with the MsQuic OpenSSL backend only; other platforms fail closed. A self-signed relay's leaf fingerprint is available from the relay's HTTP endpoint (see below), for example:

```sh
moon run src/cmd/setup_probe -- 127.0.0.1 4443 /interop --tls-fingerprint=HEX
```

`track_probe` also implements the Draft 22 `moq-interop-runner` test-client interface with TAP 14 output:

```sh
moon run src/cmd/track_probe -- --list
RELAY_URL=moqt://127.0.0.1:4443/interop TLS_DISABLE_VERIFY=1 \
  moon run src/cmd/track_probe -- --test setup-only
RELAY_URL=https://127.0.0.1:4443/ TLS_DISABLE_VERIFY=1 \
  moon run src/cmd/track_probe -- --test setup-only
```

See [interop notes](docs/interop.md) for the relay setup, Docker image, and CI checks, and [local interop notes](docs/interop-local.md) for the runner interface, probe commands, and manual verification.

### Native relay server

Start the relay with a generated Dev certificate, or with existing PEM files. Exactly one TLS source is required: startup fails when none is given.

```sh
# Generate an ECDSA P-256 self-signed certificate for the given DNS/IP hosts
moon run --release --target native src/cmd/moq_relay -- \
  --listen-tls-generate=localhost,127.0.0.1 \
  --bind=127.0.0.1 --port=4443 --web-http-listen=127.0.0.1:8080

# Or serve PEM files
moon run --release --target native src/cmd/moq_relay -- \
  --listen-tls-cert=cert.pem --listen-tls-key=key.pem \
  --bind=127.0.0.1 --port=4443
```

`--listen-tls-generate` creates a fresh ECDSA P-256 self-signed certificate with SAN entries for the listed hosts. With `--web-http-listen=HOST:PORT`, a plain HTTP/1.1 listener serves the served leaf certificate's lowercase SHA-256 hex at `GET /certificate.sha256`. Pass that value to `--tls-fingerprint=` / `TLS_FINGERPRINT`, or to the browser WebTransport `serverCertificateHashes` option:

```sh
FP=$(curl -fsS http://127.0.0.1:8080/certificate.sha256)
moon run src/cmd/setup_probe -- 127.0.0.1 4443 /interop --tls-fingerprint="$FP"
```

The relay offers both the raw QUIC ALPN (`moqt-22`) and HTTP/3 (`h3`) on the same UDP port, so browser WebTransport clients and the native interop client (`track_probe` with an `https://` relay URL) can connect over WebTransport. Use the publish/subscribe commands above with `--tls-disable-verify` (loopback only) when TLS verification is not configured. See [relay notes](docs/relay.md) for behavior and scope.

### Browser sample

See the [browser sample guide](src/examples/browser/README.md) for the local relay, Vite server, and publish/subscribe steps.

## Usage

### MoonBit dependency

Add `OJII3/moq-mbt` to `moon.mod`:

```json
{
  "import": {
    "OJII3/moq-mbt": "0.12.0"
  }
}
```

### Native session driver

Applications can use the blocking `NativeClient` facade (`NativeClient::open` and `client.operations()`), as in the [native example](src/examples/native/main.mbt). For direct control, create a `@transport.Connection` with `@transport.Connection::connect_with_trust(host, port, trust=...)` and a Draft 22 `@session.Session` with the native PATH and AUTHORITY SETUP options, then wrap both in `@transport.QuicSessionDriver::new(...)`. `Server::listen_tls(ServerTls::files(cert, key) | ServerTls::generate(hosts), ...)` selects the listener certificate source. See [architecture notes](docs/architecture.md) for session configuration, delivery timeouts, and the driver/transport contract.

### Native publish/subscribe example

[`src/examples/native`](src/examples/native/main.mbt) is a minimal compile-checked Draft 22 client built on the blocking `NativeClient` facade (`NativeClient::open` and `client.operations()`). It publishes one Object and one `PUBLISH_DONE`, or subscribes and prints received Objects:

```sh
moon run --target native src/examples/native -- \
  subscribe 127.0.0.1 4443 /interop my-namespace track0 --tls-disable-verify
moon run --target native src/examples/native -- \
  publish 127.0.0.1 4443 /interop my-namespace track0 --tls-disable-verify
```

Use `src/cmd/track_probe` for the full probe suite.

### Browser client

```moonbit
let setup : @protocol.Setup = { options: [] }
let client_result = @js_adapter.BrowserClient::connect(
  "https://relay.example/interop",
  setup,
)
```

`BrowserClient::connect` returns `Result[BrowserClient, BrowserClientError]`. Call `start()`, wait for the `HandshakeCompleteNotice`, then use `operations()`, `next_notice()`, and `next_opened_stream()`. See [`src/js_adapter/README.md`](src/js_adapter/README.md) for configuration, certificate pinning, subscription restoration, and adapter details.

### Application helpers

`app` and `replay` are optional packages built on the session notices and driver operations: `app.SubscriptionQueue` queues `SUBSCRIBE` and `REQUEST_UPDATE` requests, and `replay.TrackHistory` / `replay.ReplayResponder` answer peer `SUBSCRIBE`, subscription updates, `FETCH`, and fill fetch requests from a bounded in-memory history. See [`src/app/README.md`](src/app/README.md) and [`src/replay/README.md`](src/replay/README.md) for their contracts and examples.

## Testing

```sh
moon test                              # unit tests
moon check --target native --deny-warn # native type check (includes examples)
moon info && moon fmt                  # refresh interfaces and formatting
moon fmt --check
python3 scripts/generate_driver_operations.py --check
bash scripts/check-interfaces.sh       # moon info / JS-only .mbti drift
bash scripts/check-version-sync.sh     # moon.mod vs protocol implementation_version
moon bench --target native --release   # protocol / session / driver benchmarks
bash scripts/check-relay.sh            # native relay server checks (no Docker)
bash scripts/check-relay-tls.sh        # generated certificate, trust modes, and HTTP fingerprint endpoint
bash scripts/check-relay-webtransport.sh  # native relay WebTransport checks (Playwright Chromium and track_probe)
bash scripts/check-interop.sh          # protocol / relay interop, raw QUIC and WebTransport (Docker)
bash scripts/check-interop-dual.sh     # Native ↔ Browser dual interop
bash scripts/check-native-leaks.sh     # Valgrind leak check (Linux)
bash scripts/check-browser-leaks.sh    # Playwright Chromium leak check
```

Cross-target JavaScript and WebAssembly test suites and the JavaScript adapter build are defined in the `lint` job of [`.github/workflows/ci.yml`](.github/workflows/ci.yml).

## Documentation

- [CHANGELOG](CHANGELOG.md)
- [Architecture notes](docs/architecture.md)
- [Relay notes](docs/relay.md)
- [Interop notes](docs/interop.md)
- [Local interop notes](docs/interop-local.md)
- [JavaScript adapter](docs/js-adapter.md)
- [WebTransport adapter](src/js_adapter/README.md)
- [Application helpers](src/app/README.md)
- [Replay helpers](src/replay/README.md)
- [Test support](src/test_support/README.md)
- [Native publish/subscribe example](src/examples/native/main.mbt)
- [Browser sample guide](src/examples/browser/README.md)

## References

- [MoQ Transport Draft 22](https://datatracker.ietf.org/doc/draft-ietf-moq-transport/22/)
- [openmoq/moq5](https://github.com/openmoq/moq5)
- [aiomoqt](https://github.com/gmarzot/aiomoqt)
- [libmsquic](https://github.com/microsoft/msquic)
