# moq-mbt

Media over QUIC (MoQ) Transport implementation in [MoonBit](https://www.moonbitlang.com/), targeting [draft-ietf-moq-transport-22](https://datatracker.ietf.org/doc/draft-ietf-moq-transport/22/).

- **Native**: raw QUIC via [`libmsquic`](https://github.com/microsoft/msquic)
- **Browser**: JavaScript / WebAssembly via WebTransport
- **Relay**: native Draft 22 relay server for raw QUIC and WebTransport (HTTP/3) clients
- **Sans-I/O**: protocol codec and session state machine are decoupled from network I/O, timers, and platform runtimes
- **Interop**: verified against a pinned aiomoqt relay, including Native ↔ relay ↔ Browser paths

## Quick Start

Run `nix develop` for the full toolchain. Without Nix, install the [MoonBit CLI](https://www.moonbitlang.com/download/), `libmsquic` (native), Node.js 20+ with Chromium (browser), and Docker (interop scripts).

### Native probes

```sh
moon build --target native src/cmd/setup_probe
moon build --target native src/cmd/track_probe

# Verify connection and SETUP handshake
moon run src/cmd/setup_probe -- 127.0.0.1 4443 /interop --insecure

# Publish / subscribe (HOST PORT PATH NAMESPACE TRACK GROUPS OBJECTS_PER_GROUP)
moon run src/cmd/track_probe -- publish 127.0.0.1 4443 /interop my-namespace track0 2 5 --insecure
moon run src/cmd/track_probe -- subscribe 127.0.0.1 4443 /interop my-namespace track0 2 5 --insecure
```

Native clients verify the server against system roots by default. `setup_probe`, `track_probe` (normal subcommands and interop client), and `src/examples/native` accept `--tls-root=PATH` (repeatable PEM root files), `--tls-fingerprint=HEX` (repeatable lowercase or uppercase SHA-256 leaf pins), and `--tls-system-roots=true|false`, which is only valid together with at least one `--tls-root`. `--tls-disable-verify` (and `--insecure` on the normal probe subcommands, `setup_probe`, and `src/examples/native`) selects `Trust::Insecure` and must not be combined with any trust option; pins must not be combined with roots. The interop client accepts `--tls-disable-verify` but not `--insecure`. Invalid trust options exit with status 2 and a formatted error message. Custom roots (`--tls-root`) are supported on Linux with the MsQuic OpenSSL backend only; other platforms fail closed. A self-signed relay's leaf fingerprint is available from the relay's HTTP endpoint (see below), for example:

```sh
moon run src/cmd/setup_probe -- 127.0.0.1 4443 /interop --tls-fingerprint=HEX
```

`track_probe` also implements the Draft 22 `moq-interop-runner` test-client interface, covering 37 test points with TAP 14 output:

```sh
moon run src/cmd/track_probe -- --list
RELAY_URL=moqt://127.0.0.1:4443/interop TLS_DISABLE_VERIFY=1 \
  moon run src/cmd/track_probe -- --test setup-only
```

The interop client also reads `TLS_ROOT` and `TLS_FINGERPRINT` (comma-separated lists), `TLS_SYSTEM_ROOTS=true|false` (only with `TLS_ROOT`), and the existing `TLS_DISABLE_VERIFY`. `TLS_ROOT` and `TLS_FINGERPRINT` can be combined with the corresponding CLI flags; conflicting trust settings fail with a formatted error and exit status 2 instead of silently ignoring one.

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
  cert.pem key.pem --bind=127.0.0.1 --port=4443
# equivalent: --listen-tls-cert=cert.pem --listen-tls-key=key.pem
```

`--listen-tls-generate` creates a fresh ECDSA P-256 self-signed certificate with SAN entries for the listed hosts, valid from one day before startup for 14 days, matching WebTransport's certificate-hash rules. With `--web-http-listen=HOST:PORT`, a plain HTTP/1.1 listener serves the served leaf certificate's lowercase SHA-256 hex at `GET /certificate.sha256` (64 bytes, no trailing newline). Pass that value to `--tls-fingerprint=` / `TLS_FINGERPRINT`, or to the browser WebTransport `serverCertificateHashes` option:

```sh
FP=$(curl -fsS http://127.0.0.1:8080/certificate.sha256)
moon run src/cmd/setup_probe -- 127.0.0.1 4443 /interop --tls-fingerprint="$FP"
```

The relay offers both the raw QUIC ALPN (`moqt-22`) and HTTP/3 (`h3`) on the same UDP port, so browser WebTransport clients can connect with an `https://` URL. Use the publish/subscribe commands above with `--insecure` (loopback only) when TLS verification is not configured. See [relay notes](docs/relay.md) for behavior and scope.

### Browser sample

See the [browser sample guide](src/examples/browser/README.md) for the local relay, Vite server, and publish/subscribe steps.

## Usage

### MoonBit dependency

Add `OJII3/moq-mbt` to `moon.mod`:

```json
{
  "import": {
    "OJII3/moq-mbt": "0.9.0"
  }
}
```

### Native session driver

Applications can use the blocking `NativeClient` facade (`NativeClient::open` and `client.operations()`), as in the [native example](src/examples/native/main.mbt). For direct control, create a `@transport.Connection` with `@transport.Connection::connect_with_trust(host, port, trust=...)` and a Draft 22 `@session.Session` with the native PATH and AUTHORITY SETUP options, then wrap both in `@transport.QuicSessionDriver::new(...)`. `Server::listen_tls(ServerTls::files(cert, key) | ServerTls::generate(hosts), ...)` selects the listener certificate source. The older `Connection::connect(..., insecure~)` and `Server::listen(cert, key, ...)` remain as deprecated compatibility wrappers. See [architecture notes](docs/architecture.md) for session configuration, delivery timeouts, and the driver/transport contract.

### Native publish/subscribe example

[`src/examples/native`](src/examples/native/main.mbt) is a minimal compile-checked Draft 22 client built on the blocking `NativeClient` facade (`NativeClient::open` and `client.operations()`). It publishes one Object and one `PUBLISH_DONE`, or subscribes and prints received Objects:

```sh
moon run --target native src/examples/native -- \
  subscribe 127.0.0.1 4443 /interop my-namespace track0 --insecure
moon run --target native src/examples/native -- \
  publish 127.0.0.1 4443 /interop my-namespace track0 --insecure
```

The example is compiled by the native `moon check` in CI. Use `src/cmd/track_probe` for the full probe suite.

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

`app` and `replay` are optional packages built on the session notices and driver operations:

- `app.SubscriptionQueue` queues `SUBSCRIBE` and `REQUEST_UPDATE` requests. It issues them only while `SessionOperations::backpressured()` is false, stops issuing after GOAWAY or session end, merges repeated updates for one subscription into the latest parameters, retries `RequestUpdatePending` after `retry_interval_ms` (default 100 ms), and does not resend an update after its accepted or rejected notice. `subscribe_latest` / `update_latest` add `FILL_PARAMETERS` for the largest group plus the requested number of earlier groups. Call `poll(ops, now_ms)` on each driver iteration, pass drained notices to `on_notice`, and call `clear()` when reconnecting a new session. See [`src/app/README.md`](src/app/README.md).
- `replay.TrackHistory` is a bounded in-memory object history, and `replay.ReplayResponder` answers peer `SUBSCRIBE`, subscription updates with `FILL_PARAMETERS`, and `FETCH` (including fill fetches) from that history. It rejects unknown tracks with `DOES_NOT_EXIST`, fetches whose start is beyond the largest stored object with `INVALID_RANGE`, and standalone fetches beyond its queue limits with `EXCESSIVE_LOAD`. An empty but valid FETCH range is accepted with an empty stream, and a fill fetch response that would exceed the queue limits aborts its data stream. Fill responses follow the subscription's `GROUP_ORDER` with inner `FILL_PARAMETERS` overriding it. `poll(ops)` pauses while the driver is backpressured and retries while a fetch data stream is still opening. See [`src/replay/README.md`](src/replay/README.md).

Session-level helpers cover the same gaps without the queues. `@session.fill_latest_parameters(previous_groups)` builds the latest-fill `FILL_PARAMETERS` value (`previous_groups = 0` selects the largest group only), and `Session::subscribe_latest_effects` / `update_subscription_latest_effects` (with the matching `SessionOperations` methods) merge it into a request. `Session::goaway_received()` and `goaway_deadline_ms()` expose GOAWAY state. `Session::datagram_track(token)` returns the track a datagram token was sent for, bounded by `SessionConfig::max_datagram_token_tracks` (default 256; 0 is unlimited). `Session::track_request_pending(request_id)` distinguishes a pending local subscription from a terminal one. `Session::abort_fetch_effects` / `SessionOperations::abort_fetch` resets the FETCH data stream of an accepted peer FETCH or fill fetch. Fill fetches inherit their subscription's parameters with inner `FILL_PARAMETERS` overriding them, and peer standalone FETCH relative filters resolve against the publisher's largest published location (or stay open for the application to resolve when the session has no local publisher for the track).

### Configuration and errors

- `SessionConfig` owns per-buffer limits, closed route / completed request retention, `max_peer_update_ids`, `max_pending_peer_updates`, `max_active_namespaces`, `max_datagram_token_tracks`, and the aggregate `max_session_buffered_bytes` budget (64 MiB by default; every retained request record, including active ones, is charged 64 bytes and received-chunk retention is charged). Zero means unlimited for the retention and peer-state bounds and zero capacity for byte buffers.
- `SessionDriverConfig::pending_overflow` defaults to `Backpressure`; `FailSession` turns queue overflow into a terminal `PendingOverflow` failure. Actions that do not fit the pending queue are staged in order up to `max_deferred_actions` (4096) and `max_deferred_bytes` (64 MiB); zero or a negative value disables staging, and a staging overflow terminates the driver with `PendingOverflow`. `SessionDriver::receive` returns `DriverReceiveResult::{Accepted, Backpressure, Closed, DriverFailed}`.
- `TransportConfig` owns native queue, stream, timeout, execution-profile, and close settings (including `close_timeout_ms`). `Event` carries typed `@session.StreamId` and `DatagramSendId` values.
- `RelayConfig` owns relay cache, buffer, link-queue, per-connection peer-FETCH response (`max_fetch_response_bytes`), filter, GOAWAY, `PUBLISH_DONE` retry, and component (`session_config`, `driver_config`, `transport_config`) settings.
- `Trust` selects client certificate verification: `System`, `Roots(TrustRoots { paths, system })`, `Fingerprints(TrustFingerprints { sha256 })`, or `Insecure`. `Roots` with `system=true` loads the configured PEM root files through MsQuic's OpenSSL `CaCertificateFile` in addition to OpenSSL's default verify paths (`SSL_CERT_FILE` / system bundle). `Roots` with `system=false` excludes those default paths during the MsQuic credential load by temporarily setting `SSL_CERT_FILE=/dev/null` and `SSL_CERT_DIR=/nonexistent`, restoring the previous values afterward; client and server MsQuic credential loads are serialized by a native mutex. Because this temporarily changes process-wide environment variables, do not combine it with other threads or libraries in the same process that concurrently load OpenSSL's default trust store; MsQuic credential load errors fail the connection, and `system=true` delegates to OpenSSL's default paths without validating whether those paths exist or load. Custom roots are supported on Linux with the MsQuic OpenSSL backend only and fail closed on other platforms. Fingerprint pins are checked in MoonBit against the peer leaf DER received through MsQuic's portable-certificate event; empty DER rejects the handshake. `ServerTls` selects listener credentials (`Files` or `Generate`). `Files` reads the certificate once, serves a private temporary copy of those same bytes, and hashes the same bytes for `/certificate.sha256`; `Generate` writes an ECDSA P-256 self-signed certificate (CA:FALSE, KeyUsage digitalSignature) to private temporary PEM files. Temporary files are removed as soon as MsQuic loads them. TLS material is read once at startup; hot reload is not supported. The portable-certificate event relies on the MsQuic OpenSSL backend; Schannel's credential and certificate ABI is not targeted.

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
bash scripts/check-relay-webtransport.sh  # native relay WebTransport checks (Playwright Chromium)
bash scripts/check-interop.sh          # protocol / relay interop (Docker)
bash scripts/check-interop-dual.sh     # Native ↔ Browser dual interop
bash scripts/check-native-leaks.sh     # Valgrind leak check (Linux)
bash scripts/check-browser-leaks.sh    # Playwright Chromium leak check
```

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
