# moq-mbt

Media over QUIC (MoQ) Transport implementation in [MoonBit](https://www.moonbitlang.com/), targeting [draft-ietf-moq-transport-22](https://datatracker.ietf.org/doc/draft-ietf-moq-transport/22/).

- **Native**: raw QUIC via [`libmsquic`](https://github.com/microsoft/msquic)
- **Browser**: JavaScript / WebAssembly via WebTransport
- **Relay**: native Draft 22 relay server for raw QUIC clients
- **Sans-I/O**: protocol codec and session state machine are decoupled from network I/O, timers, and platform runtimes
- **Interop**: verified against a pinned aiomoqt relay, including Native ↔ relay ↔ Browser paths

## Packages

| Package | Description | Target |
| :--- | :--- | :--- |
| `OJII3/moq-mbt/moq_core` | Pure sans-I/O protocol rules shared by `protocol`, `session`, `driver`, `relay_core`, and `js_adapter` (filters, fetch ranges, pending budgets, delivery deadlines, hex/sort helpers) | Native, JS |
| `OJII3/moq-mbt/vi64` | Draft 22 vi64 width calculation and validation | Native, JS |
| `OJII3/moq-mbt/lifecycle` | Small proof-enabled lifecycle rules: request ID / track alias allocation, request lifetime, object drain and write accounting | Native, JS |
| `OJII3/moq-mbt/protocol` | Framing, message serialization, SETUP option constants, version / ALPN / implementation name, and encoded-size measurement | Native, JS |
| `OJII3/moq-mbt/session` | Session state machine, SETUP handshake, request lifecycles, and receive budgets | Native, JS |
| `OJII3/moq-mbt/driver` | Portable session action pump with one monotonic clock, bounded queues, and backpressure shared by native and browser adapters | Native, JS |
| `OJII3/moq-mbt/transport` | Native QUIC `Connection`, `Server` listener, `TransportConfig`, `ConnectionOps`, `QuicSessionTransport` / `QuicSessionPump` / `QuicSessionDriver` | Native |
| `OJII3/moq-mbt/relay_core` | Sans-I/O relay state machine: connections, subscriptions, fan-out, cache, fetch logic, drain, and bounded buffers | Native |
| `OJII3/moq-mbt/relay` | Native Draft 22 relay server over raw QUIC | Native |
| `OJII3/moq-mbt/test_support` | Scripted transport, fake clock, and session / driver test helpers | Native, JS |
| `OJII3/moq-mbt/js_adapter` | WebTransport adapter, opaque connection / driver types, browser session facade, and `setup_for_webtransport` | JS (Browser) |
| `OJII3/moq-mbt/interop_fixture` | Deterministic Object payloads, properties, and datagram payloads shared by the native and browser probes | Native, JS |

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

`track_probe` also implements the Draft 22 `moq-interop-runner` test-client interface, covering 37 test points with TAP 14 output:

```sh
moon run src/cmd/track_probe -- --list
RELAY_URL=moqt://127.0.0.1:4443/interop TLS_DISABLE_VERIFY=1 \
  moon run src/cmd/track_probe -- --test setup-only
```

See [interop notes](docs/interop.md) for the relay setup, Docker image, and CI checks, and [local interop notes](docs/interop-local.md) for the runner interface, probe commands, and manual verification.

### Native relay server

Generate a short-lived self-signed EC certificate for loopback use, then start the relay:

```sh
openssl ecparam -name prime256v1 -genkey -noout -out key.pem
openssl req -x509 -new -key key.pem -sha256 -days 1 \
  -subj /CN=localhost -addext 'subjectAltName=DNS:localhost,IP:127.0.0.1' \
  -out cert.pem
moon run --release --target native src/cmd/moq_relay -- \
  cert.pem key.pem --bind=127.0.0.1 --port=4443
```

Use the publish/subscribe commands above with `--insecure` (loopback only). See [relay notes](docs/relay.md) for behavior and scope.

### Browser sample

Start the local interop relay in one terminal:

```sh
nix develop -c scripts/serve-interop-relay.sh
```

Start the sample in another:

```sh
cd src/examples/browser
npm install
npm run dev
```

Open the Vite URL in two tabs and follow the [browser sample guide](src/examples/browser/README.md).

## Usage

### MoonBit dependency

Add `OJII3/moq-mbt` to `moon.mod`:

```json
{
  "import": {
    "OJII3/moq-mbt": "0.8.0"
  }
}
```

### Native session driver

Applications that want a blocking-loop facade can use `NativeClient` (`NativeClient::open`, `operations()`, `next_notice`, `next_opened_stream`, `tick`, `close`), which wraps the pieces below. For direct control, create a `@transport.Connection` with `@transport.Connection::connect` and a Draft 22 `@session.Session` with the native PATH and AUTHORITY SETUP options, then wrap both in `@transport.QuicSessionDriver::new(connection, session, driver_config=..., clock=...)`. `@session.Session::new(role, @protocol.Draft22, setup, config=...)` returns a `Result[Session, SessionError]`, and `@session.ClientHandshake::new` / `@session.ServerHandshake::new` return `Result[..., HandshakeError]`. Server connections come from `@transport.Server::listen` (with `config=@transport.TransportConfig`) and `accept`, and use a `Server`-role session. `QuicSessionDriver` owns a `QuicSessionPump` for the transport-facing plumbing; applications use `operations()` for MoQ operations and object writers, feed typed `@transport.Event` values to `handle_transport_event` (or `deliver_transport_event` to resolve backpressure automatically), and drain `take_notices()` / `take_opened_streams()`. `pump()` / `tick()` advance pending work, `next_deadline_ms()` reports the shared monotonic clock deadline, and `failure()` / `backpressured()` / `input_backpressured()` / `is_closed()` report driver state. The lower-level `QuicSessionPump` exposes `receive` / `receive_result`, `complete_send`, `complete_datagram`, `committed`, and `begin_close` / `poll_close` for adapters such as the relay. See [architecture notes](docs/architecture.md) for session configuration, delivery timeouts, and the driver/transport contract.

### Native publish/subscribe example

[`src/examples/native`](src/examples/native/main.mbt) is a minimal compile-checked Draft 22 client built on the blocking `NativeClient` facade (`NativeClient::open` and `client.operations()`). The facade internally performs `Connection::connect`, `Session::new`, and `QuicSessionDriver` setup, waits for the handshake, and pumps transport events and backpressure, so the example does not manage transport events itself. It publishes one Object and one `PUBLISH_DONE`, or subscribes and prints received Objects:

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

`BrowserClient::connect` returns `Result[BrowserClient, BrowserClientError]` (`Connection(WebTransportError)` for a failed connection, `InvalidSetup(SessionError)` for a local SETUP error). Pass `config=@session.SessionConfig`, `driver_config=@driver.SessionDriverConfig`, `desired_subscriptions=...`, and `certificate_hashes=...` as needed. Call `start()`, wait for the `SessionNotice::Control(ControlNotice::HandshakeCompleteNotice(...))` notice, then use `operations()`, `next_notice()`, and `next_opened_stream()`; `backpressured()`, `input_backpressured()`, and `is_closed()` report driver state, `negotiated_version()`, `offered_version()`, `was_closed_locally()`, and `receiving_paused()` read connection state, and `close(code, reason)` / `closed()` end the connection. See [`src/js_adapter/README.md`](src/js_adapter/README.md) for configuration, certificate pinning, subscription restoration, and adapter details.

### Configuration and errors

- `SessionConfig` owns per-buffer limits, closed route / completed request retention, `max_peer_update_ids`, `max_pending_peer_updates`, `max_active_namespaces`, and the aggregate `max_session_buffered_bytes` budget (64 MiB by default; every retained request record, including active ones, is charged 64 bytes and received-chunk retention is charged). Zero means unlimited for the retention and peer-state bounds and zero capacity for byte buffers.
- `SessionDriverConfig::pending_overflow` defaults to `Backpressure`; `FailSession` turns queue overflow into a terminal `PendingOverflow` failure. Actions that do not fit the pending queue are staged in order up to `max_deferred_actions` (4096) and `max_deferred_bytes` (64 MiB); zero or a negative value disables staging, and a staging overflow terminates the driver with `PendingOverflow`. `SessionDriver::receive` returns `DriverReceiveResult::{Accepted, Backpressure, Closed, DriverFailed}`.
- `TransportConfig` owns native queue, stream, timeout, execution-profile, and close settings (including `close_timeout_ms`). `Event` carries typed `@session.StreamId` and `DatagramSendId` values.
- `RelayConfig` owns relay cache, buffer, link-queue, per-connection peer-FETCH response (`max_fetch_response_bytes`), filter, GOAWAY, `PUBLISH_DONE` retry, and component (`session_config`, `driver_config`, `transport_config`) settings.
- `SessionError::protocol_close_code()` returns a connection close code only for peer protocol violations; local API misuse, encoding failures, and stream-scoped failures return `None`, and the driver closes those with internal error code 1. See [CHANGELOG.md](CHANGELOG.md) for the breaking changes in this release.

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
- [Test support](src/test_support/README.md)
- [Native publish/subscribe example](src/examples/native/main.mbt)
- [Browser sample guide](src/examples/browser/README.md)

## References

- [MoQ Transport Draft 22](https://datatracker.ietf.org/doc/draft-ietf-moq-transport/22/)
- [openmoq/moq5](https://github.com/openmoq/moq5)
- [aiomoqt](https://github.com/gmarzot/aiomoqt)
- [libmsquic](https://github.com/microsoft/msquic)
