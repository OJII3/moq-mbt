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
| `OJII3/moq-mbt/moq_core` | Pure sans-I/O protocol rules shared by the session | Native, JS |
| `OJII3/moq-mbt/protocol` | Framing and message serialization | Native, JS |
| `OJII3/moq-mbt/session` | Session state machine and request lifecycles | Native, JS |
| `OJII3/moq-mbt/driver` | Portable session action pump shared by native and browser adapters | Native, JS |
| `OJII3/moq-mbt/transport` | Native QUIC `Connection`, `Server` listener, `SessionTransport`, and `QuicSessionDriver` | Native |
| `OJII3/moq-mbt/relay_core` | Sans-I/O relay state machine: connections, subscriptions, fan-out, cache, and fetch logic | Native, JS |
| `OJII3/moq-mbt/relay` | Native Draft 22 relay server over raw QUIC | Native |
| `OJII3/moq-mbt/test_support` | Scripted transport for tests | Native, JS |
| `OJII3/moq-mbt/js_adapter` | WebTransport adapter and browser session facade | JS (Browser) |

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
    "OJII3/moq-mbt": "0.7.0"
  }
}
```

### Native session driver

Create a `@transport.Connection` with `@transport.Connection::connect` and a Draft 22 `@session.Session` with the native PATH and AUTHORITY SETUP options, then wrap both in `@transport.QuicSessionDriver::new(connection, session)`. Server connections come from `@transport.Server::listen` and `accept` and use a `Server`-role session. Use `operations()` for MoQ operations and object writers, feed raw transport events to `handle_transport_event`, and drain `take_notices` / `take_opened_streams`; `pump` / `tick` advance pending work, and `failure` reports terminal driver errors. See [architecture notes](docs/architecture.md) for session configuration, delivery timeouts, and the driver/transport contract.

### Browser client

```moonbit
let setup : @protocol.Setup = { options: [] }
let client_result = @js_adapter.BrowserClient::connect(
  "https://relay.example/interop",
  setup,
)
```

`BrowserClient::connect` returns a `Result`. Call `start()`, wait for the `HandshakeComplete` notice, then use `operations()` and `next_notice()`; call `close(code, reason)` when done. See [`src/js_adapter/README.md`](src/js_adapter/README.md) for configuration, certificate pinning, subscription restoration, and adapter details.

## Testing

```sh
moon test                              # unit tests
moon bench --target native --release   # protocol / session / driver benchmarks
bash scripts/check-relay.sh            # native relay server checks (no Docker)
bash scripts/check-interop.sh          # protocol / relay interop (Docker)
bash scripts/check-interop-dual.sh     # Native ↔ Browser dual interop
bash scripts/check-native-leaks.sh     # Valgrind leak check (Linux)
bash scripts/check-browser-leaks.sh    # Playwright Chromium leak check
```

## Documentation

- [Architecture notes](docs/architecture.md)
- [Relay notes](docs/relay.md)
- [Interop notes](docs/interop.md)
- [Local interop notes](docs/interop-local.md)
- [JavaScript adapter](docs/js-adapter.md)
- [WebTransport adapter](src/js_adapter/README.md)
- [Browser sample guide](src/examples/browser/README.md)

## References

- [MoQ Transport Draft 22](https://datatracker.ietf.org/doc/draft-ietf-moq-transport/22/)
- [openmoq/moq5](https://github.com/openmoq/moq5)
- [aiomoqt](https://github.com/gmarzot/aiomoqt)
- [libmsquic](https://github.com/microsoft/msquic)
