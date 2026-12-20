# moq-mbt

Media over QUIC (MoQ) Transport implementation in [MoonBit](https://www.moonbitlang.com/).

## Overview

`moq-mbt` is a cross-platform implementation of the MoQ Transport protocol targeting **draft-ietf-moq-transport-22** (Draft 22). It provides both native QUIC (via MsQuic) and browser WebTransport adapters.

## Features

- **Specification**: Targeting [draft-ietf-moq-transport-22](https://datatracker.ietf.org/doc/draft-ietf-moq-transport/22/)
  - SETUP handshake (`moqt-22` ALPN / WebTransport subprotocol)
  - Multi-track Publish and Subscribe lifecycles
  - Namespace publication and subscription
  - FETCH with LOCATION_FILTER ranges and fill fetch streams
  - Range Filters on subscriptions and fetches
  - SUBSCRIBE_TRACKS, PUBLISH_SKIPPED, and TRACK_STATUS
  - Publisher-initiated PUBLISH acceptance and rejection
  - Subgroup streams and Object Datagrams
  - `GOAWAY` handling and graceful session draining
- **Multi-Target Support**:
  - **Native**: Built with [`libmsquic`](https://github.com/microsoft/msquic) for raw QUIC networking.
  - **Browser**: Built for JavaScript / WebAssembly environments via the browser's WebTransport API.
- **Sans-I/O Architecture**: The protocol encoding/decoding and session state machine are decoupled from network I/O, timers, and platform runtimes.
- **Interoperability**: Native QUIC ↔ aiomoqt relay ↔ Browser WebTransport interoperability is covered by the pinned relay probes.

## Packages

| Package | Description | Target |
| :--- | :--- | :--- |
| `OJII3/moq-mbt/moq_core` | Pure sans-I/O protocol rules shared by the session | Native, JS |
| `OJII3/moq-mbt/protocol` | Framing, message serialization, and deserialization | Native, JS |
| `OJII3/moq-mbt/session` | Session state machine and request lifecycles | Native, JS |
| `OJII3/moq-mbt/driver` | Portable session action pump and driver shared by native and browser adapters | Native, JS |
| `OJII3/moq-mbt/transport` | Native QUIC client, `SessionTransport` adapter, and QUIC session driver facade | Native |
| `OJII3/moq-mbt/test_support` | Scripted transport for tests using `SessionDriver` | Native, JS |
| `OJII3/moq-mbt/js_adapter` | WebTransport client adapter and browser session facade | JS (Browser) |

## Quick Start

### Prerequisites

Using Nix:

```sh
nix develop
```

Without Nix:
- [MoonBit CLI](https://www.moonbitlang.com/download/) (`moon`)
- `libmsquic` (for native target)
- Node.js 20+ and Chromium (for browser target)
- Docker (for the interop relay scripts)

### CLI Probes (Native)

#### Build

```sh
moon build --target native src/cmd/setup_probe
moon build --target native src/cmd/track_probe
```

#### Handshake Probe (`setup_probe`)

Verify connection and SETUP handshake with a relay:

```sh
moon run src/cmd/setup_probe -- <HOST> <PORT> <PATH> [--insecure]

# Example
moon run src/cmd/setup_probe -- 127.0.0.1 4443 /interop --insecure
```

#### Track Operations (`track_probe`)

```sh
# Publish tracks (HOST PORT PATH NAMESPACE TRACK GROUPS OBJECTS_PER_GROUP)
moon run src/cmd/track_probe -- publish 127.0.0.1 4443 /interop my-namespace track0 2 5 --insecure

# Subscribe to tracks
moon run src/cmd/track_probe -- subscribe 127.0.0.1 4443 /interop my-namespace track0 2 5 --insecure

# Send a 2 MiB Object payload through the incremental writer on both sides
moon run src/cmd/track_probe -- publish 127.0.0.1 4443 /interop my-namespace large 1 1 --object-bytes=2097152 --insecure
moon run src/cmd/track_probe -- subscribe 127.0.0.1 4443 /interop my-namespace large 1 1 --object-bytes=2097152 --insecure

# Other commands
moon run src/cmd/track_probe -- lifecycle 127.0.0.1 4443 /interop --insecure
moon run src/cmd/track_probe -- namespace 127.0.0.1 4443 /interop --insecure
moon run src/cmd/track_probe -- fetch 127.0.0.1 4443 /interop my-namespace track0 0 0 1 2 2 --insecure
moon run src/cmd/track_probe -- late-join 127.0.0.1 4443 /interop my-namespace track0 --insecure
moon run src/cmd/track_probe -- datagram-smoke 127.0.0.1 4443 /interop --insecure
```

`fetch` takes `START_GROUP START_OBJECT END_GROUP END_OBJECT OBJECTS_PER_GROUP`.
An end object of `0` selects the end of the end group. `late-join` fetches
group 0 and then joins the live track for group 1; its publisher counterpart
uses `--wait-for-fetch --fetch-after-groups=1`.

#### MoQ Interop Runner client mode

`track_probe` also provides the Draft 22 native-QUIC test-client interface for
[`moq-interop-runner`](https://github.com/englishm/moq-interop-runner). It
supports 37 test points: the control-plane scenarios (`setup-only`,
`announce-only`, `publish-namespace-done`,
`subscribe-namespace-lifecycle`,
`publish-namespace-multi-publisher-retention`, `subscribe-error`,
`rendezvous-timeout`, `announce-subscribe`, `subscribe-before-announce`,
`publish-track-only`, `publish-track-subscribe`,
`publish-namespace-done-track`, `subscribe-cancel-live`,
`namespace-discovery`), the data-plane scenarios (`data-subgroup-basic`,
`fetch`, `fetch-descending`, `fetch-error-recovery`, `join`), and the 18
`moq-test-*` tuple vectors (`moq-test-subgroup-per-group-eog`,
`moq-test-subgroup-per-group-no-eog`,
`moq-test-subgroup-per-group-nonzero-start`,
`moq-test-subgroup-per-object`,
`moq-test-subgroup-per-object-sparse-ids`,
`moq-test-two-subgroups-eog`, `moq-test-two-subgroups-no-eog`,
`moq-test-datagram`, `moq-test-datagram-nonzero-start`,
`moq-test-datagram-sparse-ids`, `moq-test-datagram-eog`,
`moq-test-extensions`, `moq-test-extensions-integer-only`,
`moq-test-extensions-variable-only`, `moq-test-object-fragmentation`,
`moq-test-object-large-id`, `moq-test-increments`, and
`moq-test-forward-zero`). The client reports the test points it implements
with `--list`; the three media-fixture scenarios are outside that set.

```sh
moon run src/cmd/track_probe -- --list
RELAY_URL=moqt://127.0.0.1:4443/interop \
  TLS_DISABLE_VERIFY=1 \
  moon run src/cmd/track_probe -- --test setup-only
```

The Runner may pass the same settings as `--relay`, `--test`,
`--tls-disable-verify`, and `-v`/`--verbose`, or through `RELAY_URL`,
`TESTCASE`, `TLS_DISABLE_VERIFY`, and `VERBOSE`. `TLS_DISABLE_VERIFY` and
`VERBOSE` accept `1`, `true`, or `yes` case-insensitively; verbose progress is
written to stderr so stdout stays valid TAP. Empty `TESTCASE` and `RELAY_URL`
values are treated as unset, so `TESTCASE=` runs the full suite. A missing or
invalid relay URL fails with exit code 1, and selecting an unsupported test
emits a TAP `SKIP` and exits with code 127.

Results are written to stdout in TAP version 14 format. The header identifies
`moq-mbt` `0.6.0` and the offered `moqt-22` ALPN. Each non-skipped test point
includes YAML diagnostics with `duration_ms`, `implementation_version`,
`test_spec_revision` where the test has a revisioned prose specification
(`subscribe-namespace-lifecycle` and
`publish-namespace-multi-publisher-retention` are revision 1;
`data-subgroup-basic` is revision 2), `sessions`, and a failure `message`.
Each session reports the logical role, `moqt_version`, `transport`, the
negotiated `alpn` when available, and the QUIC Initial Destination Connection
ID as lowercase hex when available.

Build the Runner-compatible Docker image from the repository root:

```sh
docker build -f docker/interop-client.Dockerfile -t moq-mbt-interop-client:latest .
docker run --rm moq-mbt-interop-client:latest --list
docker run --rm \
  -e RELAY_URL=moqt://relay:4443/interop \
  -e TESTCASE=setup-only \
  -e TLS_DISABLE_VERIFY=1 \
  moq-mbt-interop-client:latest
```

The image is published to `ghcr.io/ojii3/moq-mbt-interop-client` on pushes to
`main` (`:latest`) and release tags. Release tags are prefixed with the
supported MOQT draft, for example `draft22-v0.6.0`.

The relay hostname must be reachable from the container's Docker network.

### Browser Sample

Start the local interop relay in one terminal:

```sh
nix develop -c scripts/serve-interop-relay.sh
```

Keep it running. The script prints the relay URL and its base64 SHA-256
certificate hash.

In another terminal, start the browser sample:

```sh
cd src/examples/browser
npm install
npm run dev
```

Open the URL printed by Vite. In two tabs, enter the relay URL and certificate
hash printed by the relay script, using the same namespace and track in both.
The WebTransport URL is `https://127.0.0.1:4443/`.
Choose **Publish** in one tab and **Subscribe** in the other, then select
**Connect** in each. When the publisher shows `published` and the subscriber
shows `ready`, select **Start transfer** in both tabs. The subscriber should
finish with `passed`; select **Close publisher** after the publisher shows
`publishing-done`. Press Ctrl+C in the relay terminal to stop and remove it.

See the [browser sample guide](src/examples/browser/README.md) for more details.

## Usage

### MoonBit Dependency

Add `OJII3/moq-mbt` to `moon.mod`:

```json
{
  "import": {
    "OJII3/moq-mbt": "0.6.0"
  }
}
```

### Native Session Driver API

In MoonBit code built for the native target, connect a `@transport.Client` and create a Draft 22 `@session.Session` with the native PATH and AUTHORITY SETUP options, then wrap both in `@transport.QuicSessionDriver::new(client, session)` (optionally passing `clock=...`). Session, driver, and transport APIs use typed identifiers: `@session.StreamId` for transport streams, `@session.RequestId` for requests, `@session.TrackAlias` for track aliases, `@session.ObjectStreamToken` for Object streams, and `@session.DatagramToken` for Object Datagram sends; adapters convert to raw transport IDs only at the backend boundary. The facade installs the shared monotonic clock, sets the stream delivery capability, and constructs the same `SessionDriver` used by `BrowserClient`. Feed raw `@transport.Event` values to `handle_transport_event` and drain `take_notices` and `take_opened_streams`; use `pump` or `tick` for pending actions and deadlines, and `failure` for terminal driver failures. Use `QuicSessionDriver::operations()` to call MoQ operations on the driver-owned `@driver.SessionOperations` handle: each operation drains session notices into the driver, advances the shared clock, and routes emitted actions through the driver's bounded pending queue and pump, returning `Result[..., @driver.SessionOperationError]` instead of raw actions. `open_object_group` and `begin_object` return driver-owned `SessionObjectGroupWriter` and `SessionObjectWriter` handles whose operations route actions the same way. The facade does not expose the raw `Session` or a raw action dispatch method. Callers using a raw Sans-I/O `@session.Session` without a driver can also use `@driver.SessionDriver::dispatch`, or call `session.take_notices()` after raw operations. `QuicSessionTransport` exposes the native `SessionTransport` implementation for callers that construct their own `SessionDriver`.

Delivery Timeout policy belongs to `Session`: it computes deadlines for timed Object chunks and datagrams and decides the protocol actions, stop codes, notices, and pending-send cleanup when a deadline expires. `SessionDriver` owns the shared monotonic clock and only enforces timing and action scheduling; when a queued timed action is past its deadline, the driver drops that queued action and reports the neutral `@session.ActionDeadlineExpired(@session.TimedActionId)` event (`StreamSend` or `DatagramSend`) to the session. The session applies the same local send-stop behavior for an expired chunk and clears the pending datagram send for an expired datagram.

### Session Configuration

`@session.Session::new(version, setup, config=config)` accepts a
`@session.SessionConfig` value; omit `config` to use `SessionConfig::default()`.
All limits are `UInt64` and are centralized in one config:

| Field | Default | Meaning |
| --- | --- | --- |
| `control_stream_buffer_limit` | 1 MiB | Peer control-stream receive buffer |
| `request_stream_buffer_limit` | 65546 bytes | Inbound request-stream message buffer for all request families, including peer requests and local responses |
| `fetch_data_buffer_limit` | 1 MiB | Inbound FETCH data-stream buffer |
| `unclassified_stream_buffer_limit` | 1 MiB | Header buffer before an inbound stream's type is known |
| `max_object_buffer_bytes` | 16 MiB | One incoming Subgroup/Object buffer |
| `max_closed_request_stream_routes` | 1024 | Retained tombstones for fully closed request-stream routes |

Byte limits are buffer capacities; `0` gives that buffer zero capacity. For
`max_closed_request_stream_routes`, `0` means unlimited retention; active routes
are never evicted and the oldest closed route is evicted when a positive bound
is exceeded. `WebTransportSessionDriver::from_setup` and
`BrowserClient::connect` accept the same `config` argument. Native callers
create the configured `Session` and pass it to `QuicSessionDriver::new`.

### Browser Client API

In MoonBit code built for JavaScript, create the SETUP value and pass it with
the relay URL to `BrowserClient::connect`:

```moonbit
let setup : @protocol.Setup = { options: [] }
let client_result = @js_adapter.BrowserClient::connect(
  "https://relay.example/interop",
  setup,
)
```

`BrowserClient::connect` returns a `Result`; handle its error before using the client.
Optional `desired_subscriptions=...` restores subscriptions after reconnecting,
and `config=@session.SessionConfig::default()` with field overrides customizes
the session buffer and request-route tombstone limits described above. Call
`start()`, then consume `next_notice()` until `HandshakeComplete` before making
requests through `operations()`, which drains notices, advances the shared
clock, and routes actions through the driver's bounded pending queue and pump.
Failures are reported as `@driver.SessionOperationError`. Call
`close(code, reason)` when the application is done.

See [`src/js_adapter/README.md`](src/js_adapter/README.md) for the complete
adapter API, certificate pinning, browser requirements, buffer limits, and
datagram behavior. The [browser sample guide](src/examples/browser/README.md)
shows the API in a runnable publish/subscribe flow.

## Testing

```sh
# Unit tests
moon test

# Protocol and relay interoperability checks
# (requires Nix devShell and Docker)
bash scripts/check-interop.sh

# Native ↔ Browser dual interop check
bash scripts/check-interop-dual.sh

# Native memory leak check with Valgrind (Linux)
bash scripts/check-native-leaks.sh

# Browser WebTransport memory leak check with Playwright Chromium
bash scripts/check-browser-leaks.sh
```

The interop scripts run a pinned aiomoqt Draft 22 relay in Docker. They cover
multi-Group/Object transfer, a 2 MiB Object through the incremental writer,
same-track fan-out to three Native subscribers, Native/Browser large payloads
and Object Datagrams, standalone FETCH with object offsets, late join, and all
37 supported moq-interop-runner client scenarios. See
[interop notes](docs/interop.md).

## Documentation

- [Architecture notes](docs/architecture.md): Session state machine and transport boundary
- [Interop notes](docs/interop.md): Pinned relay, tested scenarios, and scope
- [JavaScript adapter](docs/js-adapter.md): WebTransport details, buffer ownership, and FFI policy
- [Browser sample guide](src/examples/browser/README.md): Running the browser demo

## References

- [MoQ Transport Draft 22](https://datatracker.ietf.org/doc/draft-ietf-moq-transport/22/)
- [openmoq/moq5](https://github.com/openmoq/moq5)
- [aiomoqt](https://github.com/gmarzot/aiomoqt)
- [libmsquic](https://github.com/microsoft/msquic)
