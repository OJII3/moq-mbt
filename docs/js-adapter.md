# JavaScript adapter boundary

The JavaScript-only adapter lives in `src/js_adapter` and is published as
`OJII3/moq-mbt/js_adapter`. Its package supports only the `js` target. The
native MsQuic transport and command packages remain native-only, while
`protocol` and `session` stay independent of JavaScript packages.

This page records the JavaScript boundary and byte-conversion rules. For the
public API (`BrowserClient`, `WebTransportSessionDriver`,
`WebTransportConnection`, `setup_for_webtransport`), configuration (`config`
and `driver_config`), error types, URL validation, and backpressure behavior, see
[`src/js_adapter/README.md`](../src/js_adapter/README.md). The session,
driver, and transport contracts shared with the native adapter are described in
[architecture notes](architecture.md).

The JavaScript FFI stays primitive: it parses URLs and exposes browser API
objects and statuses. URL admission, `moqt:` to `https:` translation, API
availability decisions, error messages, and backpressure handling live in
MoonBit. The adapter exposes no JS handles as public fields. Read-only connection state is reachable through facade methods (`negotiated_version()`, `offered_version()`, `stream_statistics()`, `was_closed_locally()`, `receiving_paused()`, `backpressured()`, `input_backpressured()`, `is_closed()`) instead of the former `connection` / `driver` fields.

`setup_for_webtransport(setup)` lives in `js_adapter` (not `protocol`); it
replaces the former `protocol`-side `Setup::for_webtransport`. It removes the
Native-only PATH and AUTHORITY options that the WebTransport URL supplies, and
`WebTransportSessionDriver::from_setup` / `BrowserClient::connect` use it when
creating a Draft 22 session. The WebTransport subprotocol string
`moqt-22` comes from `protocol.alpn_for(Draft22)` and the implementation name
comes from `protocol.implementation_name_bytes`; the adapter does not define
its own version constants.

`WebTransportConnection`, `WebTransportSessionDriver`, and `BrowserClient` are
opaque public types. `WebTransportConnection::connect` returns
`Result[WebTransportConnection, WebTransportError]`; `BrowserClient::connect`
returns `Result[BrowserClient, BrowserClientError]` with
`BrowserClientError::Connection(WebTransportError)` for connection failures and
`BrowserClientError::InvalidSetup(SessionError)` for a local SETUP that the
session cannot encode. See the [adapter README](../src/js_adapter/README.md)
for the full error, configuration, and backpressure contract.

On MoonBit's JavaScript backend, `Bytes` and `Uint8Array` share the same
representation. The adapter conversions therefore create aliases, not copies.
A Uint8Array view carries its own `byteOffset` and `byteLength`; converting the
view preserves that extent. Do not replace the view with its full backing
ArrayBuffer. Treat received views as borrowed while the JavaScript producer may
reuse or mutate their storage. Copy bytes before retaining them across async
work or handing them to code that assumes immutable ownership.

The dependency remains confined to `js_adapter` and does not enter
the `protocol` or `session` package interfaces.
