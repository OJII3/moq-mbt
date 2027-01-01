# browser_transport

`WebTransportConnection::connect` accepts an `https://` URL or a `moqt://` URI.
URL admission is decided in MoonBit, not in the JavaScript FFI: the FFI only
returns the browser's parsed URL components. Failures are `WebTransportError`
values.

WebTransport is available only in secure contexts. If the API is missing, the
module still imports and `WebTransportConnection::connect` returns
`WebTransportError::ApiUnavailable` instead of throwing from the FFI. The
binding also requires the `protocols` constructor option and the `protocol`
property. As of 2026-10-23, those negotiation features are supported by Chrome
143+, Edge 143+, Firefox 155+, and Safari 26.4+. Browser support changes over
time; check the browser's WebTransport support before connecting.

By default, certificate verification uses the browser's Web PKI. For an
explicitly trusted local or ephemeral certificate, pass the SHA-256 hashes as
`certificate_hashes=hashes` to `WebTransportConnection::connect`. This opts into
the WebTransport certificate-hash mechanism and its browser restrictions; it
does not disable TLS verification.

Low-level transport handles (stream writes, datagrams, and
`next_stream_event`) are intentionally reachable only through a
`WebTransportConnection` obtained directly from `WebTransportConnection::connect`,
not through the facades. See
[the JavaScript boundary notes](#javascript-boundary) below.

## JavaScript boundary

On MoonBit's JavaScript backend, `Bytes` and `Uint8Array` share the same
representation, so the adapter conversions alias rather than copy. A
Uint8Array view carries its own `byteOffset` and `byteLength`; converting the
view preserves that extent, so do not replace the view with its full backing
ArrayBuffer. See `uint8array_to_bytes` for the retention rule on received
views.

## Streams

`open_unidirectional()` and `open_bidirectional()` resolve to opaque `Int64`
references shared with peer-opened streams; see their docs and
`next_stream_event` for event ordering and copy behavior. `StreamStarted`
identifies a peer-opened stream and `LocalStreamOpened` reports a stream
already returned by a local open call. Each incoming stream has its own reader
loop, so a stalled stream does not block other streams.

Exceeding a stream or event limit stops only the affected stream and emits
`StreamOverflow`; the session turns that into a `StreamDropped` notice and
continues. A control stream overflow still fails the session.

## Datagrams

See `send_datagram` and `next_datagram` for the datagram send and receive
contracts. Datagrams are best effort and do not guarantee ordering or
application delivery.

## Session driver

Pass `desired_subscriptions`, `config`, and `driver_config` on connect or
`from_setup` as needed; field meanings, defaults, and zero semantics are
documented on `WebTransportConfig`, `SessionConfig`, and `SessionDriverConfig`.
Operation routing, `SessionObjectGroupWriter` / `SessionObjectWriter` handles,
`SessionOperationError`, and `SessionDriverConfig` limits follow the
[driver contract in the architecture notes](../../docs/architecture.md);
writer methods are documented in `src/driver/driver_operations_generated.mbt`.

The adapter pauses its stream readers, incoming-stream accept loops, and
datagram reader only while `input_backpressured()` is true, and resumes them
after the application drains notices and opened streams; no notice or event is
lost across the pause.

The transport returns `Retry` before writing when the local browser send budget
is full; stream-local and queue-full write failures map to stream outcomes
instead of terminating the session, while connection-level failures remain
connection failures.

Stream opens check the adapter's pending-open and active-outgoing limits
synchronously before returning `Accepted`. The browser's
[`createUnidirectionalStream` / `createBidirectionalStream`](https://www.w3.org/TR/webtransport/)
can still reject asynchronously with a local quota or stream-state error (for
example `QuotaExceededError`). Because `SessionTransport::open_stream` has
already returned `Accepted` and its completion callback has no retry outcome,
such an asynchronous failure maps to `OpenFailed` and terminates the session
through `TransportFailed` rather than retrying. Callers should keep concurrent
stream opens within the adapter's limit.

`SendCompleted` represents the backend's completion point; see `write_stream`
and `StreamDataCommitted` for local acceptance and close semantics. A
successful final close waits for the
[WebTransport close algorithm](https://www.w3.org/TR/webtransport/#webtransport-send-stream)
to reach the QUIC all-data-committed state.

A queued FIN can still be aborted before the underlying close begins. Once
close is in flight, the
[Streams standard](https://streams.spec.whatwg.org/#writable-stream-finish-in-flight-close)
allows it to finish despite a concurrent abort; the browser API cannot promise
a RESET at that point. Policies requiring abort throughout the period before
QUIC commitment therefore require a backend with that capability.

## Browser client facade

`BrowserClient` wraps a connection and session driver. Configuration uses the
typed parameters on connect and `from_setup`; subscription restoration is
described in the [architecture notes](../../docs/architecture.md). The facade
does not access `window` or `document` during import.

See [`examples/browser`](../../examples/browser) for a runnable publish /
subscribe page.
