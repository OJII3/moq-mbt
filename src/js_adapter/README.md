# WebTransport adapter

`WebTransportConnection::connect` accepts an `https://` URL or a `moqt://` URI. For `moqt:`
it preserves the authority, path, and query while opening the corresponding
`https://` URL. URL admission is decided in MoonBit, not in the JavaScript FFI:
the FFI only returns the browser's parsed URL components, while MoonBit
validates the scheme, requires a host name, rejects credentials and fragments,
and performs the `moqt:` to `https:` translation. Failures are typed as
`WebTransportError` (`InvalidUrl`, `UnsupportedScheme`, `MissingHost`,
`UrlHasCredentials`, `UrlHasFragment`). A missing browser API is reported as
`WebTransportError::ApiUnavailable` instead of throwing from the FFI.

It offers the WebTransport
subprotocol `moqt-22`, as required by MOQT Draft 22. Once `ready` fulfills, the
server-selected `protocol` must equal `moqt-22`; an empty or different selection
returns `Err(WebTransportFailure)`. The relay must advertise and select this protocol through
WebTransport's `WT-Available-Protocols` negotiation.

WebTransport is available only in secure contexts. If the API is missing, the
module still imports; `WebTransportConnection::connect` returns
`Err(WebTransportError::ApiUnavailable)`.
The binding also requires the `protocols` constructor option and the `protocol`
property. As of 2026-10-23, those negotiation features are supported by Chrome
143+, Edge 143+, Firefox 155+, and Safari 26.4+. Browser support changes over
time; check the browser's WebTransport support before connecting.

By default, certificate verification uses the browser's Web PKI. For an
explicitly trusted local or ephemeral certificate, pass
the SHA-256 hashes as `certificate_hashes=hashes` to `WebTransportConnection::connect`.
This opts into the WebTransport certificate-hash mechanism and its browser
restrictions; it does not disable TLS verification.

`ready()` resolves to `Ok(protocol)` or `Err(WebTransportFailure)`, including
typed error name, message, source, and stream error code. `wait_ready(timeout_ms)`
returns `Ok(false)` and closes a connection that did not become ready before the
deadline. Calling `close` while connecting cancels the connection. The returned
`closed` promise resolves once with `LocalClose`, `PeerClose`, or `Failed`.
`close` is idempotent, accepts only unsigned 32-bit codes, and rejects reasons
whose UTF-8 encoding exceeds the WebTransport API's 1024-byte limit.
Close-argument failures are also `WebTransportError` values (`InvalidCloseCode`,
`CloseReasonTooLong`).

The adapter's public surface is `WebTransportConnection`,
`WebTransportSessionDriver`, the `BrowserClient` facade, and
`setup_for_webtransport`. Internal JS handles and adapter state are not exposed
as fields. `WebTransportConnection` exposes read-only transport state through
methods such as `protocol()`, `datagram_capability()`, `stream_statistics()`,
`negotiated_version()`, `offered_version()`, and `was_closed_locally()`. The
facades (`WebTransportSessionDriver` and `BrowserClient`) expose the operations
and session state applications need: `negotiated_version()`, `offered_version()`,
`stream_statistics()`, `was_closed_locally()`, `receiving_paused()`,
`backpressured()`, `input_backpressured()`, and `is_closed()`, along with their
operations, notice, and stream methods. Low-level transport handles (stream writes, datagrams, and
`next_stream_event`) are intentionally reachable only through a
`WebTransportConnection` obtained directly from `WebTransportConnection::connect`,
not through the facades. See
[`docs/js-adapter.md`](../../docs/js-adapter.md) for the JavaScript boundary
notes (byte aliasing and FFI policy).

## Errors

Every adapter error exposes `message()` and `Show`:

- `WebTransportError` is the transport layer: URL admission, missing browser
  API, connection setup failure, and close-argument validation.
- `BrowserClientError` is the facade connect layer: `Connection(WebTransportError)`
  for a failed connection or `InvalidSetup(@session.SessionError)` for a local
  SETUP the session cannot encode. Its `message()` delegates to the wrapped
  error, so callers can render the full cause without matching every layer.
- `@session.SessionError` is the session layer used by `Session`,
  `SessionOperations`, and `BrowserClientError::InvalidSetup`.

## Streams

`open_unidirectional()` and `open_bidirectional()` resolve to opaque `Int64`
references. Peer streams use the same reference space. Consume
`next_stream_event()` for `StreamStarted`, `LocalStreamOpened`, `Data`, `StreamFinished`,
`StreamReset`, `SendStopped`, `StreamOverflow`, `StreamAcceptFailed`, and
`ConnectionClosed`. `StreamAcceptFailed` reports a failed incoming stream accept
loop instead of silently stopping acceptance.
`StreamStarted` is queued before that stream's first data or finish event.
`StreamStarted` identifies a peer-opened stream; `LocalStreamOpened` reports a
stream already returned by a local open call.
Each incoming stream has its own reader loop, so a stalled stream does not
block other streams.

Call `write_stream(reference, bytes, fin=...)` to send in call order. It waits
for `writer.ready` before each write and closes the send side after a final
write. A successful result means the browser accepted the write; WebTransport
does not expose QUIC acknowledgement for this operation. Call
`cancel_stream_read(reference, error_code)` to stop the receive side or
`abort_stream_write(reference, error_code)` to reset the send side.

The adapter bounds active incoming streams and active outgoing streams
independently (64 each) and pending local stream opens (64). Separating the
limits keeps local subscriptions from consuming the capacity reserved for peer
publishers. Queued writes are bounded by 256 operations and 1 MiB; queued
stream events by 256 events and 1 MiB of data. Exceeding an event or active
stream limit stops only the affected stream and emits `StreamOverflow` with
`EventQueueCount`, `EventQueueBytes`, or `ActiveStreamLimit`. The session turns
that into a `StreamDropped` notice and continues; a control stream overflow is
still a session failure because the protocol cannot continue without it.
`stream_statistics()` reports active incoming and outgoing counts, per-reason
overflow counters, and the last stopped stream. Event data is copied from the
exact Uint8Array view range into MoonBit-owned bytes.

## Datagrams

`datagram_capability()` reports whether the browser exposes WebTransport
datagrams and its current maximum payload size. `send_datagram(bytes)` writes
those bytes directly; the adapter adds no MoQ or HTTP Datagram framing. It
starts the browser write without waiting for `writer.ready` when the writable
stream has capacity, and it does not await the write promise before issuing the
next send. The send queue is limited to 64 datagrams and 1 MiB. A successful
result means the local Web Streams write completed. Datagrams are best effort: this does not
confirm QUIC acknowledgement, peer receipt, ordering, or application delivery.
Unsupported datagrams, oversized payloads, a full send queue, connection close,
and browser write rejection return distinct errors.

`next_datagram()` yields one received payload per event, preserving datagram
boundaries and copying the exact Uint8Array view range. The receive queue is
limited to 256 datagrams and 1 MiB; reaching either limit emits
`DatagramReceiveQueueFull` and stops the local datagram reader. A failed
datagram reader is reported as `DatagramReceiveFailed` instead of being treated
as a clean close. Connection close releases the reader and writer and resolves
waiting reads with `DatagramsClosed`.

## Session driver

`WebTransportSessionDriver::from_setup(connection, setup)` creates a Draft 22
`Session` and uses `setup_for_webtransport(setup)` to remove Native-only PATH
and AUTHORITY parameters from its SETUP options; the WebTransport URL supplies
those values. The same helper is public as
`@js_adapter.setup_for_webtransport(setup)`, and the WebTransport subprotocol
comes from `@protocol.alpn_for(Draft22)`. Pass
`desired_subscriptions=desired` to restore subscriptions after reconnecting,
`config=@session.SessionConfig::default()` (or a modified `SessionConfig`) to
override session buffer limits and retention bounds, and
`driver_config=@driver.SessionDriverConfig::default()` (or a modified
`SessionDriverConfig`) to set the driver's in-flight, pending, and notice
limits. `WebTransportSessionDriver::new(connection, session)` accepts the same
`driver_config` argument.
Call `start()` after connection creation, then use `operations()` for MoQ
operations and `next_notice()` to receive session notices. `operations()`
returns a driver-owned `@driver.SessionOperations` handle: each operation
drains notices from the underlying `Session` into the driver's notice queue,
advances the shared clock, and routes emitted actions through the driver's
bounded pending queue and pump instead of returning actions to the caller.
Operation failures are reported as `@driver.SessionOperationError`, separating
session rejections (`Session`) from terminal driver failures (`Driver`).
`open_object_group` and `begin_object` return driver-owned
`SessionObjectGroupWriter` and `SessionObjectWriter` handles with the same
automatic action routing. Callers using a raw Sans-I/O `Session` without the
driver must call `session.take_notices()` themselves and dispatch returned
actions. The adapter implements
`SessionTransport` from the shared `driver` package; action queueing,
per-stream ordering, and retry live there. By default
`SessionDriverConfig::pending_overflow` is `Backpressure`: output that does not
fit the bounded notice or pending-action queues stays queued in the session or
driver, and `SessionDriver::receive` reports `Backpressure` only when session
notices are waiting to be drained (input backpressure). The adapter pauses its
stream readers, incoming-stream accept loops, and datagram reader only while
`input_backpressured()` is true, and resumes them after the application drains
notices and opened streams; no notice or event is lost across the pause.
Output-side backpressure reported by `backpressured()` (staged actions or
queued notices) does not stop the adapter from reading transport events, so
in-flight send and stream completions can still make progress.
Setting `pending_overflow: FailSession` instead makes that overflow terminal:
the driver enters `PendingOverflow`, closes the connection, and preserves
already-admitted notices. `backpressured()` reports output-side state,
`input_backpressured()` reports the notice-drain gate, and `is_closed()` reports
a closed session or failed driver; all are available on
`WebTransportSessionDriver` and `BrowserClient`.
The transport returns `Retry` before writing when
the local browser send budget is full; stream-local and queue-full write
failures map to stream outcomes (`WriteCanceled` or `WriteReset`) instead of
terminating the session, while connection-level failures remain `WriteFailed`.
The driver starts the session after WebTransport negotiation succeeds.
Pending notice byte limits count variable-length payloads across all session
notices, not just object payloads. I/O promises feed completion or failure
events back into the session; backpressure alone pauses and resumes the
stream and datagram readers.

Stream opens check the adapter's pending-open and active-outgoing limits
synchronously before returning `Accepted`. The browser's
[`createUnidirectionalStream` / `createBidirectionalStream`](https://www.w3.org/TR/webtransport/)
can still reject asynchronously with a local quota or stream-state error (for
example `QuotaExceededError`). Because `SessionTransport::open_stream` has
already returned `Accepted` and its completion callback has no retry outcome,
such an asynchronous failure maps to `OpenFailed` and terminates the session
through `TransportFailed` rather than retrying. Callers should keep
concurrent stream opens within the adapter's limit.

`SendCompleted` represents the backend's completion point and reports `Sent`
or `Reset`. In this adapter it means the browser accepted each write and, for
FIN, completed `writer.close()`. Successful final close emits
`StreamDataCommitted` separately: the [WebTransport close algorithm](https://www.w3.org/TR/webtransport/#webtransport-send-stream)
waits for the QUIC all-data-committed state. Ordinary writes only indicate
local acceptance. This does not acknowledge peer application processing.

A queued FIN can still be aborted before the underlying close begins. Once
close is in flight, the [Streams standard](https://streams.spec.whatwg.org/#writable-stream-finish-in-flight-close)
allows it to finish despite a concurrent abort; the browser API cannot promise
a RESET at that point. Policies requiring abort throughout the period before
QUIC commitment therefore require a backend with that capability.

Object Datagrams are tracked by `@session.DatagramToken`. `send_object_datagram`
returns a token and emits `DatagramQueued(token)` once the session has queued it
for transport. A local write failure produces
`DatagramLocalWriteFailed(token, failure)`, where `failure` is a session
`TransportFailure`; the browser API exposes no network acknowledgement, so a
queued datagram is not proof of peer delivery. The adapter's
`WebTransportConnection` stream APIs keep the browser-facing opaque `Int64`
references; `WebTransportTransport` converts them to and from
`@session.StreamId` only at the `SessionTransport` boundary.

## Browser client facade

`BrowserClient::connect(url, setup)` creates a connection and a Draft 22 session
driver. Call `start()`, use `operations()` to make MoQ requests, and await
`next_notice()` or `next_opened_stream()` for results. Operations drain notices,
advance the shared clock, and route actions through the driver's bounded pending
queue and pump; failures return `@driver.SessionOperationError` (`Session` for
session rejection, `Driver` for terminal driver failure). Object writers use the
same routing, and an action larger than the byte limit is unrecoverable: abort
its Subgroup and use `SessionObjectWriter::write` with smaller chunks on a new
Subgroup. Choose chunk sizes within the driver's byte limit before calling the
writer API.
Call `close(code, reason)` when the application is done; `closed()`
reports whether the local peer, remote peer, or transport failure ended the
connection. To restore subscriptions after reconnecting, pass the previous
session's `desired_subscriptions()` as
`BrowserClient::connect(url, setup, desired_subscriptions=desired)`. The facade
does not access `window` or `document` during import. Certificate hashes,
restored subscriptions, and session configuration can be supplied together as
`BrowserClient::connect(url, setup, certificate_hashes=hashes,
desired_subscriptions=desired, config=config, driver_config=driver_config)`.
`BrowserClient::connect` reports a failed connection as
`BrowserClientError::Connection(WebTransportError)` and a local SETUP error as
`BrowserClientError::InvalidSetup(@session.SessionError)`; call `message()` or
format with `Show` for a complete user-facing description. `backpressured()`, `input_backpressured()`,
and `is_closed()` expose the driver state through the facade, while
`negotiated_version()`, `offered_version()`, `was_closed_locally()`, and
`receiving_paused()` expose the connection state that was previously reached
through the removed `connection` / `driver` fields.

See [`examples/browser`](../examples/browser) for a runnable publish /
subscribe page.
