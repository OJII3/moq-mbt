# WebTransport adapter

`WebTransportConnection::connect` accepts an `https://` URL or a `moqt://` URI. For `moqt:`
it preserves the authority, path, and query while opening the corresponding
`https://` URL. It offers the WebTransport
subprotocol `moqt-22`, as required by MOQT Draft 22. Once `ready` fulfills, the
server-selected `protocol` must equal `moqt-22`; an empty or different selection
returns `Err(WebTransportFailure)`. The relay must advertise and select this protocol through
WebTransport's `WT-Available-Protocols` negotiation.

WebTransport is available only in secure contexts. If the API is missing, the
module still imports; `WebTransportConnection::connect` returns a clear constructor error.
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

## Streams

`open_unidirectional()` and `open_bidirectional()` resolve to opaque `Int64`
references. Peer streams use the same reference space. Consume
`next_stream_event()` for `StreamStarted`, `LocalStreamOpened`, `Data`, `StreamFinished`,
`StreamReset`, `SendStopped`, `StreamOverflow`, and `ConnectionClosed`.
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
`has_stream_send_capacity(bytes_len)` synchronously reports whether a write
fits the local pending-send budget so callers can apply backpressure before
calling `write_stream`.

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
`DatagramReceiveQueueFull` and stops the local datagram reader. Connection close
releases the reader and writer and resolves waiting reads with `DatagramsClosed`.

## Session driver

`WebTransportSessionDriver::from_setup(connection, setup)` creates a Draft 22
`Session` and removes Native-only PATH and AUTHORITY parameters from its
SETUP options; the WebTransport URL supplies those values. Pass
`desired_subscriptions=desired` to restore subscriptions after reconnecting,
and `config=@session.SessionConfig::default()` (or a modified
`SessionConfig`) to override session buffer limits and the closed
request-stream route tombstone bound.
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
per-stream ordering, and retry live there, using
`SessionDriverConfig::default()`: 8 in-flight opens, 128 in-flight sends, 32
in-flight datagrams, 1024 pending actions, 16 MiB pending action bytes, 64 KiB
send chunks, 1024 pending notices (16 MiB payload bytes), and 1024 pending
opened streams. In-flight limits count transport-accepted operations whose
completion callback has not run. Exceeding a pending queue bound enters the
terminal `PendingOverflow` failure, closes the connection, and preserves
already-admitted notices. The transport returns `Retry` before writing when
the local browser send budget is full; stream-local and queue-full write
failures map to stream outcomes (`WriteCanceled` or `WriteReset`) instead of
terminating the session, while connection-level failures remain `WriteFailed`.
The driver starts the session after WebTransport negotiation succeeds. Its
timer follows the earliest `SessionDriver::next_deadline_ms()` deadline using
the shared monotonic clock (clamped to the maximum `Int32` timeout), with a
1000 ms fallback only when no deadline is pending to refresh datagram
capability; capability is also refreshed on start, ready, and transport
events. Pending notice byte limits count variable-length payloads across all
session notices, not just object payloads. Expired control GOAWAY deadlines
are cleared once only pending sends or datagrams remain, so the timer falls
back instead of rescheduling at 0 ms. I/O promises feed completion or failure
events back into the session without pausing the stream and datagram readers.

Stream opens check the adapter's pending-open and active-outgoing limits
synchronously before returning `Accepted`, and `open_stream` increments its
pending count on the same JS turn. The browser's `createUnidirectionalStream`
/ `createBidirectionalStream` can still reject asynchronously with a local
quota or stream-state error (for example `QuotaExceededError`). Because
`SessionTransport::open_stream` has already returned `Accepted` and its
completion callback has no retry outcome, such an asynchronous failure maps
to `OpenFailed` and terminates the session through `TransportFailed` rather
than retrying. Callers should keep concurrent stream opens within the
adapter's limit; avoiding this terminal path for browser-level quota errors
would require extending the transport open contract with a retryable
completion outcome.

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
desired_subscriptions=desired, config=config)`.

See [`examples/browser`](../examples/browser) for a runnable publish /
subscribe page.
