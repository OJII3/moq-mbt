# Changelog

## draft22-v0.16.0

### Breaking changes

- **Synchronous native client errors distinguish connect setup and transport failure**
  - Affected package: `native_transport`, and callers matching `NativeClientError` from `NativeClient::connect` / `NativeClient::from_connection` (including tests, examples, and bridges).
  - Old API: a `connect_with_trust` failure and a transport failure were both reported as `Connection(TransportError(...))`; `NativeClientError::message` rendered them as `QUIC connection failed: ...` with the transport status embedded in the `TransportError` repr.
  - New API: `connect_with_trust` failures are reported as `ConnectSetup(TransportError)` with message `could not initialize the QUIC connection: ...`; transport failures are reported as `TransportClosed(status)` with message `QUIC transport failed (status <status>)`. The async APIs report `ConnectTimeout` / `SetupTimeout` with messages `timed out connecting the QUIC transport` / `timed out waiting for the MoQ SETUP handshake`; the synchronous APIs keep reporting `Timeout`. `Connection(...)` remains for other transport errors.
  - Migration: match `ConnectSetup(error)` and `TransportClosed(status)` instead of `Connection(TransportError(...))` for handshake failures, update code that inspects `NativeClientError::message` text, and use `connect_async` / `from_connection_async` when `ConnectTimeout` / `SetupTimeout` distinction is required. `NativeClientError` remains `#non_exhaustive`.

- **NativeClient timeout parameters standardized across constructors**
  - Affected package: `native_transport`, and callers of `NativeClient::connect`, `NativeClient::from_connection`, `NativeClient::connect_async`, and `NativeClient::from_connection_async`.
  - Old API: synchronous constructors used `handshake_timeout_ms~`; `from_connection` took a non-Option connect timeout and `from_connection_async` took non-Option `UInt64` timeouts, while `connect_async` defaulted `setup_timeout_ms` independently to `transport_config.handshake_timeout_ms`.
  - New API: all four constructors take `connect_timeout_ms~ : UInt64? = None` and `setup_timeout_ms~ : UInt64? = None`. `None` selects the applicable default handshake timeout (`transport_config.handshake_timeout_ms` for `connect` / `connect_async`, `TransportConfig::default().handshake_timeout_ms` for `from_connection` / `from_connection_async`); `connect_async` also uses the resolved connect timeout as the default SETUP timeout. Added `NativeClient::negotiated_version`, `NativeClient::offered_version`, and `NativeClient::negotiated_alpn`; `version()` remains.
  - Migration: rename `handshake_timeout_ms=` to `connect_timeout_ms=` and wrap explicit timeouts passed to `from_connection` / `from_connection_async` as `Some(value)` (or omit them to inherit the default).

- **Removed deprecated APIs announced for 0.16.0**
  - Affected packages: `browser_transport`, `http3`, `native_transport`, `protocol`, `vi64`.
  - Removed APIs: `browser_transport.WebTransportStreamDirection` (use `StreamDirection`); `http3.Client::on_stream_stopped`, `http3.Server::on_stream_stopped` (use `on_send_stopped`), `http3.moq_code_to_webtransport_error_code`, `http3.webtransport_error_code_to_moq_code`, `http3.moq_code_to_application_error_code`, and `http3.moq_code_application_error_code` (use `@native_transport.moq_code_to_webtransport_error_code`, `@native_transport.webtransport_error_code_to_moq_code`, and `@native_transport.moq_code_to_application_error_code`); `native_transport.NativeClient::open` (use `NativeClient::connect`); `protocol.request_error_internal`, `protocol.FetchPoint`, and `protocol.range_filters_invalid_spec` (use `request_error_internal_error`, `FetchLocation`, and `range_filter_spec_invalid`); `vi64.encoded_width_of` and `vi64.decoded_width_of` (use `Vi64Width::from_encoded` / `Vi64Width::from_decoded`).
  - Migration: update references to the replacements listed above.

- **HTTP/3 WebTransport frame encoders return `Result` instead of aborting**
  - Affected packages: `http3`, `native_transport`.
  - Old API: `http3.webtransport_uni_preamble`, `http3.webtransport_bidi_preamble`, and `http3.http_datagram_prefix` returned `Bytes` and aborted on negative IDs or values outside the QUIC varint range.
  - New API: those functions return `Result[Bytes, http3.WebTransportFrameError]` (`NegativeSessionId`, `NegativeStreamId`, `VarintOutOfRange`, with `message()` / `Show`). `TransportError` adds `WebTransportFrame(@http3.WebTransportFrameError)`; the native WebTransport adapter converts encoding failures into that structured error.
  - Migration: call `.unwrap()` where the ID is already known valid, or match `Err(WebTransportFrameError)` and handle it.

- **`HandshakeError::InvalidSetup` now carries `DecodeError`**
  - Affected packages: `session`, `protocol`.
  - Old API: `HandshakeError::InvalidSetup(@protocol.CodecError)` discarded the decode field and byte offset; `HandshakeError` had no `message()` / `Show`.
  - New API: `HandshakeError::InvalidSetup(@protocol.DecodeError)` preserves cause, field, and offset for received SETUP errors; local SETUP encode failures are converted with `SetupField` when no field is present. Added `HandshakeError::message` / `Show`, and `DecodeError::field` / `DecodeError::offset` accessors. `SessionError::message` delegates handshake messages to `HandshakeError::message`.
  - Migration: match `InvalidSetup(error)` and inspect `error.cause()` / `error.field()` / `error.offset()` or use `error.message()`.

- **Relay driver failures carry their reason and the relay driver trait adds `failure_reason`**
  - Affected packages: `relay_core`, `native_relay`, `native_transport`, and custom `RelayConnectionDriver` implementations or callers matching `RelayFailure::DriverFailed`.
  - Old API: `RelayFailure::DriverFailed(Int64)` recorded only the connection ID; `RelayConnectionDriver` had no failure-reason accessor, so native_relay dropped transport errors caught from `next_event`.
  - New API: `RelayFailure::DriverFailed(Int64, @driver.SessionDriverFailureReason?)` carries the driver reason; `RelayConnectionDriver::failure_reason(Self) -> @driver.SessionDriverFailureReason?` and `RelayConnectionPort::failure_reason` expose it. `native_transport.Event` adds `TransportFailed(TransportError)`, and native_relay feeds caught `next_event` / negotiated-ALPN errors to the driver as that event instead of silently closing.
  - Migration: match `DriverFailed(connection_id, reason)` and implement `failure_reason` on custom `RelayConnectionDriver` values (return `None` if unavailable).

- **`StreamDirection` unified as a single `primitives` type**
  - Affected packages: `primitives`, `session`, `http3`, `native_transport`, `browser_transport`.
  - Old API: each package defined its own identical `StreamDirection` enum, so values from different layers were distinct types and adapters carried conversion matches.
  - New API: `primitives.StreamDirection` is the canonical enum; the package names remain as public type aliases (`session.StreamDirection`, `http3.StreamDirection`, `native_transport.StreamDirection`, `browser_transport.StreamDirection`). Qualified constructor paths through the aliases (`@session.StreamDirection::Unidirectional`, etc.) and the promoted `equal` / `not_equal` / `to_repr` methods keep working. The old bare package-qualified constructors (`@session.Unidirectional`, `@http3.Unidirectional`, `@native_transport.Unidirectional`, `@browser_transport.Unidirectional`) are no longer exported. The shared enum is `#non_exhaustive`, so exhaustive matches on the former `http3.StreamDirection` need a wildcard arm.
  - Migration: use `@pkg.StreamDirection::Unidirectional` / `Bidirectional` (or `@primitives.Unidirectional` / `Bidirectional`) instead of bare package-qualified constructors; add `StreamDirection::.. => ...` to exhaustive matches that previously relied on the old `http3` enum being exhaustive.

- **`NativeConnectionOps::close_connection_now` takes a clock**
  - Affected packages: `native_transport`, `native_relay`, and custom `NativeConnectionOps` implementations.
  - Old API: `close_connection_now(Self, Int64) -> Unit` used the platform default clock for the close wait.
  - New API: `close_connection_now(Self, Int64, () -> UInt64) -> Unit`; `NativeClient` passes its stored/injected clock, and `Connection` / WebTransport close paths forward it. Direct `WebTransportConnection::close_connection_now` / adapter calls accept an optional `clock~` defaulting to `monotonic_now_ms`.
  - Migration: add the clock argument to custom trait implementations and callers (for example `fn() { monotonic_now_ms() }` when no clock is available).

- **Removed unused `protocol.range_filters_allow_track`**
  - Affected package: `protocol`.
  - Old API: `range_filters_allow_track(parameters, track_properties)` combined parameter parsing and track filtering, but had no in-repository callers.
  - New API: use `range_filter_sets_allow_track(range_filter_sets_from_parameters(parameters, true), track_properties)` or the corresponding object-filter helpers.
  - Migration: replace calls with the explicit parse-then-check composition.

### Additions

- **Cancellable native client handshake and bounded close**
  - Affected package: `native_transport`.
  - New API: `NativeClient::connect_async(...)`, `NativeClient::from_connection_async(...)`, and `NativeClient::close_async(self, error_code~ : Int64 = 0, timeout_ms~ : UInt64 = 0, clock~ : () -> UInt64)`. The async handshake polls with `connection.next_event(0)` and `@async.sleep`, and closes the connection on cancellation or error.
  - `connect_async` separates `connect_timeout_ms` (QUIC connect) from `setup_timeout_ms` (MoQ SETUP after QUIC connects); `None` defaults to `transport_config.handshake_timeout_ms`. Zero expires immediately. `close_async` uses `timeout_ms` as the graceful-shutdown budget and force-polls with timeout zero at most twice after the deadline.
  - `NativeClientError` adds `ConnectSetup(TransportError)`, `TransportClosed(Int32)`, `ConnectTimeout`, and `SetupTimeout`. The async APIs report `ConnectTimeout` / `SetupTimeout`; the synchronous APIs keep reporting `Timeout`. `connect` / `connect_async` report `ConnectSetup` when `connect_with_trust` fails and `TransportClosed(status)` when the transport reports a failure, replacing `Connection(TransportError(...))` for those cases. Migration: match the new variants (the enum remains `#non_exhaustive`).
  - The synchronous `NativeClient::connect` and `NativeClient::from_connection` accept `setup_timeout_ms~ : UInt64? = None`; `None` keeps the legacy single handshake deadline.
  - New accessors: `NativeClient::session_end() -> @session.SessionEnd?` retains the last `SessionEndedNotice`, and `NativeClient::stream_purpose(StreamId) -> StreamPurpose?` looks up the purpose of the most recent 1024 opened streams.

- **Permanent transport failure classification in `native_transport`**
  - Affected package: `native_transport`.
  - New API: `transport_status_is_permanent(status : Int32) -> Bool`, `transport_failure_is_permanent(failure : @session.TransportFailure) -> Bool`, and `session_end_is_terminal(end : @session.SessionEnd) -> Bool`. Local and peer closes are retryable; `Transport(Backend(code))` is classified by the MsQuic status / Linux and macOS errno rules.

### Improvements

- **User-facing error messages across protocol, session, driver, and transports**
  - Affected packages: `protocol`, `session`, `driver`, `native_transport`, `browser_transport`.
  - New API: `CodecError::message`, `DecodeError::message`, `EncodeError::message`, `TransportFailure::message`, `SessionEnd::message`, `SessionDriverFailureReason::message`, `TransportError::message`, `WebTransportSessionFailure::message`, and `WebTransportDatagramError::message`, with `Show` / `to_string` for those types. `SessionError::message` and `NativeClientError::message` include the underlying cause, field, and offset instead of a generic or debug representation.
  - `protocol.default_version()` exposes the version offered when none is selected, and `browser_transport` derives its offered version and `moqt_protocol` from it so the version table stays the single source.
  - `NativeClient` async handshake cleanup polls close using the injected `clock~`. A failed `PUBLISH_DONE` encode no longer clears the pending failure, so it can be retried.
  - Performance: `http3` prefix reads and `primitives.hex_encode` avoid per-byte copies, relay cache expiry/range/oldest queries avoid unnecessary key sorting, and session object validation computes its track key once. README dependency version and browser client example are updated.

- **Single-pass object property validation and linear fragmented-frame handling**
  - Affected packages: `protocol`, `session`.
  - New API: `protocol.ObjectPropertyInfo` (with `immutable_properties`, `prior_group_id_gap`, and `prior_object_id_gap` accessors) and `protocol.validate_object_property_values(properties, group_id, object_id, limits~)`. It validates structural errors, mandatory properties, prior gaps, and gap bounds in one walk; protocol decode/encode and session malformed-track validation use it instead of repeatedly walking the same property list.
  - Session control, subgroup, and fetch-data receive paths now remember incomplete frame/scan lengths and use bounded prefix views instead of flattening the whole receive buffer on every fragment, avoiding quadratic copying for fragmented frames. `ByteQueue.peek_vi64` and control-frame header reads no longer flatten the queue.

- **HTTP/3 WebTransport buffering and frame encoding**
  - Affected package: `http3`.
  - Buffered WebTransport stream data now uses the chunked `ByteQueue` instead of pushing each received byte into an array, and the WebTransport frame builders in `webtransport_frames.mbt` preallocate their output instead of appending byte by byte. Wire output is unchanged (the encoder signatures changed separately as noted above).

- **Relay forwarding and driver queue hot paths**
  - Affected packages: `relay_core`, `driver`.
  - `LinkScheduler` now maintains its cached best item incrementally on push and removal instead of rescanning after every change. Relay flush/finish paths avoid unnecessary key sorting and early scans when no target needs finishing.
  - `SessionDriver` caches pending/deferred minimum deadlines and deferred staged counts/bytes incrementally instead of scanning both queues on every deadline query and action batch.

- **Native close clock injection and relay error propagation**
  - Affected packages: `native_transport`, `native_relay`, `relay_core`.
  - `Connection::close`, `WebTransportConnection::close`, and the WebTransport adapter close accept an optional `clock~` used for close polling; the default remains `monotonic_now_ms`. `Event::TransportFailed(TransportError)` lets adapters report caught transport errors to the session driver.
  - native_relay now records transport failures from `next_event` and negotiated-ALPN errors instead of treating them as a normal close, so `RelayFailure::DriverFailed` includes the underlying reason. Architecture notes now state that `Trust::System` / `Roots{system: true}` delegate verification to the platform TLS stack.
  - `browser_transport.setup_for_webtransport` is deprecated in favor of `@session.setup_for_webtransport` and will be removed in 0.17.0; the wrapper remains available for 0.16.0.

- **Relay cache and small encoding hot paths**
  - Affected packages: `relay_core`, `http3`, `primitives`.
  - The relay object cache keys objects by a `(group_id, object_id)` struct instead of formatting a `"group:object"` String per lookup/insert, and tracks FIFO order with lazy sequence entries so eviction and replacement no longer shift or search an order array (stale entries are compacted when they outnumber live objects). Cache limits, expiry, byte accounting, and replacement semantics are unchanged.
  - `primitives.track_name_key` writes hex directly into its `StringBuilder` instead of allocating intermediate strings, and HTTP/3 SETTINGS/control-stream frame builders preallocate their output instead of appending byte by byte. Wire output is unchanged.

- **Unified stream direction and clock-aware immediate close**
  - Affected packages: `primitives`, `session`, `http3`, `native_transport`, `browser_transport`, `native_relay`.
  - `StreamDirection` now has one canonical definition in `primitives`; adapters no longer convert between duplicate direction enums. Immediate close via `NativeConnectionOps::close_connection_now` and the native relay close path use the injected relay/client clock instead of a hard-coded platform clock.

- **Unified datagram send capability and single-copy subgroup frame encoding**
  - Affected packages: `primitives`, `native_transport`, `browser_transport`, `relay_core`, `native_relay`, `interop_runner`, `protocol`.
  - `DatagramSendCapability` is now defined once in `primitives`; `native_transport.DatagramSendCapability`, `browser_transport.WebTransportDatagramCapability`, and `relay_core.RelayDatagramCapability` remain as public type aliases, and identity conversion code in native_relay was removed. Field access, literals, and promoted Debug/Eq methods keep working.
  - Subgroup frame encoding computes the exact header/stream size first and allocates an exact-capacity writer, so `ByteWriter::finish` returns its storage without recopying the payload; encoded wire bytes, validation errors, and encoder state transitions are unchanged.

- **Exact-capacity protocol encoders and cached relay link order**
  - Affected packages: `protocol`, `relay_core`.
  - OBJECT_DATAGRAM, FETCH data/header, SETUP, control-message, and Authorization Token encoders now compute their exact encoded size first and allocate an exact-capacity writer, so `ByteWriter::finish` does not recopy payloads, blobs, or option data; parameter encoding uses counting passes (including the FILL_PARAMETERS length prefix) instead of temporary buffers. Wire bytes, validation errors, and `FetchDataEncoder` state transitions are unchanged.
  - `HubTrack` caches sorted link IDs (rebuilt if the link map changes) so per-object/per-datagram forwarding and related relay loops avoid allocating and sorting link keys on every notice while preserving ascending link-id order. Expired-cache sweeps iterate tracks without sorting their keys.

- **Session error propagation and QPACK encoding**
  - Affected packages: `session`, `http3`, `protocol`, `native_transport`, `browser_transport`.
  - Namespace request completion now propagates `broadcast_namespace_done` encoding failures (and object-stream deadline abort failures) through `Result` instead of silently discarding them; intentional best-effort cleanup paths document why errors are ignored. Added a regression test for namespace-done error propagation.
  - HTTP/3 QPACK field-section encoding precomputes the exact output size and writes into a preallocated array instead of pushing bytes one by one; wire output is unchanged. Added concise contract docs for key NativeClient/BrowserClient facade methods and `TrackName` UTF-8 constructors.

- **Protocol and QPACK decode hot paths**
  - Affected packages: `protocol`, `http3`.
  - Property-list walking now reuses the value offset decoded while reading each key-value entry instead of decoding the key vi64 twice; SETUP frame header parsing reuses its already-decoded control frame kind/bounds. Decode errors and wire behavior are unchanged.
  - QPACK Huffman-coded names/values decode directly from input views without intermediate `to_owned()` copies, and Huffman output uses a bounded preallocated buffer. Invalid-input and all-symbol parity are covered by tests.

## draft22-v0.15.0

### Breaking changes

- **`SessionDriver::dispatch` now takes `SessionEffects` and `SessionAction` is exhaustive**
  - Affected packages: `driver`, `session`, and callers of `SessionDriver::dispatch` or matches on `SessionAction` (including tests and `test_support`).
  - Old API: `SessionDriver::dispatch(actions : Array[SessionAction]) -> DriverDispatchResult`; `SessionAction` was `#non_exhaustive` and driver/pending-queue matches used a wildcard fallback.
  - New API: `SessionDriver::dispatch(effects : @session.SessionEffects) -> DriverDispatchResult` routes the notices into the driver's single notice queue before admitting the actions; the action-only form is package-private (`dispatch_actions`). `SessionAction` is exhaustive so every consumer must handle new actions at compile time.
  - Migration: pass a complete `SessionEffects` (for example `session.start_effects().unwrap()` or `{ actions: [...], notices: [] }`) and replace wildcard matches on `SessionAction` with exhaustive arms.

- **`SessionDriverFailureReason::HandshakeTimeout` moved to the browser facade**
  - Affected packages: `driver`, `browser_transport`, and callers matching `SessionDriverFailureReason` or using `WebTransportSessionDriver::start` / `failure` and `BrowserClient::start` / `failure`.
  - Old API: `SessionDriverFailureReason::HandshakeTimeout`; browser facade methods returned `Result[Unit, @driver.SessionDriverFailureReason]` / `@driver.SessionDriverFailureReason?`.
  - New API: `WebTransportSessionFailure::{Driver(@driver.SessionDriverFailureReason), HandshakeTimeout}`; browser facade methods return `WebTransportSessionFailure`. `SessionDriverFailureReason` no longer has `HandshakeTimeout`. Session setup/start errors are recorded as `Driver(SessionError(error))` instead of `Transport(Internal)`.
  - Migration: wrap driver failure values in `WebTransportSessionFailure::Driver(...)` and match `WebTransportSessionFailure::HandshakeTimeout` for the facade timeout.

- **`TransportOpenOutcome::OpenRetry` and `TransportWriteOutcome::WriteReset` semantics**
  - Affected packages: `driver`, `browser_transport`, and custom `SessionTransport` implementations.
  - Old API: a local stream-open limit had to be reported as `OpenFailed(Unavailable)` (ending the session), and `WriteReset` was mapped to a peer `StreamReset`.
  - New API: `TransportOpenOutcome::OpenRetry` reports a retryable local limit; the driver re-queues the open without ending the session. `WriteReset(code)` on a stream maps to `SendStopped(stream, code)` and on a datagram to `DatagramSendFailed(token, Backend(code))`.
  - Migration: return `OpenRetry` for local limits (quota, active-stream limit, pending-open limit) and keep `OpenFailed` for connection-wide failures. The browser adapter already classifies `QuotaExceededError` as `OpenRetry`.

- **Removed `WebTransportConfig::liveness_clock_poll_interval_ms`**
  - Affected package: `browser_transport`, and callers constructing or reading `WebTransportConfig`.
  - Old API: `liveness_clock_poll_interval_ms` scheduled a 1 s fallback timer even when no session deadline was pending; the timer also sampled `performance.now()` directly.
  - New API: the browser timer is scheduled only from `SessionDriver::next_deadline_ms()` using the driver's effective time (`SessionDriver::effective_now_ms`), with no polling when there is no deadline. Negative `WebTransportConfig` limits are normalized to `0` by `WebTransportConnection::connect`; `0` means no capacity for queues/active streams as documented in `docs/architecture.md`.
  - Migration: remove `liveness_clock_poll_interval_ms` from `WebTransportConfig` literals (use `{ ..WebTransportConfig::default(), ... }`).

- **`SessionConfig::request_stream_buffer_limit` default derived from `protocol`**
  - Affected packages: `session`, and tests or callers asserting the default value.
  - Old API: default `65546` hard-coded.
  - New API: default `@protocol.max_control_message_bytes()` (`65,545` = widest vi64 message type + 16-bit Length + 65,535-byte payload). `protocol` now exposes `max_control_message_bytes(limits?)`.
  - Migration: compare against `@protocol.max_control_message_bytes()` or the documented `65,545` value.

- **New `SessionError` exhaustion variants**
  - Affected package: `session`.
  - Old API: Request ID and Object stream count exhaustion were not representable.
  - New API: `SessionError::RequestIdExhausted` and `SessionError::ObjectStreamCountExhausted` (both `LocalMisuse`, category `Limit`). Request IDs are allocated through `@lifecycle.RequestIdAllocator`, and `ObjectDrain` holds `@lifecycle.ObjectDrainState` directly.
  - Migration: add arms when exhaustively matching `SessionError` (the enum remains `#non_exhaustive`).

- **Added `http3` WebTransport close-limit constants**
  - Affected packages: `http3`, `browser_transport`.
  - Old API: `max_close_reason_bytes` was package-private and the 32-bit close-code limit was duplicated in `browser_transport`.
  - New API: `@http3.max_close_reason_bytes` and `@http3.max_close_code` are public and are the single source for browser close validation.
  - Migration: reference the `@http3` constants instead of local literals.

- **Changed `vi64` and `http3` QUIC varint encoding to return `Result`**
  - Affected packages: `vi64`, `http3`, and callers of `encode_quic_varint` (including tests).
  - Old API: `vi64.encode_quic_varint(value : UInt64) -> Bytes` and `http3.encode_quic_varint(value : UInt64) -> Bytes`; values above `2^62 - 1` aborted.
  - New API: `encode_quic_varint(value : UInt64) -> Result[Bytes, QuicVarintError]` in `vi64` and `Result[Bytes, @vi64.QuicVarintError]` in `http3`; `QuicVarintError::ValueOutOfRange` is returned instead of aborting. In-range values encode identically. `http3` frame builders keep their `Bytes`-returning signatures and abort only when an internal value is outside the range.
  - Migration: match on the result, or call `.unwrap()` at call sites that already guarantee the value fits.

- **Renamed packages and command directory**
  - Affected packages: `primitives` (was `moq_primitives`), `lifecycle` (was `moq_lifecycle`), `vi64` (was `moq_vi64`), `browser_transport` (was `webtransport_adapter`), and `cmd/browser_probe` (was `cmd/web_interop_probe`).
  - Old API: module imports `OJII3/moq-mbt/{moq_primitives,moq_lifecycle,moq_vi64,webtransport_adapter}` and aliases `@moq_primitives`, `@moq_lifecycle`, `@moq_vi64`, `@webtransport_adapter`; command package path `src/cmd/web_interop_probe` with import `mbt:OJII3/moq-mbt/cmd/web_interop_probe` and build path `_build/js/release/build/cmd/web_interop_probe/web_interop_probe.js`.
  - New API: module imports `OJII3/moq-mbt/{primitives,lifecycle,vi64,browser_transport}` and aliases `@primitives`, `@lifecycle`, `@vi64`, `@browser_transport`; command package path `src/cmd/browser_probe` with import `mbt:OJII3/moq-mbt/cmd/browser_probe` and build path `_build/js/release/build/cmd/browser_probe/browser_probe.js`. `protocol`, `session`, `driver`, `http3`, `relay_core`, `subscription_queue`, `replay`, `native_transport`, `native_relay`, `test_support`, `interop_fixture`, `interop_runner`, `cmd/relay_server`, `cmd/setup_probe`, `cmd/track_probe`, and `examples/native` keep their names.
  - Migration: update `moon.pkg` import paths and source aliases; replace `@moq_primitives.X` with `@primitives.X`, `@moq_lifecycle.X` with `@lifecycle.X`, `@moq_vi64.X` with `@vi64.X`, and `@webtransport_adapter.X` with `@browser_transport.X`; update scripts, CI, docs, and the browser sample import/build paths to `cmd/browser_probe`.
- **Renamed `native_transport` event and error variants**
  - Affected packages: `native_transport`, and callers matching the enums (`native_relay`, `interop_runner`, `cmd/setup_probe`, `cmd/track_probe`).
  - Old API: `Event::Data`, `Event::DatagramStateChanged`, `Event::Closed`, `Event::SendComplete`, and `NativeClientError::Closed`.
  - New API: `Event::StreamData`, `Event::DatagramSendCapabilityChanged`, `Event::PeerClosed`, `Event::SendCompleted`, and `NativeClientError::PeerClosed`.
  - Migration: update pattern matches and constructors to the new variant names. Enum variants cannot be aliased; the old names are removed.
- **Renamed `NativeClient::open` to `NativeClient::connect`**
  - Affected package: `native_transport`.
  - Old API: `NativeClient::open(host, port, setup, trust~, transport_config~, session_config~, driver_config~, handshake_timeout_ms~, clock~)`.
  - New API: `NativeClient::connect` with the same parameters and return type. A deprecated `NativeClient::open` wrapper is kept in `src/native_transport/deprecated.mbt`.
  - Migration: rename calls to `NativeClient::connect`; `NativeClient::open` remains as a deprecated alias until 0.16.0.
- **Renamed `http3` stream-stop API**
  - Affected packages: `http3`, and callers in `native_transport` and `native_relay`.
  - Old API: `Event::StreamStopped(stream_id~, code~)`, `Client::on_stream_stopped(stream_id, code)`, and `Server::on_stream_stopped(stream_id, code)`.
  - New API: `Event::SendStopped(stream_id~, code~)`, `Client::on_send_stopped(stream_id, code)`, and `Server::on_send_stopped(stream_id, code)`. Deprecated `on_stream_stopped` wrappers are kept in `src/http3/deprecated.mbt`.
  - Migration: update matches on `Event::StreamStopped` to `Event::SendStopped` and calls to `on_send_stopped`; the old methods remain as deprecated aliases until 0.16.0.
- **Renamed `http3` WebTransport error-code helper**
  - Affected packages: `http3`, and callers in `native_transport` and `native_relay`.
  - Old API: `moq_code_application_error_code(code : Int64) -> UInt32`.
  - New API: `moq_code_to_application_error_code(code : Int64) -> UInt32`. A deprecated `moq_code_application_error_code` wrapper is kept in `src/http3/deprecated.mbt`.
  - Migration: rename calls to `moq_code_to_application_error_code`.
- **Renamed `browser_transport` stream event and direction type**
  - Affected package: `browser_transport`.
  - Old API: `WebTransportStreamEvent::Data` and `WebTransportStreamDirection`.
  - New API: `WebTransportStreamEvent::StreamData` and `StreamDirection`. A deprecated type alias `WebTransportStreamDirection` is kept in `src/browser_transport/deprecated.mbt`.
  - Migration: update matches on `WebTransportStreamEvent::Data` to `WebTransportStreamEvent::StreamData` and uses of `WebTransportStreamDirection` to `StreamDirection`; the type alias remains deprecated until 0.16.0.
- **Renamed `protocol` request error code constant**
  - Affected packages: `protocol`, and callers in `relay_core` and `replay`.
  - Old API: `request_error_internal`.
  - New API: `request_error_internal_error`. A deprecated `request_error_internal` constant alias is kept in `src/protocol/deprecated.mbt`.
  - Migration: rename uses to `request_error_internal_error`.
- **Moved Draft 22 range, filter, and parameter-kind semantics from `primitives` to `protocol`**
  - Affected packages: `primitives`, `protocol`, `session`, `relay_core`, `replay`, `driver` (generated wrappers), and their tests.
  - Old API: `primitives.{FetchPoint, FetchLocation, NextObjectStart, FetchRangeWindow, FilterSpan, FilterClauseSpec, next_object_start, exclusive_end_point, previous_object, fetch_range_invalid, fetch_location_in_range, fetch_location_not_after, absolute_group_range_invalid, absolute_range_invalid, subscription_window_allows, fill_range_from_inclusive_bounds, relative_start_group, range_filter_kind_valid, range_filter_spec_invalid, range_filters_invalid_spec, value_in_filter_spans, optional_value_in_filter_spans, selected_publisher_priority}`; `protocol.FetchLocation` was an alias of `primitives.FetchLocation`.
  - New API: the same range/filter APIs live in `protocol`, with `protocol.FetchLocation` and `protocol.FilterSpan` defined by `protocol`. Range Filter kinds and their per-kind rules are derived from `protocol`'s `parameter_metas` table. Deprecated `FetchPoint` and `range_filters_invalid_spec` aliases moved to `src/protocol/deprecated.mbt`; `protocol` no longer depends on `primitives`, and `primitives` keeps only generic pure primitives (deadlines, delivery time, pending budgets/limits, hex, sorting).
  - Migration: replace `@primitives.X` with `@protocol.X` for the moved range/filter types and functions; use `@protocol.FetchLocation` / `@protocol.FilterSpan` in public signatures.
- **Added `protocol` parameter ordering, scope, and merge APIs**
  - Affected packages: `protocol`, `session`, `relay_core`, and callers matching `CodecError`.
  - Old API: callers passed pre-sorted `Array[MessageParameter]` and maintained duplicated sorted-merge and scope-match implementations; out-of-order Message Parameters were reported as `CodecError::OptionsOutOfOrder`.
  - New API: `protocol.sort_parameters`, `protocol.merge_parameters`, public `protocol.ParameterScope` (`ScopeSubscribe`, `ScopePublish`, ...), `parameter_allowed_in_scope`, `parameters_in_scope`, and `range_filter_kind_valid`. Out-of-order Message Parameters now report `CodecError::ParametersOutOfOrder`; `OptionsOutOfOrder` is reserved for SETUP options. `session` and `relay_core` use the protocol APIs.
  - Migration: replace local parameter merge/scope logic with the protocol calls; match `ParametersOutOfOrder` instead of `OptionsOutOfOrder` for message parameters.
- **Made `protocol.CodecError` and `CodecErrorClass` exhaustive classification enums**
  - Affected packages: `protocol`, `session`, and callers matching these enums.
  - Old API: both enums were `#non_exhaustive`; downstream matches needed a wildcard (and `session/error.mbt` used wildcard classification). `EncodeError` had only `cause`.
  - New API: both enums are exhaustive; `EncodeError` now carries `field : DecodeField?` and `offset : Int32` with `EncodeError::at`, `EncodeError::from_decode`, `field()`, and `offset()`. Encode-side property validation preserves the underlying cause, field, and offset instead of collapsing to `InvalidTrackProperties` / `InvalidDatagram` / `InvalidFetchObject`. Wire close-code selection is unchanged.
  - Migration: replace wildcard matches on `CodecError` / `CodecErrorClass` with exhaustive arms; use `EncodeError::cause()` or the new accessors when consuming encode errors.
- **Changed `vi64` width constructors to methods**
  - Affected packages: `vi64`, and callers in `protocol`.
  - Old API: `encoded_width_of(value : UInt64) -> Vi64Width` and `decoded_width_of(first : Int32) -> Vi64Width`.
  - New API: `Vi64Width::from_encoded(value : UInt64) -> Vi64Width` and `Vi64Width::from_decoded(first : Int32) -> Vi64Width`. Deprecated free-function wrappers are kept in `src/vi64/deprecated.mbt`.
  - Migration: replace `encoded_width_of(x)` with `Vi64Width::from_encoded(x)` and `decoded_width_of(x)` with `Vi64Width::from_decoded(x)`.
- **Moved scripts, docs, and source files**
  - Affected paths: `docs/relay.md` -> `docs/native-relay.md`, `scripts/check-browser-leaks.cjs` -> `scripts/lib/check-browser-leaks.cjs`, `src/native_relay/native_connection.mbt` -> `src/native_relay/connection.mbt`, `src/native_relay/native_connection_wbtest.mbt` -> `src/native_relay/connection_wbtest.mbt`, `src/protocol/measure.mbt` -> `src/protocol/encoded_size.mbt`, `src/protocol/measure_test.mbt` -> `src/protocol/encoded_size_test.mbt`, and `src/cmd/relay_server/flush.c` -> `src/cmd/relay_server/stdout_flush.c`.
  - Migration: update links, script invocations, source paths, and the `moon.pkg` `native-stub` entry to the new paths.
- **Added `SessionConfig::max_track_validation_entries`**
  - Affected packages: `session`, and callers with exhaustive `SessionConfig` struct literals in `relay_core`, `native_transport`, `browser_transport`, and `test_support`.
  - Old API: `SessionConfig` had no `max_track_validation_entries` field, so exhaustive struct literals did not include it.
  - New API: `SessionConfig::max_track_validation_entries : UInt64` (default `4096`) bounds the entries retained across all tracks for malformed-track validation (received Object fingerprints, Subgroup priorities/finals, Group finals, Track final, and Prior Gap ranges). Each entry costs 64 bytes against `max_session_buffered_bytes`; past the bound the oldest entries are evicted FIFO, narrowing the duplicate, delivery-mode, priority, and Prior Gap detection window. `0` disables eviction and retains every entry for the session lifetime. See `docs/architecture.md`.
  - Migration: add `max_track_validation_entries: 4096UL` to explicit `SessionConfig` literals, or construct with `{ ..SessionConfig::default(), ... }`.

- **Added `native_transport.Event::LocalClosed` and limited `PeerClosed` to peer-initiated closes**
  - Affected packages: `native_transport`, `native_relay`, `interop_runner`, `cmd/setup_probe`, `cmd/track_probe`, and callers matching `Event`.
  - Old API: local closes and local action failures were reported as `Event::PeerClosed(code)`.
  - New API: local closes and local failures are reported as `Event::LocalClosed(code)`; `Event::PeerClosed(code)` is only emitted for peer-initiated shutdown. `QuicSessionPump` treats `LocalClosed` as terminal (abandons pending waiters without injecting a peer close into the session), and `NativeClient` records its code like `PeerClosed`.
  - Migration: add a `LocalClosed(code)` arm where exhaustive matches previously handled `PeerClosed`; do not interpret `PeerClosed` as a local failure.
- **Added `TransportConfig::max_pending_actions`**
  - Affected packages: `native_transport`, `native_relay`, and callers with exhaustive `TransportConfig` struct literals.
  - Old API: `TransportConfig` had no `max_pending_actions` field; the WebTransport adapter retried HTTP/3 actions from an unbounded queue.
  - New API: `TransportConfig::max_pending_actions : Int32` (default `256`, must be positive) bounds the HTTP/3 action retry queue; exceeding it fails the WebTransport connection closed with `LocalClosed`. The adapter retries directly from the HTTP/3 action queue (`http3.Client`/`Server::peek_action`, `pop_action`, `action_count`) instead of keeping a second queue.
  - Migration: add `max_pending_actions: 256` to explicit literals or construct with `{ ..TransportConfig::default(), ... }`.
- **Configured `http3.Server` WebTransport subprotocols explicitly**
  - Affected packages: `http3`, `native_transport`, and `http3` callers/tests.
  - Old API: `http3.Server::new(control_stream_id)` always accepted the hard-coded `moqt-22` subprotocol and `http3` depended on `protocol`.
  - New API: `http3.Server::new(control_stream_id, protocols~ : Array[String] = [])`; an empty list rejects every extended CONNECT with 400. `native_transport.WebTransportAdapter` passes the offered protocol. `http3` no longer depends on `protocol`. The HTTP/3 server still supports one WebTransport session per connection (documented in `docs/architecture.md`).
  - Migration: pass `protocols=[@protocol.alpn_for(version)]` (or the accepted subprotocol list) when constructing `http3.Server`.
- **`http3` `Event::SessionClosed` reports whether the close was local**
  - Affected packages: `http3`, `native_transport`, and callers matching `Event::SessionClosed`.
  - Old API: `Event::SessionClosed(error_code~, reason~)` carried no origin, so an adapter could not distinguish a locally generated protocol-error close from a peer-initiated close.
  - New API: `Event::SessionClosed(error_code~, reason~, local_close~ : Bool)`. `local_close` is true for `close_webtransport_session`, `fail_session`, and local protocol errors such as an invalid `CLOSE_WEBTRANSPORT_SESSION` capsule; peer capsules, resets, stops, and FIN leave it false. `WebTransportAdapter` reports local closes as `LocalClosed` and closes the raw QUIC connection, while peer closes remain `PeerClosed`.
  - Migration: add `local_close~` (or `..`) to `SessionClosed` patterns and constructors; handle `local_close=true` as a local close, not a peer close.
- **Moved MoQ WebTransport error-code translation from `http3` to `native_transport`**
  - Affected packages: `http3`, `native_transport`, `native_relay`.
  - Old API: `@http3.moq_code_to_webtransport_error_code`, `@http3.webtransport_error_code_to_moq_code`, and `@http3.moq_code_to_application_error_code`.
  - New API: `@native_transport.moq_code_to_webtransport_error_code`, `@native_transport.webtransport_error_code_to_moq_code`, and `@native_transport.moq_code_to_application_error_code`. Deprecated wrappers remain in `src/http3/deprecated.mbt` until 0.16.0.
  - Migration: call the `native_transport` functions; `http3` keeps only the generic HTTP/3 WebTransport error-range mapping.
- **Moved self-signed certificate generation to the new `tls_generate` package**
  - Affected packages: `native_transport`, new `tls_generate`.
  - Old API: `src/native_transport/tls_generate.mbt` with private `GeneratedCertificate` and `generate_self_signed_certificate(hosts, now_seconds)` using the native random FFI, raising `TransportError`.
  - New API: package `OJII3/moq-mbt/tls_generate` with public `GeneratedCertificate`, `validate_generated_hosts`, and `generate_self_signed_certificate(hosts, now_seconds, random~ : (Int32) -> Bytes?)`, raising `TlsGenerateError`. `native_transport.Server::listen_tls` injects the native random source and maps errors to `TransportError`.
  - Migration: import `OJII3/moq-mbt/tls_generate` for certificate generation and pass a random source.
- **`NativeClient::connect` accepts `version~` and shares the handshake timeout with `TransportConfig`**
  - Affected package: `native_transport`.
  - Old API: `NativeClient::connect(host, port, setup, trust~, transport_config~, session_config~, driver_config~, handshake_timeout_ms~ : UInt64 = 10000UL, clock~)` with no `version~`.
  - New API: `version~ : @protocol.Version = Draft22` is forwarded to `Connection::connect_with_trust`; `handshake_timeout_ms~ : UInt64? = None` defaults to `transport_config.handshake_timeout_ms`. `NativeClient::from_connection` defaults to `TransportConfig::default().handshake_timeout_ms`.
  - Migration: pass `version~` when offering a non-default version and wrap explicit timeouts as `Some(ms)` (or omit to use the transport config).
- **`native_relay.NativeConnection::new` takes the transport configuration**
  - Affected package: `native_relay`.
  - Old API: `NativeConnection::new(raw)`.
  - New API: `NativeConnection::new(raw, transport_config)`, used to configure the shared `WebTransportAdapter` bound.
  - Migration: pass the listener's `TransportConfig`.
- **Changed `replay` limit configuration types to `UInt64` with zero-capacity semantics**
  - Affected packages: `replay`, and callers constructing `TrackHistoryConfig` or `ReplayResponderConfig` with integer literals.
  - Old API: `TrackHistoryConfig::{ max_objects_per_track : Int32, max_bytes_per_track : Int64, max_tracks : Int32, max_bytes_total : Int64 }` and `ReplayResponderConfig::{ max_pending_fetches : Int32, max_pending_objects : Int32, max_pending_bytes : Int64 }`, where zero count limits meant unlimited, zero byte limits meant no capacity, and negative values were treated as zero. `TrackHistory::total_bytes()` returned `Int64`.
  - New API: all limit fields are `UInt64` and follow the `RelayConfig` convention: zero is a capacity of zero (a zero count limit stores no objects, tracks, or responses; a zero byte limit accepts no bytes; an empty response still fits `max_pending_bytes`). `TrackHistory::total_bytes()` returns `UInt64`. `TrackHistory` and `ReplayResponder` keep the same public methods.
  - Migration: use `UL` literals and replace any unlimited-intent `0` count limit with a large explicit value (for example `1024UL` or `UInt64::max`), and update `total_bytes()` comparisons to `UInt64`. See `docs/architecture.md` and `src/replay/README.md`.

- **Added `SubscriptionQueueConfig::max_entries` and notice-driven readiness**
  - Affected packages: `subscription_queue`, and callers with exhaustive `SubscriptionQueueConfig` literals.
  - Old API: `SubscriptionQueueConfig` had only `retry_interval_ms`, the queue had no entry limit, and `poll` consulted the session's `track_alias_for_request` / `track_request_pending` getters in addition to notices to defer updates.
  - New API: `SubscriptionQueueConfig::max_entries : UInt64` (default `1024UL`; zero accepts no new entries; updating an existing entry is always allowed). Readiness is driven only by `LocalSubscribeEstablishedNotice` / update / ended / rejected notices: a queue-issued `SUBSCRIBE` starts as awaiting until its established notice arrives, and unknown request IDs are issued immediately so the session reports the terminal error. `clear` also clears readiness state.
  - Migration: add `max_entries` to exhaustive `SubscriptionQueueConfig` literals or use `{ ..SubscriptionQueueConfig::default(), ... }`; forward driver notices to `on_notice` before polling when updates may be queued before acceptance.

- **Added `protocol` range, filter, and group-order helpers and `primitives` key helpers**
  - Affected packages: `protocol`, `primitives`, `relay_core`, `replay`, and tests.
  - Old API: `relay_core` and `replay` duplicated location-in-range, inclusive/exclusive end clamping, peer FETCH bounds resolution, fill group order, and track-name key encoding.
  - New API: `protocol.{inclusive_end_point, fetch_clamped_end_location, resolve_peer_fetch_window, location_filter, fill_parameters, without_fill_parameters, fill_group_order, fetch_group_order, range_filters_allow_object}` and `primitives.{track_name_key, object_location_key}`. `relay_core` and `replay` use these APIs so the same request produces the same response.
  - Migration: replace local range/filter/group-order/key implementations with the shared helpers; callers matching `TrackHistoryConfig` / `ReplayResponderConfig` also need the `UInt64` migration above.

### Behavior changes

- `session`: outgoing Object streams with zero Subgroup Delivery Timeout no longer require the transport's committed-delivery / abort-after-FIN capability. `open_object_group`, `open_next_object_group`, `open_object_stream`, `send_object`, and `finish_object_stream` accept zero-timeout streams even when `Session::set_stream_delivery_capability(committed=false, abort_after_fin=false)` (the default); a non-zero timeout still returns `DeliveryTimeoutUnsupported` unless both capabilities are set. Affected package: `session` (and callers relying on the old unconditional rejection). Migration: enable the capabilities when configuring a non-zero delivery timeout; zero-timeout callers no longer need to set them.
- `session`: a received request-stream GOAWAY deadline is armed only on the first `Clock` transition and is not re-armed after it expires or after the request stream ends; `Session::next_deadline_ms()` becomes `None` and later `Clock` events produce no actions.
- `session`: `ObjectGroupWriter::rotate` moves the group state to the new token and leaves the old token's state untouched (no in-place reset of `group_id`, `finished`, or `aborted`); `abort` and stream close remove the token's `ObjectGroupState`.
- `session`: `ObjectGroupWriter::rotate` checks the current group's finish preconditions before allocating the next Group ID, and a failure after opening the next group rolls back the opened pending Object stream and its links, the Group ID cursor advance, and notices. A failed `rotate` no longer consumes a Group ID or leaves pending Object stream state behind.
- `session`: pending inbound `SUBSCRIBE` requests link to a publishing track request only while that request is accepted and non-terminal, and newly inserted publishing requests link pending inbound subscriptions only when the new request is accepted and non-terminal. Pending or terminal publishing requests no longer retain subscription stream links, so they do not stay un-evictable until `max_completed_requests` pressure.
- `session`: `begin_inbound_request` updates the peer request map only after all admission checks and REQUEST_ERROR encoding succeed, so an `Err` (including inbound PUBLISH `AliasInUse`) leaves no peer request mapping behind.
- `native_transport`: `TrustRoots::system = false` no longer changes the process-wide `SSL_CERT_FILE` / `SSL_CERT_DIR` environment variables and no longer serializes credential loads. The presented server chain is verified in MoonBit against a private store built from the configured PEM roots (hostname included), and the result is reported through `QUIC_PARAM_CONN_PEER_CERTIFICATE_VALID`. `system = true` loads the configured roots into the MsQuic credential and also trusts OpenSSL default verify paths (reading `SSL_CERT_FILE` / `SSL_CERT_DIR` only, never modifying them).
- `native_relay`: the relay engine no longer holds a driver handle next to `RelayConnectionPort`; all driver operations (time, transport event pump, close) go through the port (`RelayConnectionPort::poll_transport`, `set_time`, `close`). `RelayServer::listen_tls` clock~ now also reaches each connection's `QuicSessionPump`; the plain HTTP listener is created separately by `src/cmd/relay_server`, which passes the same clock to `CertificateHttpServer::listen(..., clock~)`.
- `native_transport`: C<->MoonBit numeric contracts (event kinds, server listen status, file/TCP status, credential modes, send sentinel, TCP I/O results, datagram send states) are generated from `scripts/generate-native-contracts.py` into `native_contracts_generated.{h,mbt}`; stream-close event purging takes an explicit event-code list instead of a 32-bit mask.
- `http3`: `Client` and `Server` now share one role-parameterized WebTransport connection core (`src/http3/core.mbt`) covering the stream role table, control/request frame loops, capsules, buffered streams, and session close. Apart from `Server::new(..., protocols~)` and the new `action_count` / `peek_action` / `pop_action` action-queue accessors on both types (used by the adapter to retry HTTP/3 actions without a second queue), the public `Client`/`Server` APIs are unchanged; only their role policy (server extended CONNECT acceptance, client response validation and CONNECT issuance) stays in the wrappers.
- `native_transport`: the receive-queue pause/resume hysteresis decision now lives in MoonBit. `msquic.c` forwards raw events and the raw queue occupancy and exposes `StreamReceiveSetEnabled` as a primitive; MoonBit applies the `max_queued_*` / `resume_queued_*` thresholds on each popped event. The drained occupancy decides first, so a queue at or below the resume thresholds resumes paused streams and never pauses a new stream; a single event that alone reaches the limit no longer pauses an empty queue (which previously could stall the next blocking `next_event(-1)` until the idle timeout). The pause is applied when MoonBit observes the queue limit, so callbacks delivered before the pause takes effect can exceed the limit. Closing or dropping a stream also releases its pending send budget and pending-send count when queued send-completion events are purged.
- `native_transport`: custom-root verification (`TrustRoots::system = false`) now passes the host-match mode, hostname matching flags, and verification time from MoonBit to the OpenSSL primitive, checks the OpenSSL parameter setup return values (fail closed), and reports the generated `MOQ_TLS_VERIFY_STATUS_*` status instead of an internal C code. TLS verify status and host flag constants are generated into `native_contracts_generated.{h,mbt}`.
- `driver` / `browser_transport`: local browser stream-open limits (`QuotaExceededError`, active-stream limit, pending-open limit) no longer terminate the session; they surface as `TransportOpenOutcome::OpenRetry` and are retried. Oversized or per-datagram browser datagram failures are reported as `DatagramSendFailed` instead of `Fatal`.
- `session`: peer input no longer returns `ClockNotInitialized`. A timed request-stream GOAWAY received before the clock is accepted immediately and its deadline is armed on the first `Clock` event (same pattern as the `PUBLISH_DONE` drain timer); the clock-blocked stream map and frame rescan were removed.
- `session`: `accept_publication` and the subscription acceptance path no longer return `Err` after mutating state when draining early Object streams fails; a peer-caused failure is resolved into session-closing actions. On `Err`, operations leave protocol state and queued notices unchanged.
- `session`: `ObjectGroupWriter` / `ObjectWriter` are thin `{ session, token }` handles; group and partial-Object state lives in the session (`ObjectGroupState` / `OutgoingObjectStream`), and `rotate` validates finish preconditions before mutating.
- `session`: per-record `pending_send_count` counters were removed; unsent stream sends are owned only by `Session::pending_sends` and updated only by `finish_actions` / `SendCompleted` / `SendStopped`.
- `session`: Track validation entries are owned per track as a bounded FIFO with sequence numbers; the session total is derived from those FIFOs, and eviction releases the buffer budget even when the map entry is already gone.
- `session`: peer-initiated requests in all five families go through `begin_inbound_request`, fixing the order token resolution -> family early validation -> GOAWAY rejection and encoding `REQUEST_ERROR` before emitting notices.
- `driver`: pending queue deadline/abort indexes are derived from the pending deque instead of a mirrored map/counter; zero pending limits consistently mean "no capacity" and negative limits are normalized to zero in `SessionDriver::new`.
- `browser_transport`: `SendQueueBudget` is backed directly by `@primitives.PendingBudget`; `setup_for_webtransport` is implemented once in `session` and reused by `browser_transport` and `interop_runner`.

- `session`: malformed Tracks follow Draft 22 §12.1 per-track handling instead of closing the session with `PROTOCOL_VIOLATION` (0x3). Conditions 1-7 (Subgroup priority mismatch, Object ID past the Subgroup/Group/Track final, Subgroup final mismatch, differing duplicate Object, and delivery-mode change) plus malformed Object/Track Properties, nested/duplicate Immutable Properties, and invalid Prior Group/Object ID Gaps mark the Track malformed, emit one `SessionNotice::Track` (`TrackNotice::MalformedSubscriptionTrackNotice` / `MalformedFetchTrackNotice`) for the triggering request/fetch, suppress the triggering Object, and cancel that peer's subscriptions, publications, and locally initiated FETCHes for the Track with `MALFORMED_TRACK` (0x12). Other Tracks, local Publishing requests, and the session stay active; later Objects for a malformed Track are cancelled without another notice. Non-property decode errors and invalid `DEFAULT_PUBLISHER_PRIORITY` / `DEFAULT_PUBLISHER_GROUP_ORDER` values still close the session with `PROTOCOL_VIOLATION`.
- `session`: `SessionError::AliasInUse` now has `ConnectionClose` disposition at `DUPLICATE_TRACK_ALIAS` (0x5) instead of `PROTOCOL_VIOLATION` (0x3). Inbound `PUBLISH` and `SUBSCRIBE_OK` with an already-used Track Alias close the session with `DUPLICATE_TRACK_ALIAS`; local publish APIs still return `AliasInUse` without closing the session.
- `protocol`, `session`: property lookups walk mutable properties and Immutable Properties (0x0B) in serialization order, so values inside Immutable Properties are matched by `DEFAULT_PUBLISHER_PRIORITY`, `DEFAULT_PUBLISHER_GROUP_ORDER`, `MAX_CACHE_DURATION`, and filter helpers. Nested Immutable Properties, duplicate Immutable Properties in one list, and non-blob Immutable Properties are rejected; Prior Group ID Gap (0x3C) and Prior Object ID Gap (0x3E) are extracted from mutable or Immutable Properties and validated against the Group/Object ID on encode and decode, and are rejected in Track Properties. Invalid `DEFAULT_PUBLISHER_GROUP_ORDER` / `DEFAULT_PUBLISHER_PRIORITY` values now report `CodecError::InvalidTrackPropertyValue` instead of `InvalidTrackProperties`; malformed Track Property lists still report `InvalidTrackProperties` but are handled as per-track malformed Tracks in `session`.
- `relay_core`: malformed Tracks terminate downstream subscription links with `PUBLISH_DONE` `MALFORMED_TRACK` (0x12), reset open Object streams and fill fetch / FETCH data streams with stream reset `MALFORMED_TRACK`, reject unaccepted FETCH and pending SUBSCRIBE with `REQUEST_ERROR` `MALFORMED_TRACK`, and cancel the Track's upstream SUBSCRIBE, upstream FETCH, and outgoing PUBLISH while leaving other Tracks and publishers active. A cached Object with the same `(Group ID, Object ID)` but different immutable content is also treated as malformed; identical duplicates are accepted without adding another entry.
- `relay_core`: downstream `SUBSCRIBE` for a Track covered by a client `PUBLISH_NAMESPACE` sends an upstream `SUBSCRIBE` on that connection (forwarding only `NEW_GROUP_REQUEST` and normalized Authorization Token) and holds the downstream subscription pending until `SUBSCRIBE_OK`, rejection, or timeout; the relay sends upstream `REQUEST_UPDATE` for pause/resume and `NEW_GROUP_REQUEST` on sources with `DYNAMIC_GROUPS=1`, reflects received `PUBLISH_STATE_NOTIFY` `FORWARD` / `LARGEST_OBJECT` in its state, and reverts optimistic pause state when an update is rejected. `MAX_CACHE_DURATION` (0x04) expires cached and queued Objects per source, `FILL_TIMEOUT` (0x0A) bounds relayed upstream FETCHes and produces Timed-Out range markers (explicit `FILL_TIMEOUT` on peer-origin fill fetches also produces Timed-Out gaps), empty FETCH ranges emit a range-end marker, namespace withdrawal ends links with `PUBLISH_DONE` `TRACK_ENDED`, status Objects advance `LARGEST_OBJECT`, cached Objects preserve Delivery Mode and Subgroup ID, and `LARGEST_OBJECT` is tracked monotonically separately from cache eviction.

- `relay_core`: inbound `PUBLISH` and upstream `SUBSCRIBE` sources share one `SourceState` and one REQUEST_UPDATE / pending / rollback path; the only intentional difference is that a rejected upstream SUBSCRIBE update drops the source and ends downstream links while an inbound PUBLISH source keeps its publication and clears only pending optimistic state. Observable message order is deterministic for every map traversal (sorted keys), every `RelayConnectionPort` callback and `SessionOperations` call is preceded by `set_time` with the core clock (including `drain` and `next_deadline_ms`), buffer and cache accounting is centralized in `BufferBudget` with pre-checked per-destination / per-connection / aggregate budgets and returns to zero after cleanup, and `UpstreamFanout` stores `(connection_id, target_id)` instead of scanning all connections.
- `replay`: `ReplayResponder` applies Range Filter parameters before accounting for a response, so filtered-out objects no longer trigger `EXCESSIVE_LOAD` or fill aborts; `TrackHistory` stores tracks in `Map[String, TrackEntry]` and `ReplayResponder` uses a single response record type.
- `subscription_queue`: readiness is driven by session notices only, and `max_entries` bounds queued entries.

### Features

- **Protocol codec limits, single frame parser, version table API, and unknown-extension policy**
  - `protocol`: `CodecLimits` (defaults equal the Draft 22 maxima for control frame payload, SETUP option data, GOAWAY URI, Reason Phrase, Track Namespace fields, Full Track Name bytes, and KVP blob bytes; local values may lower a limit, values above Draft 22 maxima are clamped), accepted as `limits~` by encode/decode/encoded-size/property-validation APIs and applied to every path including `PUBLISH_SKIPPED` Track Name and nested `FILL_PARAMETERS`.
  - `protocol`: `parse_subgroup_frame_header` / `parse_subgroup_frame_payload` and `parse_fetch_data_frame_header` / `parse_fetch_data_frame_payload` are shared by frame scanners and decoders; `read_control_frame_header_view`, `read_publish_identity_at`, and `parse_datagram_header_view` are shared by decoders and peeks. Parity property tests cover scanner/decoder and peek/decoder agreement.
  - `protocol`: `supported_versions`, `is_supported_version_alpn`, and table-derived `alpn_for` / `version_from_alpn` from the single `version_infos` table.
  - `protocol` / docs: unknown control message and Message Parameter types are rejected (Draft 22 §9, §9.20); unknown SETUP options are ignored, retained as `SetupOption { kind, value }`, and re-encoded; unknown Track/Object Properties are ignored, retained in raw `properties` bytes, and re-encoded; unknown Mandatory Track Properties and unknown stream/datagram types are rejected. See `docs/architecture.md`.
- **Lifecycle state ownership and vi64 proof coverage**
  - `lifecycle`: `ObjectDrainState` (private counters; total `note_open` / `note_close` returning `Result[ObjectDrainState, ObjectDrainError]`; `counters()` snapshot), `RequestIdRole`, `RequestIdError`, `RequestIdAllocator` (`new`, `peek`, `allocate`), and `allocate_request_id_for_role`. Existing `ObjectDrainCounters` and `allocate_request_id` APIs remain for compatibility.
  - `vi64`: `QuicVarintError`; `.mbtp` contracts now cover `write_vi64_at` (written width and bytes), `encode_vi64` (length and bytes), and `decode_vi64_view` (`None` conditions, width/offset, decoded value and overflow bound). Primitive byte conversion and `unsafe_reinterpret_as_bytes` remain axiomatized helper boundaries.

- **Draft 22 malformed Track, Immutable Properties, Prior Gap, and relay upstream subscription gaps**
  - `protocol`: `property_immutable_properties` (0x0B), `object_property_prior_group_id_gap` (0x3C), `object_property_prior_object_id_gap` (0x3E), `immutable_properties`, `prior_group_id_gap`, `prior_object_id_gap`, `validate_prior_gap_values`, `validate_track_properties`, `peek_publish_identity_view`, `peek_object_datagram_track_alias`, and the `CodecError` variants `NestedImmutableProperties`, `DuplicateImmutableProperties`, `MalformedPriorGroupIdGap`, `MalformedPriorObjectIdGap`, and `InvalidTrackPropertyValue`.
  - `session`: `SessionNotice::Track(TrackNotice)` with `TrackNotice::{MalformedSubscriptionTrackNotice, MalformedFetchTrackNotice}`, `MalformedTrackReason` and `ObjectDeliveryMode`, `Session::fill_fetch_timeout_ms`, `Session::subscription_parameters`, `Session::subscription_properties`, and `SessionConfig::max_track_validation_entries`.
  - `driver`: `SessionOperations::fill_fetch_timeout_ms`, `SessionOperations::subscription_parameters`, and `SessionOperations::subscription_properties`.
  - `relay_core`: upstream SUBSCRIBE/REQUEST_UPDATE support (`src/relay_core/upstream_subscription.mbt`), malformed Track handling (`src/relay_core/malformed.mbt`), Draft 22 property helpers (`src/relay_core/draft22.mbt`), `MAX_CACHE_DURATION`, `FILL_TIMEOUT` / Timed-Out gaps, `LARGEST_OBJECT` tracking, and the cache duplicate guard.
  - Docs: `docs/architecture.md` and `docs/native-relay.md` document the new behavior, configuration default, and remaining out-of-scope items.
- **`protocol` product-name constants and version-sync source coverage**
  - `protocol`: `native_probe_product_name` (`moq-mbt`), `relay_product_name` (`moq-mbt-relay`), and `native_example_product_name` (`moq-mbt-example`). Relay SETUP, probes, interop client TAP header, native example, generated certificate CN, and the MsQuic registration name use these constants with `implementation_name` / `implementation_name_bytes` instead of string literals.
  - `scripts/check-version-sync.sh`: scans every source kind under `src/` (`*.mbt`, `*.mbtp`, `*.c`, `*.h`, `*.js`, `*.cjs`, `*.mjs`, `*.ts`) for hardcoded product names, implementation name/version, and ALPN, while documenting `docs/` and standalone `scripts/` as exclusions.

### Deprecations

- The following deprecated aliases are kept for at least one minor release and will be removed in `0.16.0`:
  - `native_transport`: `NativeClient::open` -> `NativeClient::connect`.
  - `http3`: `Client::on_stream_stopped` and `Server::on_stream_stopped` -> `on_send_stopped`; `moq_code_application_error_code` -> `moq_code_to_application_error_code`. MoQ WebTransport error-code translation moved to `native_transport` (`moq_code_to_webtransport_error_code`, `webtransport_error_code_to_moq_code`, `moq_code_to_application_error_code`).
  - `browser_transport`: `WebTransportStreamDirection` -> `StreamDirection`.
  - `protocol`: `request_error_internal` -> `request_error_internal_error`.
  - `protocol`: `FetchPoint` -> `FetchLocation`; `range_filters_invalid_spec` -> `range_filter_spec_invalid` (the aliases moved from `primitives` to `protocol`; see the breaking change above).
  - `vi64`: `encoded_width_of` -> `Vi64Width::from_encoded`; `decoded_width_of` -> `Vi64Width::from_decoded`.
- `native_transport` event/error variants, `http3` `Event::StreamStopped`, and `browser_transport` event variants cannot be aliased and are removed without wrappers.

### Documentation

- Added the dependency-free `test_fakes` leaf package with `FakeClock`; `test_support` re-exports it and `session` / `driver` tests can use it without a dependency cycle.

### Other changes

- Version bumped to `0.15.0` (`moon.mod` and `protocol.implementation_version`).

## draft22-v0.14.0

### Breaking changes

- **`Session::send_goaway_effects` and driver `SessionOperations::send_goaway` take `@protocol.GoAwayMessage`**
  - Affected packages: `session`, `driver`.
  - Old API: `Session::send_goaway_effects(timeout_ms : UInt64) -> Result[SessionEffects, SessionError]` and `SessionOperations::send_goaway(timeout_ms : UInt64) -> Result[Unit, SessionOperationError]` always sent a GOAWAY with a zero-length New Session URI and only a timeout.
  - New API: `Session::send_goaway_effects(message : @protocol.GoAwayMessage) -> Result[SessionEffects, SessionError]` and `SessionOperations::send_goaway(message : @protocol.GoAwayMessage) -> Result[Unit, SessionOperationError]`, where `GoAwayMessage::{ uri : Bytes, timeout_ms : UInt64 }`. Client-role sessions reject a non-empty `uri` with `SessionError::ClientGoAwayUriNonEmpty` and a `uri` longer than 8,192 bytes with `SessionError::InvalidGoAwayUri`; server-role sessions send `uri` as the GOAWAY New Session URI. New `Session::send_request_goaway_effects(stream, message)` and `SessionOperations::send_request_goaway(stream, message)` send a GOAWAY on a request stream.
  - Migration: replace the timeout argument with `{ uri: b"", timeout_ms: ... }` to keep the previous wire behavior, and use `send_request_goaway_effects` / `send_request_goaway` for request-stream GOAWAY.
- **Added `RelayConfig::goaway_uri` and `RelayConfig::priority_scheduling`**
  - Affected packages: `relay_core` (including callers with exhaustive `RelayConfig` struct literals).
  - Old API: `RelayConfig` had neither field, so exhaustive struct literals did not include them, relay-sent GOAWAY always used an empty New Session URI, and queued downstream Objects and datagrams drained FIFO.
  - New API: `RelayConfig::goaway_uri : Bytes` (default `b""`) is the New Session URI advertised in relay-sent GOAWAY messages; empty advertises no migration URI and peers reuse the current connection, a non-empty value is only valid for server-role sessions, and a value longer than 8,192 bytes makes `drain` record `SessionError::InvalidGoAwayUri` and clean up the connection without sending a GOAWAY. `RelayConfig::priority_scheduling : Bool` (default `true`) enables the Draft 22 §5.1.2 priority scheduler for queued downstream subscription Objects, fill fetch emissions, and Object Datagrams; standalone FETCH responses and relayed upstream FETCH buffers remain FIFO, and `false` drains every queue in global arrival order (FIFO). See `docs/architecture.md` and `docs/native-relay.md`.
  - Migration: add `goaway_uri: b""` and `priority_scheduling: true` to exhaustive `RelayConfig` literals, or construct with `{ ..RelayConfig::default(), ... }`.
- **New `SessionError` variants for reserved namespaces, Track Properties, and GOAWAY URIs**
  - Affected packages: `session`.
  - Old API: `SessionError` had no variants for these rejections; reserved namespaces were accepted, unknown Mandatory Track Properties were ignored, and GOAWAY URIs were not validated.
  - New API: `SessionError::ReservedNamespace`, `SessionError::UnknownMandatoryTrackProperty(UInt64)`, `SessionError::InvalidTrackProperties`, `SessionError::InvalidGoAwayUri`, and `SessionError::ClientGoAwayUriNonEmpty`. `ReservedNamespace`, `UnknownMandatoryTrackProperty`, and `InvalidTrackProperties` are `Request`-category local rejections (the wire rejections are `REQUEST_ERROR` `DOES_NOT_EXIST` (0x10) and `UNSUPPORTED_EXTENSION` (0x33)); the GOAWAY URI variants are `State`-category local misuse. `SessionError` is `#non_exhaustive`, so existing matches keep compiling through their default arm.
  - Migration: add explicit arms for the new variants if the default arm is not appropriate; local APIs that previously accepted reserved namespaces, malformed Track Properties, or unknown mandatory Track Properties now return these errors.
- **Protocol property and reserved-namespace helper API changes**
  - Affected packages: `protocol`, and any caller of the changed helpers (`relay_core`).
  - Old API: `TrackName::reserved_dot()`, `unknown_mandatory_track_property(properties : Bytes, known : FixedArray[UInt64])`, and `default_publisher_priority(track_properties : Bytes) -> Byte` (which silently returned 128 for malformed lists).
  - New API: `TrackName::is_reserved_namespace()`, `TrackNamespace::is_reserved()`, `parameters_reference_reserved_namespace(parameters)`, `unknown_mandatory_track_property(properties : Bytes) -> Result[UInt64?, DecodeError]` using the shared `supported_track_property_kinds` constant, `is_supported_track_property(kind)`, `default_publisher_priority(track_properties : Bytes) -> Result[Byte, DecodeError]` (reports malformed lists and values above 255), and `default_priority : Byte = 128`. `error_code.mbt` now exposes the Draft 22 §12 error-code constants (request, stream-reset, PUBLISH_DONE, and session codes), `request_error_redirect`, and `RequestErrorMessage::new` / `does_not_exist` / `unsupported_extension` / `going_away` / `invalid_filter` / `invalid_range` / `excessive_load` / `internal_error` / `prefix_overlap`.
  - Migration: replace `reserved_dot()` with `is_reserved_namespace()`, drop the `known` argument from `unknown_mandatory_track_property`, and handle the `Result` from `default_publisher_priority` (for example `.unwrap_or(@protocol.default_priority)`).

### Behavior changes

- `protocol`, `session`, `relay_core`: Track Namespaces whose first field is `.` or `.session` are reserved (Draft 22 §2.4.3, §6.5). Decoding still accepts them, but inbound `SUBSCRIBE`, `PUBLISH`, `FETCH`, `TRACK_STATUS`, `SUBSCRIBE_TRACKS`, and namespace requests are rejected with `REQUEST_ERROR` `DOES_NOT_EXIST` (0x10) before GOAWAY or acceptance checks and produce the corresponding `Peer*RejectedNotice`; local session APIs return `SessionError::ReservedNamespace`. `NAMESPACE` / `NAMESPACE_DONE` whose joined namespace is reserved are ignored. The relay applies the same rejection to client requests.
- `protocol`, `session`, `relay_core`: Track Properties 0x4000-0x7FFF are Mandatory Track Properties. The implementation supports the Track Properties 0x02, 0x04, 0x06, 0x0E, 0x22, and 0x30 (all below 0x4000) and treats every Mandatory Track Property as unsupported. `PUBLISH` containing a Mandatory Track Property is rejected with `REQUEST_ERROR` `UNSUPPORTED_EXTENSION` (0x33); `SUBSCRIBE_OK` and `FETCH_OK` containing one cancel the request without sending `REQUEST_ERROR`, resetting open streams with `CANCELLED` (0x1); local publication rejects the property with `SessionError::UnknownMandatoryTrackProperty`. An Object Property list containing a Mandatory Track Property is malformed on every decode and encode path (including Subgroups) and is rejected as a decode error.
- `session`: inbound requests rejected because of a sent or received GOAWAY emit the matching `Peer*RejectedNotice`, and a request-stream GOAWAY is accepted while a request is still pending. Invalid local Track Properties (malformed lists, invalid `DEFAULT_PUBLISHER_GROUP_ORDER`, or a `DEFAULT_PUBLISHER_PRIORITY` above 255) return `SessionError::InvalidTrackProperties`; received invalid values close the session with `PROTOCOL_VIOLATION` (0x3). Local `REQUEST_UPDATE` rejects a reserved `TRACK_NAMESPACE_PREFIX` with `SessionError::ReservedNamespace`, matching inbound handling.
- `session`: GOAWAY handling follows Draft 22 §9.2. A server-role session that receives a non-empty GOAWAY New Session URI closes with `PROTOCOL_VIOLATION` (0x3), and a duplicate GOAWAY on the control stream or the same request stream closes with `PROTOCOL_VIOLATION`. A GOAWAY timeout resets sent request-stream GOAWAY streams with `GOING_AWAY` (stream reset 0x4) and closes the session with `GOAWAY_TIMEOUT` (0x10) for a control GOAWAY. After receiving a control GOAWAY, new inbound and outbound requests are rejected with `REQUEST_ERROR` `GOING_AWAY` (0x6). `Session::request_migration(request_id)` returns the `RequestMigration` (`request_id`, `stream`, `uri`, `timeout_ms`, `track`, `parameters`) received for a request; the session does not reconnect or reissue the request.
- `session`, `relay_core`: DEFAULT_PUBLISHER_GROUP_ORDER (Track Property 0x22, Draft 22 §10.5) accepts only 1 (Ascending) and 2 (Descending); any other value or a malformed Track Property list closes the session with `PROTOCOL_VIOLATION` (0x3), and local publish APIs reject invalid values. The effective Group Order resolves explicit `GROUP_ORDER` parameter first, then the Track Property, then Ascending; an omitted `GROUP_ORDER` on `FETCH` is Ascending, an omitted `GROUP_ORDER` on `SUBSCRIBE` / `SUBSCRIBE_TRACKS` uses the publisher's Track setting, and fill fetch inherits its owning subscription's effective order.
- `relay_core`: downstream delivery of subscription Objects, fill fetch emissions, and Object Datagrams uses the Draft 22 §5.1.1-5.1.2 priority scheduler by default as a total key order: subscriber priority (default 128), publisher priority (Track Property DEFAULT_PUBLISHER_PRIORITY 0x0E or header, default 128), fill fetch with a differing group order yielding to subscription delivery, group order direction and group ID, fill before subscription, datagram before subgroup, subgroup/object ID, arrival order, and link ID; links on the same connection are selected with the same keys. Queued Object Datagrams are counted against the link, per-connection, and aggregate send-buffer budgets and are dropped on overflow, counted in `dropped_datagrams` and `link_overflows`. `priority_scheduling = false` drains every queue in global arrival order (FIFO). Standalone FETCH responses and relayed upstream FETCH job buffers are not priority scheduled and drain FIFO subject to driver backpressure. Session Object send APIs and the driver pending queue remain FIFO. The relay uses `RelayConfig::goaway_uri` for its drain GOAWAY and tracks the peer's GOAWAY timeout and drain deadline; because the relay is a server-role session, a non-empty peer GOAWAY URI closes the session with `PROTOCOL_VIOLATION`.

### Features

- **Draft 22 reserved namespace, mandatory property, GOAWAY/migration, group order, and priority scheduling gaps**
  - `protocol`: `TrackNamespace::first_field_is_dot`, `TrackNamespace::is_session_namespace`, `TrackNamespace::is_reserved`, `TrackName::is_reserved_namespace`, `parameters_reference_reserved_namespace`, `supported_track_property_kinds`, `is_supported_track_property`, `unknown_mandatory_track_property`, `has_mandatory_object_property`, `goaway_uri_valid`, `default_publisher_group_order`, `default_publisher_priority`, `default_priority`, `effective_group_order`, `track_property_default_publisher_group_order`, `RequestErrorMessage` constructors, and the `error_code.mbt` Draft 22 §12 request, stream-reset, PUBLISH_DONE, and session error-code constants.
  - `session`: `Session::send_request_goaway_effects`, `Session::request_migration`, and `RequestMigration`; `SessionError` variants listed above.
  - `relay_core`: `RelayConfig::goaway_uri`, `RelayConfig::priority_scheduling`, and the per-link `LinkScheduler` (`src/relay_core/scheduler.mbt`) that implements the §5.1.2 ordering.
  - `driver`: `SessionOperations::send_goaway(message)`, `SessionOperations::send_request_goaway(stream, message)`, and `SessionOperations::request_migration(request_id)`.
  - Docs: `docs/architecture.md` documents the new behavior and configuration defaults.

## draft22-v0.13.0

### Breaking changes

- **Renamed packages**
  - Affected packages: `moq_primitives` (was `moq_core`), `moq_lifecycle`
    (was `lifecycle`), `moq_vi64` (was `vi64`), `subscription_queue` (was
    `app`), `native_transport` (was `transport`), `native_relay` (was
    `relay`), and `webtransport_adapter` (was `js_adapter`).
  - Old API: module imports `OJII3/moq-mbt/{moq_core,lifecycle,vi64,app,transport,relay,js_adapter}`
    and aliases `@moq_core`, `@lifecycle`, `@vi64`, `@app`, `@transport`,
    `@relay`, `@js_adapter`.
  - New API: module imports `OJII3/moq-mbt/{moq_primitives,moq_lifecycle,moq_vi64,subscription_queue,native_transport,native_relay,webtransport_adapter}`
    and aliases `@moq_primitives`, `@moq_lifecycle`, `@moq_vi64`,
    `@subscription_queue`, `@native_transport`, `@native_relay`,
    `@webtransport_adapter`. `protocol`, `session`, `driver`, `http3`,
    `relay_core`, `replay`, `test_support`, `interop_fixture`, and the
    command packages keep their names.
  - Migration: update `moon.pkg` import paths and source aliases; replace
    `@moq_core.X` with `@moq_primitives.X`, `@lifecycle.X` with
    `@moq_lifecycle.X`, `@vi64.X` with `@moq_vi64.X`, `@app.X` with
    `@subscription_queue.X`, `@transport.X` with `@native_transport.X`,
    `@relay.X` with `@native_relay.X`, and `@js_adapter.X` with
    `@webtransport_adapter.X`.
- **Renamed relay command `cmd/moq_relay` to `cmd/relay_server`**
  - Affected package: `cmd/relay_server` (was `cmd/moq_relay`).
  - Old API: package path `src/cmd/moq_relay` and executable/usage name
    `moq_relay`.
  - New API: package path `src/cmd/relay_server` and executable/usage name
    `relay_server`.
  - Migration: run `moon run --release --target native src/cmd/relay_server -- ...`;
    update scripts, containers, and docs that invoked `moq_relay`.
- **Moved the browser sample from `src/examples/browser` to `examples/browser`**
  - Affected path: `examples/browser` (was `src/examples/browser`).
  - Old path: `src/examples/browser`.
  - New path: `examples/browser`. The Vite app and its `README.md` now live
    outside the MoonBit `src` tree; `src/examples/native` is unchanged.
  - Migration: update scripts, docs, and local commands to use
    `examples/browser`; run `npm install` and `npm run dev` from that
    directory.
  - Impact: references to `src/examples/browser` no longer resolve, and the
    browser sample is no longer scanned as part of the `src` tree.
- **Interop client moved to `interop_runner`; `cmd/track_probe` public API
  removed**
  - Affected packages: `interop_runner` (new, native-only) and
    `cmd/track_probe`.
  - Old API: `cmd/track_probe` exported `run_fetch`, `run_late_join`,
    `run_lifecycle`, and `run_namespace`; the moq-interop-runner test
    client and shared probe helpers lived inside `src/cmd/track_probe`.
  - New API: `src/cmd/track_probe` has no public API and implements the
    normal probe subcommands (`publish`, `subscribe`, `lifecycle`,
    `namespace`, `datagram-smoke`, `fetch`, `late-join`). It depends on
    the native-only `OJII3/moq-mbt/interop_runner` package, which exports the
    interop client mode and shared probe helpers: `interop_client_mode`,
    `run_interop_client`, `setup_client`, `take_driver_events`,
    `drive_probe_transport_event`, `drive_session_result`,
    `drive_session_result_with_context`, `lifecycle_poll`,
    `lifecycle_request_stream`, `datagram_is_end_of_track`,
    `stream_frame_is_end_of_track`, `ProbeClient`, `TrustOptions`, and
    `LifecyclePeer`.
  - Migration: use the `track_probe` CLI (`publish`, `subscribe`,
    `lifecycle`, `namespace`, `datagram-smoke`, `fetch`, `late-join`, and
    `--list` / `--test` for interop) for command-line use; import
    `OJII3/moq-mbt/interop_runner` (native target only) for the interop
    client or probe helpers. The removed `run_*` helpers have no public
    replacement; move any in-process use behind the CLI or into the caller.
- **Added `SessionConfig::publish_done_drain_timeout_ms`**
  - Affected package: `session`.
  - Old API: `SessionConfig` had no `publish_done_drain_timeout_ms` field, so
    exhaustive struct literals did not include it.
  - New API: `SessionConfig::publish_done_drain_timeout_ms : UInt64` (default
    `10000`, milliseconds) bounds how long a received `PUBLISH_DONE` waits
    for matching Object Streams before the subscriber releases the notice and
    stops the remaining streams. `0` disables the fallback timer when the
    subscription has no delivery timeout; a nonzero subscription delivery
    timeout still arms the timer. See `docs/architecture.md`.
  - Migration: add `publish_done_drain_timeout_ms: 10000UL` to explicit
    `SessionConfig` literals, or construct with
    `{ ..SessionConfig::default(), ... }`.
- **Added `NativeConnectionOps::negotiated_version`**
  - Affected package: `native_transport`.
  - Old API: `NativeConnectionOps` required `negotiated_alpn`, and
    `NativeClient` derived the MoQ version from the TLS ALPN.
  - New API: `NativeConnectionOps` requires
    `negotiated_version(Self) -> @protocol.Version? raise TransportError`.
    Raw `Connection` derives it from the ALPN; `WebTransportConnection`
    returns the version negotiated through `WT-Protocol` while its TLS ALPN
    stays `h3`.
  - Migration: implement `negotiated_version` on custom
    `NativeConnectionOps` types (for raw QUIC return
    `@protocol.version_from_alpn_bytes` of `negotiated_alpn()`; for
    WebTransport return the negotiated `WT-Protocol` version).
- **Renamed `SessionConfig::max_pending_peer_updates` to `SessionConfig::max_request_updates`**
  - Affected packages: `session`, `relay_core`, `driver`, `native_transport`,
    `webtransport_adapter`, `test_support` (the last three expose
    `@session.SessionConfig` in public functions, so callers with exhaustive
    `SessionConfig` literals must migrate).
  - Old API: `SessionConfig::max_pending_peer_updates : UInt64` (default
    `16`) bounded queued peer `REQUEST_UPDATE` messages per request for
    subscriptions, namespace subscriptions, namespace publications, and
    `SUBSCRIBE_TRACKS`. On overflow the session rejected the update with
    `REQUEST_ERROR` `EXCESSIVE_LOAD` (0x9) and terminated the request without
    advertising any SETUP option. Inbound `FETCH` updates did not use this
    bound: a `FETCH` allowed one pending update and a second pending update
    produced `UnexpectedPeerMessage`.
  - New API: `SessionConfig::max_request_updates : UInt64` (default `16`,
    messages per request stream). `Session::new` advertises it in the local
    SETUP as Draft 22 §9.1.7 `MAX_REQUEST_UPDATES` (Setup Option 0x08) when
    the effective limit is nonzero and the caller's `Setup` does not already
    contain that option; an explicit option in `Setup` takes precedence.
    `0` omits the option and means unlimited. The effective advertised value
    is also the inbound limit: receiving a peer `REQUEST_UPDATE` beyond it
    closes the session with `TOO_MANY_REQUEST_UPDATES` (0x1B) through
    `SessionError::TooManyRequestUpdates`. `Session::peer_max_request_updates()`
    and the driver's `SessionOperations::peer_max_request_updates()` return
    the peer's advertised limit. Inbound `FETCH` updates now queue FIFO and
    honor the same limit. `relay_core` advertises
    `RelayConfig::session_config.max_request_updates` in its SETUP. See
    `docs/architecture.md`.
  - Migration: replace `max_pending_peer_updates` with
    `max_request_updates` in `SessionConfig` literals (including literals
    passed to `native_transport`, `webtransport_adapter`, and
    `test_support` helpers); use `0` for the previous unlimited behavior, or
    supply an explicit `MAX_REQUEST_UPDATES` option in `Setup` to override
    the advertised and enforced limit. Replace expectations of
    `REQUEST_ERROR` `EXCESSIVE_LOAD` for update overflow with session closure
    at `TOO_MANY_REQUEST_UPDATES` (0x1B), and update `FETCH` tests that
    expected a second pending update to produce `UnexpectedPeerMessage`.
- **`MessageParameter::AuthorizationToken` now carries a structured `AuthToken`**
  - Affected package: `protocol` (and every caller of `AuthorizationToken`).
  - Old API: `MessageParameter::AuthorizationToken(Bytes)` carried the raw
    Draft 22 Token structure bytes without validation.
  - New API: `MessageParameter::AuthorizationToken(@protocol.AuthToken)` with
    `AuthToken::{Delete(UInt64), Register(UInt64, UInt64, Bytes),
    UseAlias(UInt64), UseValue(UInt64, Bytes)}`. New protocol helpers:
    `encode_auth_token`, `decode_auth_token`, `auth_token_setup_option`,
    `setup_auth_tokens`, `setup_max_auth_token_cache_size`, and
    `AuthToken::encoded_size` / `cache_entry_size`. Decoding validates the
    Token structure; an undecodable structure yields
    `CodecError::InvalidAuthTokenStructure` (session close
    `KEY_VALUE_FORMATTING_ERROR` 0x6).
  - Migration: replace `AuthorizationToken(raw)` with
    `AuthorizationToken(UseValue(token_type, token_value))`; decode an old raw
    Token structure with `@protocol.decode_auth_token(raw)`, and build SETUP
    option 0x03 with `@protocol.auth_token_setup_option(token)`. Raw byte
    literals such as `b"token"` are not valid Token structures.
- **Added `RelayConfig::max_auth_token_cache_size`**
  - Affected package: `relay_core`.
  - Old API: `RelayConfig` had no Authorization Token cache limit and relay
    SETUP advertised only `MAX_FILTER_RANGES`, `MOQT_IMPLEMENTATION`, and
    (when nonzero) `MAX_REQUEST_UPDATES`.
  - New API: `RelayConfig::max_auth_token_cache_size : UInt64` (default `0`,
    bytes) is advertised in SETUP as Draft 22 §9.1.3
    `MAX_AUTH_TOKEN_CACHE_SIZE` (Option 0x04), in ascending option order
    `[4, 6, 7, 8]`. Zero follows the Draft 22 default and prohibits token
    aliases. See `docs/architecture.md` and `docs/native-relay.md`.
  - Migration: add `max_auth_token_cache_size: 0UL` to exhaustive
    `RelayConfig` literals, or construct with `{ ..RelayConfig::default(), ... }`.
- **Namespace subscription and SUBSCRIBE_TRACKS update notices now carry parameters**
  - Affected packages: `session`, `relay_core`, `driver`.
  - Old API: `PeerNamespaceSubscriptionRequestedNotice(InboundRequest,
    TrackNamespace)`, `PeerNamespaceSubscriptionUpdateRequestedNotice(
    InboundRequestUpdate, TrackNamespace)`, and
    `PeerSubscribeTracksUpdateRequestedNotice(InboundRequestUpdate,
    TrackNamespace)`.
  - New API: each notice carries a trailing
    `Array[@protocol.MessageParameter]` with the resolved request/update
    parameters (including Authorization Token `UseValue` values and
    `TrackNamespacePrefix` for updates).
  - Migration: add the parameters argument to constructors and pattern
    matches; use the parameters for authorization decisions instead of
    re-reading the request message.

### Behavior changes

- `protocol`, `session`: AUTHORIZATION TOKEN parameters and SETUP option 0x03
  are validated against Draft 22 §8.9. Undecodable Token structures close the
  session with `KEY_VALUE_FORMATTING_ERROR` (0x6); SETUP REGISTER over the
  local cache limit is treated as USE_VALUE; non-SETUP REGISTER over the limit
  closes with `AUTH_TOKEN_CACHE_OVERFLOW` (0x13); duplicate aliases close with
  `DUPLICATE_AUTH_TOKEN_ALIAS` (0x14); unknown aliases close with
  `UNKNOWN_AUTH_TOKEN_ALIAS` (0x17); malformed well-formed tokens reject the
  request with REQUEST_ERROR `MALFORMED_AUTH_TOKEN` (0x4) or close 0x16;
  duplicate resolved Token Type/Value pairs within SETUP close 0x16; an
  expired alias rejects USE_ALIAS with REQUEST_ERROR `EXPIRED_AUTH_TOKEN`
  (0x5); a server receiving SETUP DELETE/USE_ALIAS closes with
  `PROTOCOL_VIOLATION` (0x3). Inbound Authorization Tokens resolve to
  `UseValue` parameters in notices and still register aliases when the message
  is later rejected for a non-session reason.
- `session`: outbound Authorization Token aliases are tracked separately from
  inbound aliases. Outbound alias cache changes are committed only after the
  message encoding and send action succeed; an encode failure leaves no
  registered alias. SETUP aliases that fail to register under the peer's
  `MAX_AUTH_TOKEN_CACHE_SIZE` are purged (the mapping is dropped and a later
  USE_ALIAS returns `OutboundUnknownAuthTokenAlias`); outbound REGISTER that
  cannot fit the peer's cache is sent as USE_VALUE and not retained. SETUP
  aliases are acknowledged when the handshake completes; message-registered
  aliases stay unacknowledged until a response is received on the REGISTER
  stream. USE_ALIAS on a different stream before that response is rewritten to
  USE_VALUE, and DELETE is rejected with `AuthTokenAliasUnacknowledged` while
  the alias has an unacknowledged REGISTER or USE_ALIAS. Local outbound token
  errors use `OutboundDuplicateAuthTokenAlias`,
  `OutboundUnknownAuthTokenAlias`, and `OutboundMalformedAuthToken` and are
  returned as local errors rather than session close. Rejecting an
  Authorization Token in a pending `REQUEST_UPDATE` rejects all pending updates
  for that request and records the rejected update IDs in the duplicate
  history; inbound token resolution runs before early request-state checks so
  REGISTER is retained when the message is rejected for a non-session reason.
  `PeerSubscriptionRejectedNotice` keeps its existing payload (no error code);
  rejected REQUEST_UPDATE notices and the `REQUEST_ERROR` send actions carry the
  token error code.
- `session`: outbound Authorization Token alias acknowledgment covers response
  messages only (`RequestOk` / `RequestError` / `SubscribeOk` / `FetchOk`),
  including REQUEST_UPDATE responses on a peer PUBLISH stream; data messages
  such as `PublishStateNotify` / `PublishDone` do not acknowledge. Pending
  alias state is released when a request stream ends, resets, or is cancelled
  before a response: pending `USE_ALIAS` entries are removed and an
  unacknowledged `REGISTER` mapping is purged (a later `USE_ALIAS` returns
  `OutboundUnknownAuthTokenAlias`; the peer may retain a stale cache entry).
  Outbound token parameters are validated synchronously at the API call and
  `open_*` registers the stream/route only after prepare and encode succeed.
  Local SETUP with duplicate resolved Token Type/Value pairs is rejected at
  `Session::new`; a peer SETUP REGISTER downgraded to USE_VALUE still resolves a
  later USE_ALIAS in the same SETUP from the stored type/value (duplicate
  values still close 0x16), and a later REGISTER that fits removes the stale
  downgraded entry. Outbound parameters with duplicate resolved Token Type/Value
  pairs are rejected with `OutboundMalformedAuthToken` (conflicting alias
  registrations return `OutboundDuplicateAuthTokenAlias`).
  `desired_subscriptions` stores a normalized snapshot of the outbound
  SUBSCRIBE parameters instead of response parameters: REGISTER/USE_ALIAS
  resolve to `UseValue` via the current outbound cache (registered entries) or
  an earlier REGISTER in the same message, an unresolved USE_ALIAS returns
  `OutboundUnknownAuthTokenAlias`, DELETE is dropped, duplicate token values are
  removed, and other parameters including FILL_PARAMETERS are preserved, so
  resubscribe restores fill fetches and does not depend on alias state in the
  new session. Accepted updates normalize and merge the same way. Desired
  subscriptions passed to `Session::new` are stored as given and normalized
  again when restored after SETUP. FETCH auth-token rejection rejects all
  pending peer updates, releases their IDs, emits one
  `PeerFetchUpdateRejectedNotice` per rejected ID, and terminates the fetch
  like `reject_fetch_update`. Local outbound token errors (including
  `AuthTokenAliasUnacknowledged`) are State / LocalMisuse.
- `session`: peer `REQUEST_UPDATE` overflow now closes the session with
  `TOO_MANY_REQUEST_UPDATES` (0x1B) instead of rejecting the update with
  `REQUEST_ERROR` `EXCESSIVE_LOAD` (0x9). Inbound FETCH updates are queued
  FIFO so limits greater than one work, and the limit check runs before GOAWAY,
  parameter, and overlap handling for every request family.
- `session`: sending Objects or Object Datagrams on a paused subscription
  (`FORWARD=0`) is rejected with `SubscriptionNotAccepted` instead of being
  sent.
- `session`: a subscription's fill fetch is preserved and restored when its
  data stream arrives after the fill fetch was discarded or before the Largest
  Object is known, so historical Objects are delivered instead of being
  dropped.
- `session`: a received `PUBLISH_DONE` drains using
  `publish_done_drain_timeout_ms` and Stream Count. Open fill fetches are
  stopped only when the notice is released (drain complete or timer expired),
  so in-flight fill Objects are delivered first. A Stream Count of
  `2^64-1` releases once the currently open streams close; later streams are
  discarded.
- `moq_lifecycle`: `ObjectDrainCounters::ready` returns true for
  `Stream Count = 2^64-1` once `active_streams` is 0 instead of requiring
  `observed_streams` to equal the maximum, while exact counts still require
  `observed_streams == Stream Count`.
- `http3`, `native_transport`, `native_relay`: WebTransport responses accept any 2xx
  `:status` (draft-02), and WebTransport stream error-code conversion is
  shared in `http3` with MoQ codes outside the 32-bit range mapping to
  application code 0.
- `session`: a `FETCH_OK` End Location that precedes the FETCH Start
  Location is rejected with `InvalidFetchRange` (PROTOCOL_VIOLATION), including
  when the inclusive End Location is one Object before a nonzero Start Object.
- `interop_runner`: the history interop publisher resolves group-end
  `LOCATION_FILTER` bounds and descending group traversal per draft-22, and
  the fetch/join readers accept and validate End-of-Range gap markers inside
  the requested range instead of rejecting them.

### Features

- **Draft 22 Authorization Token cache and alias compression**
  - `session`: `Session::auth_tokens()` returns peer-registered alias entries
    (`AuthTokenEntry` with `token_alias`, `token_type`, `value`, `expired`) in
    ascending alias order, and `Session::expire_auth_token_alias(alias)` marks
    an inbound alias expired while retaining it and its cache size until the
    peer deletes it. Local `subscribe_namespace`,
    `update_namespace_subscription`, and `update_subscribe_tracks` accept
    optional `parameters` (for Authorization Tokens).
  - `protocol`: `setup_auth_tokens` decodes SETUP option 0x03 in wire order and
    `setup_max_auth_token_cache_size` reads option 0x04 (default 0).
  - `relay_core`: Authorization Tokens forwarded to another session are
    normalized to `UseValue` (`Register` becomes `UseValue`; `UseAlias` and
    `Delete` are dropped), and `SUBSCRIBE_TRACKS`-derived `PUBLISH` still omits
    `AUTHORIZATION_TOKEN`.
  - `relay_core`: `RelayConfig::max_auth_token_cache_size` is configurable from
    `relay_server --max-auth-token-cache-size=N`.
  - `driver`: `PeerNamespaceSubscriptionUpdateRequestedNotice` and
    `PeerSubscribeTracksUpdateRequestedNotice` notice cost counts the update
    parameters once (the parameters already contain the Track Namespace
    Prefix). `register_published_track` normalizes local Authorization Token
    metadata to `UseValue`.
- **`Session` and driver PUBLISH_STATE_NOTIFY send API**
  - `session`: `Session::publish_state_notify_effects(subscription_stream, parameters)`
    sends Draft 22 §9.10 `PUBLISH_STATE_NOTIFY` on an accepted publisher-side
    subscription stream (local `PUBLISH` or inbound `SUBSCRIBE`). Only
    `LARGEST_OBJECT`, `FORWARD`, and `LOCATION_FILTER` are accepted.
    `LARGEST_OBJECT` is filled from the monotonic maximum of the tracked
    largest published location and any `LARGEST_OBJECT` already known for the
    subscription when omitted; an explicit `LARGEST_OBJECT` that advances the
    tracked largest is recorded. The call updates publisher-side forwarding,
    filter, and joining state, rejects pending subscription updates with
    `RequestUpdatePending`, and returns `SessionEffects` containing the send
    (and any `AbortSend`) actions.
  - `driver`: `SessionOperations::publish_state_notify(subscription_stream, parameters)`
    runs the session operation through the driver.
- **Native WebTransport-over-HTTP/3 client support**
  - `native_transport`: `Connection::connect_with_alpn` offers an ordered ALPN list
    (with an optional extra ALPN, mirroring the server listener), and
    `Connection::connect_h3_with_trust` connects with ALPN `h3`. The existing
    `Connection::connect_with_trust` behavior is unchanged.
  - `http3`: new Sans-I/O `Client` state machine for WebTransport over HTTP/3
    draft-02: client control stream and SETTINGS, deferred extended CONNECT
    after server SETTINGS enable WebTransport, response validation
    (`:status=2xx`, `wt-protocol`), server stream classification and
    preamble stripping, datagrams with Quarter Stream ID prefix, close
    capsules, reset/stop error-code mapping, and pre-session buffering.
  - `native_transport`: new `WebTransportConnection` adapter over `Connection` and
    `http3.Client` implementing `ConnectionOps` and `NativeConnectionOps`
    (stream preambles, datagram prefix and capability, close capsule + FIN,
    local/remote close code translation, initial DCID, negotiated ALPN and
    WT protocol, and `negotiated_version` from WT-Protocol).
  - `interop_runner`: the interop client (launched by `cmd/track_probe`)
    accepts `https://` relay URLs in
    addition to `moqt://`. WebTransport connections negotiate the MoQ version
    through `WT-Protocol`, omit PATH/AUTHORITY from SETUP, and report
    `transport: webtransport-h3`, `alpn: h3`, `webtransport_protocol`, and
    `moqt_version` in TAP metadata. `moqt://` remains raw QUIC.
  - `scripts/check-interop.sh` runs all 37 interop scenarios over both raw
    QUIC and WebTransport; `scripts/check-relay-webtransport.sh` also checks
    native `track_probe` WebTransport scenarios against the native relay.

### Notes

- `session`: `PUBLISH_STATE_NOTIFY` sender obligation (Draft 22 §9.10): a
  publisher MUST NOT use it to change a subscriber-controlled subscription
  parameter unless the subscriber requested the change.
  `Session::publish_state_notify_effects` accepts `FORWARD` and
  `LOCATION_FILTER` because they are allowed in the message scope, and
  callers are responsible for reporting only subscriber-requested or
  publisher-current state (§9.20.9, §9.20.18). Omitted `LARGEST_OBJECT` is
  filled from the monotonic maximum of the tracked largest published location
  and the subscription's known `LARGEST_OBJECT`.
- WebTransport over HTTP/3 draft-02 support intentionally follows Chromium
  159 where it differs from the older draft text: HTTP Datagrams use the
  RFC 9297 Quarter Stream ID prefix, and WebTransport application error codes
  use the 32-bit `0x52e4a40fa8db..0x52e5ac983162` range. A missing
  `Sec-Webtransport-Http3-Draft` response header is accepted for
  compatibility with peers that omit it; a present unsupported value is
  rejected.
- WebTransport over HTTP/3 draft-02 requires the server's
  SETTINGS_ENABLE_WEBTRANSPORT before the client sends the extended CONNECT
  request; the native client enforces this ordering and requires the response
  `wt-protocol` to match the offered MoQ protocol.
- `README.mbt.md` was removed and `README.md` is now a regular file (it was
  previously a symlink to `README.mbt.md`). Update links or tooling that
  referenced `README.mbt.md`.

## draft22-v0.12.0

### Features

- **Session-owned Group ID allocation for local publications**
  - `publish_track` and `register_published_track` accept an
    `initial_group_id` (default `0`), and `Session::next_group_id` returns the
    session cursor for a track, which survives the end of a publication so it
    can be carried across a publisher reconnect.
  - `Session::allocate_group_id` and `Session::open_next_object_group`
    allocate from the cursor. Explicit `open_object_group`,
    `open_object_stream`, object sends, and datagram sends advance it, and
    `ObjectGroupWriter::rotate` continues the same cursor for local
    publications. `ObjectGroupWriter::group_id()` reports the writer's current
    Group ID.
  - `initial_group_id_from_epoch_ms` derives an initial Group ID from an epoch
    timestamp, reserving 1024 Group IDs per millisecond. It mitigates reuse
    across restarts when the clock does not move backwards and the track
    allocates at most 1024 Group IDs per millisecond; it is not a guarantee.
  - `SessionError::GroupIdExhausted` reports that the cursor reached
    `UInt64::MAX`.

### Notes

- The default `initial_group_id` is `0`, which reuses Group IDs when a track is
  published again against a relay that retains track locations. Callers that
  republish a track must pass the saved `Session::next_group_id` cursor or an
  epoch-derived seed. Group ID uniqueness across sessions is not guaranteed by
  the session.

## draft22-v0.11.0

### Breaking changes

- **Removed deprecated native transport and relay wrappers**
  - Affected packages: `transport`, `relay`.
  - Old APIs: `Connection::connect(host, port, insecure~, config~, version~)`,
    `Server::listen(cert_path, key_path, bind_host, port, config~, version~,
    webtransport~)`, and `RelayServer::listen(cert_path, key_path, bind_host,
    port, config~, clock~)`. The `deprecated.mbt` files that contained them are
    removed.
  - New APIs: `Connection::connect_with_trust(host, port, trust~, config~,
    version~)`, `Server::listen_tls(ServerTls::files(cert, key) |
    ServerTls::generate(hosts), ...)`, and
    `RelayServer::listen_tls(@transport.ServerTls::files(cert, key), ...)`.
  - Migration: pass `trust=Trust::Insecure` (or another `Trust`) explicitly,
    and wrap certificate files in `ServerTls::files`.
- **Removed the `insecure~` compatibility flag from `NativeClient::open`**
  - Affected package: `transport`.
  - Old API: `NativeClient::open(host, port, setup, insecure~=true)`, plus the
    internal `resolve_connection_trust` helper.
  - New API: `NativeClient::open` accepts only `trust~ : Trust = System`.
  - Migration: replace `insecure=true` with `trust=Trust::Insecure`; conflicting
    trust material is no longer accepted through a separate flag.
- **Removed the `--insecure` CLI alias**
  - Affected packages: `cmd/setup_probe`, `cmd/track_probe`, `examples/native`.
  - Old API: `--insecure` was accepted as an alias for
    `--tls-disable-verify` on `setup_probe`, the normal `track_probe`
    subcommands, and `src/examples/native`.
  - New API: only `--tls-disable-verify` (and `TLS_DISABLE_VERIFY` for the
    `track_probe` interop client) selects `Trust::Insecure`. `--insecure` is
    now rejected as an unknown option with exit code 2.
  - Migration: replace `--insecure` with `--tls-disable-verify` in scripts and
    commands.
- **Removed the positional `CERT KEY` relay CLI alias**
  - Affected package: `cmd/moq_relay`.
  - Old API: `moq_relay CERT KEY [options]` started the relay from PEM files.
  - New API: pass `--listen-tls-cert=PATH --listen-tls-key=PATH` or
    `--listen-tls-generate=HOSTS`. Any positional argument is rejected with a
    clear error and exit code 2.
  - Migration: replace positional `CERT KEY` with the `--listen-tls-cert` and
    `--listen-tls-key` flags.
- **Removed `RelayConnectionPort::new`**
  - Affected packages: `relay_core`, `relay`.
  - Old API: `RelayConnectionPort::new(operations~, failed~, receive~,
    set_time~, tick~, next_deadline_ms~, take_notices~, take_opened_streams~,
    close~)`.
  - New API: implement `RelayConnectionDriver` and call
    `RelayConnectionPort::from_driver(driver~)`. The native relay adapter now
    uses a driver adapter over `QuicSessionPump`.
  - Migration: move the callbacks into a `RelayConnectionDriver`
    implementation and pass it to `from_driver`.
- **Removed the `@session.Version` re-export**
  - Affected package: `session`.
  - Old API: `pub using @protocol {type Version}` in `client_handshake.mbt`,
    which let callers name `@session.Version`.
  - New API: use `@protocol.Version` directly.
  - Migration: replace `@session.Version` with `@protocol.Version`.
- **`SessionConfig` gained early Object buffering limits**
  - Affected package: `session`.
  - Old API: exhaustive `SessionConfig` struct literals that listed every
    field. New API: `SessionConfig` has additional
    `max_early_datagram_count : UInt64` (default 256, `0` disables early
    Datagram buffering), `max_early_datagram_bytes : UInt64` (default 1 MiB,
    `0` gives early Datagram buffering zero capacity), and
    `max_early_object_streams : UInt64` (default 64, `0` disables holding and
    rejects early streams with `StopReceiving`; this is unchanged for unknown
    aliases and now also applies to a known alias whose request is pending
    acceptance).
  - Migration: add `..SessionConfig::default()` to exhaustive literals and
    override only the fields you need, or set the three new fields explicitly.
- **Removed `Connection::peek_event`**
  - Affected package: `transport`.
  - Old API: `Connection::peek_event(timeout_ms)` returned the next event
    without consuming it and buffered it in `pending_event`.
  - New API: `Connection::next_event` is the only event-read operation. An
    adapter that needs to decide before delivering an event must hold the
    event itself instead of peeking.
  - Migration: replace `peek_event` followed by `next_event` with a single
    `next_event` and keep the event in adapter state until it is delivered.
- **Changed `track_probe publish` start to wait for the first forwarding update**
  - Affected package: `cmd/track_probe`.
  - Old behavior: after PUBLISH acceptance, every publish mode waited out a
    100 ms `forward_grace_deadline` timer before sending Objects or
    Datagrams unless a forwarding update arrived. `--wait-for-start`
    additionally blocked on stdin release and still expected a peer
    `REQUEST_UPDATE` forwarding update.
  - New behavior: the 100 ms grace timer is removed. By default `publish`
    waits for the peer's first forwarding update (`REQUEST_UPDATE` /
    `PeerSubscriptionUpdateRequestedNotice`) after PUBLISH acceptance before
    sending Objects or Datagrams, then sends only when the forwarding state
    allows it; forwarding updates continue to pause (`forward=0`) and resume
    (`forward=1`) publishing. `--wait-for-start` is an explicit stdin gate:
    after stdin release it uses the current forwarding state (default
    enabled) and does not require a forwarding update. The new publish-only
    `--no-wait-forward` flag starts sending immediately after PUBLISH
    acceptance without waiting for a forwarding update; forwarding updates
    still pause/resume when they arrive.
  - Migration: relay implementations that send `REQUEST_UPDATE` can use the
    default behavior. For relays that never send `REQUEST_UPDATE` (including
    the native relay), add `--no-wait-forward` to `track_probe publish`, or
    use `--wait-for-start` and release stdin when subscriber readiness is
    confirmed. Remove any reliance on the former 100 ms delayed start.
- **ALPN negotiation now fails closed**
  - Affected packages: `transport`, `relay`, `cmd/setup_probe`,
    `cmd/track_probe`, `cmd/moq_relay`.
  - Old behavior: `NativeClient`, `setup_probe`, and `track_probe` fell back to
    `offered_version()` when the transport reported no negotiated ALPN; the
    relay's `Connected` handler treated a missing or failed ALPN lookup as a
    version match, and acceptance swallowed `negotiated_alpn()` errors.
  - New behavior: `NativeClient::from_connection` closes the connection and
    returns `Err(Connection(TransportError("transport did not report a
    negotiated ALPN")))`; `setup_probe` and `track_probe` fail with an explicit
    message; the relay closes/fails the connection when `negotiated_alpn()`
    errors or returns `None` at `Connected`, and closes on a lookup error at
    accept time. The relay still uses `offered_version()` at accept time
    before the handshake completes and verifies the negotiated ALPN when
    `Connected` arrives.
  - Migration: ensure the transport reports a negotiated ALPN; do not rely on
    the offered version as a substitute. `version_from_alpn` callers must
    treat `None` as a negotiation failure.
- **Unknown enum variants and notices fail closed**
  - Affected packages: `driver`, `session`, `relay_core`, `relay`.
  - Old behavior: unknown `SessionNotice` variants and family arms were
    charged `0` bytes; unknown `LocationFilter` and `SubgroupIdMode` variants
    used permissive defaults (`AbsoluteStart`-style range, `0UL` or object ID);
    unknown `StreamDirection` mapped to `Bidirectional`; an unknown
    `DriverReceiveResult` was treated as `Ok(true)`.
  - New behavior: unknown notices are charged the conservative
    `notice_unknown_size_bytes` (65536 bytes). Unknown `LocationFilter::..`
    resolves to `None`; unknown `SubgroupIdMode::..` resolves to `None` in
    session encoding and skips the object in the relay; unknown
    `StreamDirection::..` maps to `Unidirectional`; unknown
    `DriverReceiveResult::..` returns a transport error.
  - Migration: add explicit handling for new variants where failing closed is
    not desired; do not depend on former permissive defaults.
- **Empty `RELAY_URL`/`TESTCASE` are treated as unset in interop client detection**
  - Affected package: `cmd/track_probe`.
  - Old behavior: `interop_client_mode` treated an empty `RELAY_URL` or
    `TESTCASE` environment variable as set.
  - New behavior: only non-empty values enable interop client mode, matching
    option parsing and the documented behavior.
  - Migration: unset the variables or leave them empty; both now mean the same
    thing.
- **Version bumped to 0.11.0**
  - Affected packages: all (`moon.mod`, `protocol`).
  - `implementation_version` and `moon.mod` `version` are `0.11.0`.

### Fixes

- **Early fill fetch streams are accepted before REQUEST_OK**
  - Affected package: `session`.
  - A locally initiated fill fetch is now registered when `REQUEST_UPDATE`
    carrying `FILL_PARAMETERS` is sent, so a peer that opens the fill stream
    before `REQUEST_OK` no longer disconnects with `UnknownRequest`.
    `REQUEST_OK` resolves the fill range from the response's `LARGEST_OBJECT`
    or an existing `joining_location` when the stream has not opened yet; if
    the range cannot be resolved, only that update's provisionally registered
    fill fetch is removed. `REQUEST_ERROR` also removes only the rejected
    update's fill fetch while keeping existing fill fetches.

## draft22-v0.10.0

### Breaking changes

- **Removed deprecated `moq_core` wrappers**
  - Affected package: `moq_core`.
  - Old API: the 15 `#deprecated` wrappers listed in `draft22-v0.8.0`:
    `filter_property_type_even`, `filter_span_end_before_start`,
    `filter_priority_span_invalid`, `filter_clause_spans_invalid`,
    `filter_clause_local_invalid`, `filter_clause_same_key`,
    `filter_clauses_have_any_invalid`, `filter_clauses_have_duplicate`,
    `filter_span_match`, `property_values_match_spans`, `clauses_match`,
    `any_set_matches`, `next_object_point`, `fetch_location_before`, and
    `fetch_location_after_start`.
  - New API: filter validation → `range_filters_invalid_spec`; matching →
    `value_in_filter_spans` / `optional_value_in_filter_spans`; fetch-range →
    `fetch_location_in_range` / `fetch_location_not_after` /
    `fetch_range_invalid` / `exclusive_end_point`. `clauses_match` and
    `any_set_matches` have no direct public replacement; implement the
    aggregation at the call site.
  - Migration: replace calls with the new API listed above. This removal was
    announced in `draft22-v0.8.0`; the wrappers were kept through
    `draft22-v0.9.0` and removed in this release. The internal `*_impl`
    helpers remain.
- **`SessionConfig` gained `max_datagram_token_tracks`**
  - Affected package: `session`.
  - Old API: exhaustive `SessionConfig` struct literals that listed every
    field. New API: `SessionConfig` has an additional
    `max_datagram_token_tracks : UInt64` field (default 256, `0` is unlimited).
  - Migration: add `max_datagram_token_tracks: 256UL` to exhaustive literals,
    or build the value with `..SessionConfig::default()` and override only the
    fields you need.
- **`FetchNotice::PeerFetchRequestedNotice` carries `PeerFetchBounds`**
  - Affected packages: `session`, `driver`, `relay_core`, `replay`,
    `cmd/track_probe`.
  - Old API: `PeerFetchRequestedNotice(InboundRequest, TrackName,
    FetchLocation, FetchLocation, Array[MessageParameter])`.
  - New API: `PeerFetchRequestedNotice(InboundRequest, TrackName,
    PeerFetchBounds, Array[MessageParameter])`, where
    `PeerFetchBounds::Resolved(start, end)` carries the `[start, end)` bounds
    fixed when the FETCH arrived and `PeerFetchBounds::Unresolved` means the
    session has no local publisher for the track, so the application resolves a
    relative `LOCATION_FILTER` from its own state. `PeerFetchBounds` is
    `#non_exhaustive`.
  - Migration: match `PeerFetchBounds::{Resolved, Unresolved}` (plus
    `PeerFetchBounds::..` for the non-exhaustive enum); use `Resolved` bounds
    directly and resolve `Unresolved` from the notice's `parameters` and your
    own largest location.

### Features

- **Client application helpers (`app` and `replay`)**
  - Affected packages: `app` (new), `replay` (new), `session`, `driver`.
  - `session` adds `fill_latest_parameters(previous_groups)` and
    `Session::subscribe_latest_effects` / `update_subscription_latest_effects`
    (exposed as `SessionOperations::subscribe_latest` /
    `update_subscription_latest`) that merge the latest-fill `FILL_PARAMETERS`
    into a request and replace a caller-supplied value. It also adds
    `Session::goaway_received()`, `Session::goaway_deadline_ms()`,
    `Session::datagram_track(token)`, `Session::track_request_pending(request_id)`,
    and `Session::abort_fetch_effects(request_id, error_code)` (exposed as
    `SessionOperations::abort_fetch`). `SessionOperations` forwards the new
    queries. See `docs/architecture.md` for the session contracts.
  - New `app` package: `SubscriptionQueue` queues `SUBSCRIBE` and
    `REQUEST_UPDATE` requests and issues them while the driver accepts work.
    See `src/app/README.md` for the queue contract.
  - New `replay` package: `TrackHistory` is a bounded in-memory object history
    and `ReplayResponder` answers peer `SUBSCRIBE`, subscription updates,
    `FETCH`, and fill fetch requests from it. See `src/replay/README.md` for
    the responder contract.

### Fixes

- **Early Object Datagrams and Object Streams are buffered until the Track Alias is established**
  - Affected package: `session`.
  - Object Datagrams received for an unknown Track Alias, or for a request
    pending acceptance, are now held up to `max_early_datagram_count` and
    `max_early_datagram_bytes` and delivered in arrival order after the local
    `SUBSCRIBE_OK` or inbound PUBLISH `accept_publication` establishes the
    subscription. Previously they were dropped for unknown aliases.
  - Inbound Object Streams whose Subgroup header carries an unknown alias or
    belongs to a request pending acceptance are held up to
    `max_early_object_streams` instead of being rejected with `UnknownRequest`
    / `StopReceiving`. Held streams are processed and their Object notices are
    emitted in order after the alias is established. Exceeding the bound or
    setting it to `0` rejects the incoming stream with `StopReceiving`: this is
    unchanged for unknown aliases and now also applies to a known alias whose
    request is pending acceptance.
  - Held data counts toward the session receive-buffer budget (each held
    Datagram also charges the fixed 64-byte metadata entry cost). Buffered data
    is cleared on request rejection, cancellation, removal, request-stream FIN
    termination, and alias release at the time of cleanup. Rejecting or
    cancelling a pending local subscription also clears unclaimed early data
    buffered before that rejection or cancellation so it is not delivered to a
    later request that reuses the same Track Alias. Data arriving for a
    released alias after cleanup may still be buffered as early data for a
    future request that reuses that alias.
- **Fill fetch inherits subscription parameters**
  - Affected package: `session`.
  - `register_fill_fetch` now stores the subscription parameters merged with
    the inner `FILL_PARAMETERS` (inner values override). Fill fetches therefore
    inherit `GROUP_ORDER`, range filters, and other subscription parameters as
    Draft 22 §3.4 requires; previously only the inner fill parameters were
    stored.
- **Peer FETCH relative location filters**
  - Affected packages: `session`, `relay_core`.
  - A peer standalone `FETCH` with `LocationFilter::RelativeStart(n)` now
    resolves its start against the publisher's largest published location
    (`largest_group + 1 - n`) and ends at the largest published object.
    Relative filters whose resolved start is past the largest published object
    (including `NextObject` and `RelativeStart(0)` for ordinary groups) are
    rejected with `INVALID_RANGE` instead of being treated as the whole track.
    When the session has no local publisher for the track, relative filters
    are reported as `PeerFetchBounds::Unresolved` so the application (for
    example `relay_core`) can resolve them.
  - `relay_core` keeps each connection's largest published location in sync
    with the track cache tail (including `SUBSCRIBE_TRACKS` outgoing publishes)
    and resolves `Unresolved` relative filters against the cache, including
    connections that only fetch. An empty but valid `FETCH` range is
    accepted with `FETCH_OK` and an empty stream, and a fill fetch response
    that exceeds the relay's response budget resets its FETCH data stream with
    `EXCESSIVE_LOAD` instead of sending an empty FIN.

## draft22-v0.9.0

### Features

- **Native relay WebTransport support**
  - Affected package: `relay`, `http3`, `transport`.
  - `RelayServer::listen_tls` (and the deprecated `RelayServer::listen` wrapper) / `moq_relay` now offer both the raw QUIC ALPN
    (`moqt-22`) and HTTP/3 (`h3`) on the same UDP port. Connections that
    negotiate `h3` terminate HTTP/3 and WebTransport over HTTP/3 draft-02 in
    the new `http3` package and start a Draft 22 MoQ session after the
    extended CONNECT request selects the `moqt-22` subprotocol.
  - `transport.Server::listen_tls` gained `webtransport~ : Bool = false` (the deprecated `Server::listen` wrapper forwards it); existing
    callers keep raw QUIC only.

- **Native TLS trust, certificate sources, and fingerprint endpoint**
  - Affected packages: `transport`, `relay`, `cmd/moq_relay`, `cmd/track_probe`,
    `cmd/setup_probe`, `examples/native`.
  - `transport.Trust` selects client verification: `System`,
    `Roots(TrustRoots { paths, system })`, `Fingerprints(TrustFingerprints {
    sha256 })`, or `Insecure`. `Connection::connect_with_trust` takes
    `trust~ : Trust = System`; `NativeClient::open` gained a matching `trust~`
    argument. Empty root lists/fingerprint lists, non-32-byte pins, conflicting
    `--insecure` plus trust material, and pins combined with roots are
    rejected. CLI option validation errors exit with status 2 and a formatted
    message.
  - `Trust::Roots` with `system = false` excludes OpenSSL's default verify
    paths during MsQuic credential loading by temporarily setting
    `SSL_CERT_FILE=/dev/null` and `SSL_CERT_DIR=/nonexistent`, restoring prior
    values afterward. Client and server credential loads are serialized by a
    native mutex. Do not use `system = false` in a process where other threads
    or libraries concurrently load OpenSSL's default trust store. Environment
    save/set/restore failures fail the connection. `system = true` keeps the
    defaults and adds the configured PEM files through MsQuic's OpenSSL
    `CaCertificateFile`; it delegates to OpenSSL's default paths without
    validating whether they exist or load. Custom roots are supported only on
    Linux with the MsQuic OpenSSL backend; other platforms fail closed with an
    unsupported error. Fingerprint pins are checked in
    MoonBit from the portable leaf DER event and reported back through
    `QUIC_PARAM_CONN_PEER_CERTIFICATE_VALID`; an empty DER event fails the
    handshake.
  - `transport.ServerTls` selects listener credentials: `Files` or
    `Generate`. `Server::listen_tls` and `RelayServer::listen_tls` accept it.
    `Files` reads the certificate once, serves a private temporary copy of the
    same bytes, and computes `/certificate.sha256` from those bytes. `Generate`
    creates an ECDSA P-256 self-signed certificate with SAN DNS/IP entries, a
    fixed `moq-mbt` CN, BasicConstraints CA:FALSE, KeyUsage digitalSignature,
    valid from one day before startup for 14 days (GeneralizedTime from 2050),
    using a random non-zero 16-byte serial; temporary PEM files are removed
    after MsQuic loads them. The served leaf SHA-256 is available from
    `Server::certificate_sha256` / `RelayServer::certificate_sha256`.
  - `moq_relay` now accepts `--listen-tls-cert=PATH`,
    `--listen-tls-key=PATH`, and `--listen-tls-generate=HOST[,HOST...]`
    (positional `CERT KEY` remains a compatible alias), requires exactly one
    TLS source, and accepts `--web-http-listen=HOST:PORT`. Invalid TLS sources
    and hosts are rejected during CLI parsing with exit status 2. The plain
    HTTP/1.1 listener serves the leaf DER SHA-256 as lowercase hex at
    `GET /certificate.sha256` for both `Files` and `Generate`.
  - `track_probe`, `setup_probe`, and `examples/native` accept
    `--tls-root=PATH` (repeatable), `--tls-fingerprint=HEX` (repeatable),
    and `--tls-system-roots=true|false` (only together with `--tls-root`).
    For the normal `track_probe` subcommands, `setup_probe`, and
    `examples/native`, `--insecure` remains an alias for
    `--tls-disable-verify`; the interop client accepts `--tls-disable-verify`
    and `TLS_DISABLE_VERIFY` but not `--insecure`. The interop client also
    reads `TLS_ROOT`, `TLS_FINGERPRINT`, and `TLS_SYSTEM_ROOTS`.
  - Hot reload of TLS files is not supported by the MsQuic backend. The
    portable-certificate event layout relies on the MsQuic OpenSSL backend;
    Schannel's credential and certificate ABI is not targeted. Custom roots
    additionally require Linux and fail closed elsewhere.

### Deprecations

- **Old native connection and listener APIs**
  - Affected packages: `transport`, `relay`.
  - Old APIs: `Connection::connect(host, port, insecure~=...)`,
    `Server::listen(cert, key, bind_host, port, ...)`, and
    `RelayServer::listen(cert, key, bind_host, port, ...)`.
  - New APIs: `Connection::connect_with_trust(host, port, trust~=...)`,
    `Server::listen_tls(ServerTls::files(cert, key) | ServerTls::generate(hosts),
    ...)`, and `RelayServer::listen_tls(tls, ...)`.
  - Migration: pass `trust=Trust::Insecure` instead of `insecure=true`, or
    `trust=Trust::System` for the default; wrap certificate paths in
    `ServerTls::files(cert, key)` (or `@transport.ServerTls::files` from
    `relay`). The deprecated wrappers remain for at least one minor release
    and will be removed in a later release.

### Breaking changes

- **`track_probe` trust parameter on exported runner helpers**
  - Affected package: `cmd/track_probe`.
  - Old API: `run_fetch`, `run_late_join`, `run_lifecycle`, and `run_namespace`
    took `insecure : Bool` as their last argument.
  - New API: the same helpers take `@transport.Trust` as their last argument.
  - Migration: pass `@transport.Trust::System` for the previous `false` value
    and `@transport.Trust::Insecure` for the previous `true` value. The
    executable's `--insecure` flag remains a compatible CLI alias; these
    helpers are package implementation surface for the probe executable rather
    than a stable library API.

- **Removed `moq_core.next_object_fill_range`**
  - Affected package: `moq_core`.
  - Old API: `pub fn next_object_fill_range(FetchPoint?) -> FetchRangeWindow?`.
  - New API: none.
  - Migration: callers should replace calls with `None`; the `NextObject`
    fetch filter still resolves to an empty fill range.

## draft22-v0.8.0

This release completes the design-review fixes. It contains breaking API
changes; update callers against the migration notes below. The implementation
version reported in `MOQT_IMPLEMENTATION` is kept in sync with `moon.mod` by
`scripts/check-version-sync.sh`.

### Breaking changes

- **Public enum evolution (`#non_exhaustive`)**
  - Public enums that protocol revisions or new session states can extend now
    carry `#non_exhaustive`: `protocol` (`Version`, `ControlMessage`,
    `ParameterValue`, `OptionValue`, `LocationFilter`, `CodecError`,
    `CodecErrorClass`, `SubgroupIdMode`, `ObjectStatus`, `FetchGroupOrder`,
    `FetchRangeKind`, `FetchDataFrame`, `ReceivedDatagram`,
    `RequestOkContext`, `ControlStreamContext`), `session` (all public notice,
    event, action, state, error, and role enums), `driver`
    (`TransportAcceptance`, `TransportOpenOutcome`, `TransportWriteOutcome`,
    `SessionDriverFailureReason`, `SessionDriverOverflowPolicy`,
    `DriverDispatchResult`, `DriverReceiveResult`), `transport` (`Event`,
    `StreamDirection`, `DatagramSendState`, `ExecutionProfile`), `js_adapter`
    (browser-facing enums), `relay_core` (`RelayFailure`,
    `RelayLinkOverflowPolicy`), and `lifecycle` (`RequestLifetimeEvent`,
    `ObjectWriteError`).
  - Migration: in downstream packages, add one fallback arm of the form
    `EnumName::.. => ...` (or `@package.EnumName::.. => ...`) after matching the
    known variants. MoonBit requires this arm for `#non_exhaustive` enums;
    a plain `_` arm produces an `unused_pattern` warning. Matches inside the
    defining package are unchanged. `protocol.DecodeResult` and
    `driver.SessionOperationError` intentionally stay exhaustive because their
    complete value set is part of the result-classification contract.
  - `SessionNotice` families still carry `@protocol` message and parameter
    types directly. Wrapping all of them is out of scope; compatibility is
    covered by the non-exhaustive attribute above and documented in
    `docs/architecture.md`.

- **Session construction and errors**
  - `Session::new(role, version, setup, ...)` now returns
    `Result[Session, SessionError]`.
  - `ClientHandshake::new` and `ServerHandshake::new` now return
    `Result[..., HandshakeError]`.
  - `SessionError::Decode(CodecError)` was added for received protocol decode
    failures.
  - A request-stream decode failure now closes the session with
    `PROTOCOL_VIOLATION` (close code 3) regardless of the request route. The
    previous behavior cancelled the request or stopped the stream; any caller
    that relied on a decode failure being scoped to one request must treat the
    session as closed. `UnexpectedMessage` keeps its route-dependent handling.
  - `ClockNotInitialized` is a uniform contract across `Session` and
    `SessionDriver`. A raw `Session` rejects an event atomically with
    `Err(ClockNotInitialized)` when no `Clock` has been received and keeps the
    received frame buffered; a later `Clock` event re-processes it. The driver
    treats `ClockNotInitialized` as non-terminal and resumes on `tick` / `pump`
    after a clock is installed. `SessionDriver::new` starts without a clock and
    the native / browser facades install a monotonic clock by default.
  - Namespace accept / update / publish requests now validate and commit
    atomically: a failed validation or budget check leaves namespace,
    publisher, and link state unchanged and returns the error.
  - `SessionError::close_code()` was replaced by
    `SessionError::protocol_close_code() -> UInt64?`. Only peer protocol
    violations carry a close code (handshake failures, decode failures, track
    protocol violations, invalid/duplicate request IDs, `BufferLimitExceeded`,
    and `AliasInUse`). Local API misuse, request-state rejections, encoding
    failures, and stream-scoped failures return `None`; `SessionDriver` closes
    those with internal error code 1.
  - `Session::is_closed()`, `Session::pending_notice_count()`, and
    `Session::take_notices_while(fits)` were added.
  - Documentation only (no behavior change): `Session::receive` now documents
    that it returns actions only and leaves notices queued for
    `take_notices`; `take_notices` documents that raw sessions must drain it
    after operations while `SessionDriver` and facades drain automatically, and
    that `receive_with_notices` does not drain earlier notices. The shared SETUP receive
    validation now lives in `session/setup_handshake.mbt`, and the default
    handshake buffer limit is 1 MiB, matching
    `SessionConfig::control_stream_buffer_limit`.
  - `SessionConfig` gained `max_peer_update_ids` (1024),
    `max_pending_peer_updates` (16), `max_active_namespaces` (1024), and the
    aggregate `max_session_buffered_bytes` budget (64 MiB). Every retained
    request record (active as well as completed) is charged 64 bytes, and
    received-chunk retention is charged too. Zero means unlimited for the first
    three and zero capacity for the aggregate byte budget.
  - `TrackSessionError` no longer has `InvalidControlMessage`,
    `TrackMismatch`, `DuplicateSubscription`, `InvalidRequestId`, or
    `BufferLimitExceeded`. Migrate: `Track(InvalidControlMessage)` ->
    `Decode(CodecError)` (control-frame decode failures now surface as
    `SessionError::Decode`), `Track(BufferLimitExceeded)` ->
    `SessionError::BufferLimitExceeded`, and `Track(InvalidRequestId)` ->
    `SessionError::InvalidRequestId`. `TrackMismatch` and
    `DuplicateSubscription` are no longer produced; use
    `UnexpectedMessage` / `DuplicateRequestId` / `AliasInUse` where the
    corresponding error remains, and remove stale match arms.
    `TrackSessionError` and `SessionError` are `#non_exhaustive`, so external
    matches need the `..` fallback arm (`session` package).
  - `Version` and its `Draft22` constructor moved from `session` to `protocol`
    (`src/protocol/version.mbt`). `@session.Version` remains a type re-export
    in `session`, but `@session.Draft22` no longer resolves. Migrate to
    `@protocol.Version` and `@protocol.Draft22` (or unqualified `Draft22` when
    `protocol` is imported); `protocol` now owns the version, ALPN, and
    implementation-name helpers (`protocol`, `session` packages).

- **Session driver**
  - `SessionDriverConfig` gained `pending_overflow : SessionDriverOverflowPolicy`
    (default `Backpressure`; `FailSession` preserves the old terminal failure
    behavior).
  - `SessionDriverConfig` gained `max_deferred_actions : Int32` (default 4096)
    and `max_deferred_bytes : Int64` (default 64 MiB). They bound the ordered
    staging queue used for session actions that do not fit the pending queue
    while the driver is backpressured. Zero or a negative value disables
    staging (a negative value is treated as zero): any positive-cost action
    still waiting after the pending queue is filled terminates the driver with
    `PendingOverflow`; exceeding either staging limit also terminates with
    `PendingOverflow`. A negative value now behaves exactly like zero instead
    of failing every staged action. These are public
    struct fields, so struct-literal constructions must add them or spread
    `SessionDriverConfig::default()`:
    `{ ..SessionDriverConfig::default(), max_deferred_actions: n }`
    (`driver` package).
  - `SessionDriver::receive` now returns `DriverReceiveResult`
    (`Accepted | Backpressure | Closed | DriverFailed`). `Backpressure` reports
    input-side backpressure: session notices are waiting for notice capacity.
  - Backpressure is split into output and input conditions.
    `SessionDriver::backpressured()` and
    `SessionOperations::backpressured()` remain the output-side gate (deferred
    actions or unreturned session notices) for stopping new operations and
    gating relay target/FETCH emission. The new
    `SessionDriver::input_backpressured()` is the input-side gate (session
    notices waiting for capacity) that stops transport-event delivery.
    Output-side staging alone does not stop event processing, so completion
    events still release in-flight sends while output is staged; previously a
    backpressured driver stopped reading transport events and could stall
    forever when the head of the transport FIFO was a session event.
    `take_notices` / `pop_notice` pump queued events after notice capacity is
    freed. `SessionDriver::is_closed()`,
    `SessionOperations::failed()`, and `SessionOperations::is_closed()` were
    added.
  - The driver now owns one effective monotonic clock (`DriverClock`), depends
    on `protocol` measurement for notice costs, and is split into
    `clock.mbt`, `notice_cost.mbt`, and `pending_queue.mbt`.
  - `SessionDriver::pump` no longer spins when a driver holds both pending
    actions and queued session events; with input backpressure the event stays
    retained and `receive` reports `Backpressure` until the caller drains
    notices.
  - `Session::new` and handshake buffer limits are configurable; see above.

- **Native transport**
  - `Connection::connect` and `Server::listen` gained `version~ : Version`
    (default `Draft22`); `Connection` records the offered version and exposes
    `offered_version()` and `negotiated_version()` (mapped from the negotiated
    ALPN through `protocol.version_from_alpn_bytes`). `relay_session` gained
    `version~ : Version` (default `Draft22`). The relay adapter selects the
    session version from the negotiated ALPN when it is available at accept,
    otherwise from the version the listener offered, and verifies the
    negotiated ALPN against that version when `Connected` arrives; an
    unsupported negotiated ALPN closes the connection without creating a
    session.
  - `NativeClient` was added as the minimal blocking native facade
    (`NativeClient::open`, `from_connection`, `operations`, `next_notice`,
    `next_opened_stream`, `take_notices`, `take_opened_streams`,
    `next_deadline_ms`, `tick`, `backpressured`, `is_closed`, `close`,
    `version`). It waits for `Connected`, selects the session version from the
    negotiated ALPN, starts the driver, and waits for `HandshakeComplete`, so
    applications do not need to write a transport-event/backpressure loop.
    `NativeConnectionOps` abstracts the connection for facade tests. While
    the driver has input-side backpressure, `next_notice` /
    `next_opened_stream` drain notices and opened streams and `pump` the driver
    but do not read transport events; the timeout variants return `Ok(None)`.
    Output-side backpressure alone does not stop event reading, so completion
    events can release in-flight sends. `NativeClient::input_backpressured()`
    was added alongside `backpressured()`.
  - `TransportConfig` was added and is passed as `config~` to
    `Connection::connect` and `Server::listen`. It includes queue, stream,
    timeout, execution-profile, and close settings (`close_timeout_ms`).
  - `ConnectionOps` was added as the mockable primitive boundary;
    `QuicSessionTransport[T : ConnectionOps]`,
    `QuicSessionPump[T : ConnectionOps]`, and
    `QuicSessionDriver[T : ConnectionOps]` replace the previous concrete
    driver. `QuicSessionDriver` owns a `QuicSessionPump` and exposes only the
    application-facing API. `QuicSessionDriver::new` and
    `QuicSessionPump::new` accept `driver_config~` and `clock~`.
  - `Event` stream identifiers are `@session.StreamId` and datagram send
    identifiers are `DatagramSendId`. `Event::StreamDropped` replaces implicit
    drops, and `Event::AllocationFailed` replaces the old queue-overflow
    signal. `DatagramSendStateChanged` carries a `DatagramSendId`.
    `Connection::send_datagram` now returns `DatagramSendId` (previously raw
    `Int64`); convert with `DatagramSendId::to_int64()` when a raw ID is still
    needed.
  - `QuicSessionDriver::handle_transport_event` now returns
    `DriverReceiveResult` (`Accepted | Backpressure | Closed | DriverFailed`;
    previously `Unit`), and the plumbing `committed(stream)` method moved from
    `QuicSessionDriver` to `QuicSessionPump`. Migration: match the returned
    result to stop feeding events on `Backpressure`/terminal states (or use
    `deliver_transport_event`), and call `pump.committed(stream)` through
    `QuicSessionPump` when reporting committed stream data (`transport`
    package). `QuicSessionPump::handle_transport_event` exposes the same
    typed event translation, and both facades gained
    `input_backpressured()`.
  - `Connection::begin_close()` / `poll_close(now_ms, timeout_ms)` provide a
    two-stage non-blocking shutdown: after the first `close_timeout_ms`, the
    connection requests a silent shutdown and waits one more `close_timeout_ms`
    for `SHUTDOWN_COMPLETE`. If it never arrives, the handle is closed without
    touching stream handles and the MsQuic context is intentionally leaked
    because callbacks may still reference it. `Connection::close()` uses the
    same two stages, so a stalled close waits at most twice
    `TransportConfig::close_timeout_ms` (documentation now matches the
    implementation; the behavior is unchanged).
  - `Connection::peek_event(timeout_ms)` was added so an adapter can inspect the
    next event kind before consuming it; `next_event` returns a peeked event.
    Releasing or abandoning a connection during close discards a peeked event,
    so neither `next_event` nor `peek_event` returns stale events after close.
  - `Connection::peek_event` remains public, but the relay adapter no longer
    selects completion-only events with it; see the relay notes below.
  - `msquic.c` no longer owns operational policy; timeouts, queue limits,
    buffering, execution profile, datagram receive, and shutdown code are
    passed from MoonBit. Listen errors carry numeric statuses and MoonBit
    formats user-facing messages. Stream-close event-queue purge now receives a
    bit mask of stream-owned event types computed in MoonBit; the C stub only
    applies that mask to its queue.
  - The relay adapter uses `QuicSessionPump`. It stops reading transport
    events only while the driver reports input-side backpressure
    (`input_backpressured()`); the relay cycle drains driver notices every
    pass, clearing that condition. Output-side backpressure (staged actions)
    no longer stops event reading, so session events and completion events are
    consumed in FIFO order and a session event at the head cannot block
    completions behind it. The completion-only event selection and
    `peek_event`-based relay filter were removed.
  - Terminal transport events still close the relay connection when
    `handle_transport_event` returns `Backpressure`: the adapter now treats any
    terminal event or terminal driver result as `transport_closed` regardless
    of the backpressure result.

- **Relay**
  - `RelayCore::connected(id, capability)` now takes
    `@transport.DatagramSendCapability?` instead of `(Bool, Int32)?`. Migration:
    pass `Some(DatagramSendCapability::{ enabled, max_length })` or `None`
    (`relay_core` package). `relay_session(config~, version~)` now returns
    `Result[Session, SessionError]` (previously `Result[Session, CodecError]`);
    match `SessionError` (including `Handshake(...)`) instead of a codec error
    (`relay_core` package).
  - `RelayConfig` gained `max_cache_bytes_total` (256 MiB),
    `max_buffered_bytes_total` (256 MiB), `max_link_queued_bytes` (4 MiB),
    `max_buffered_bytes_per_connection` (64 MiB; 0 allows no relay send
    buffering on that connection),
    `max_fetch_response_bytes` (64 MiB per connection; 0 allows no queued
    peer-FETCH response data),
    `link_overflow_policy` (`DropFrames` by default; `AbortTarget` retires the
    target), `max_filter_ranges` (64), `goaway_timeout_ms` (5000),
    `publish_done_retry_ms` (10), `publish_done_retry_max_ms` (1000), and
    `session_config` / `driver_config` / `transport_config`. `RelayConfig` is a
    public struct with public fields; construct it as
    `{ ..RelayConfig::default(), max_fetch_response_bytes: n }` so new fields do
    not break callers (`relay_core` and `relay` packages).
  - Peer `FETCH` responses (standalone `FETCH` and fill fetch) are queued in a
    bounded per-connection queue and are drained only while
    `SessionOperations::backpressured()` is false. A standalone `FETCH` whose
    response would exceed `max_fetch_response_bytes` is rejected with
    `EXCESSIVE_LOAD`; a fill response that does not fit is finished early
    (FIN) instead of being queued. The queue resumes from the relay cycle.
  - `RelayCore::drain()` now cleans up connections whose session has not
    started (GOAWAY cannot be sent) immediately, and `connected()` after drain
    schedules cleanup instead of starting the session. Previously an unstarted
    connection could remain forever and keep `RelayServer::run` blocked.
  - `RelayCore::next_deadline_ms()` no longer returns the current time merely
    because a driver is backpressured; only queued cleanup, closing
    connections, and drain completion do. The relay adapter waits for transport
    activity or a driver deadline instead of spinning.
  - `RelayServer::poll` and `run` keep polling `closing_connections` after the
    relay core closes and close the listener only once every pending shutdown
    completes; previously a close begun on the drain-completion cycle could be
    abandoned when `run` returned.
  - The relay adapter exposes no new public behavior through
    `RelayConnectionPort`; `max_fetch_response_bytes` is also available on the
    `moq_relay` CLI as `--max-fetch-response-bytes`.
  - Added `RelayLinkOverflowPolicy`, `RelayStats`, `RelayFailure`,
    `RelayCore::drain()`, `draining()`, `stats()`, `take_failures()`,
    `RelayServer::drain()`, and `RelayServer::draining()`.
  - `RelayCore` now tracks closing connections; the native adapter uses
    `Connection::begin_close` / `poll_close`, and `RelayServer` keeps pending
    closes in `closing_connections`. `Connection` shutdown waits up to two
    `close_timeout_ms` stages (normal then forced); `RelayServer::close()` is
    bounded by both stages. Cache replacement of an existing
    `(group_id, object_id)` now checks aggregate budget against the size
    increase (zero for a smaller replacement); a replacement that would exceed
    `max_cache_bytes_total` is rejected without removing the old Object, and
    `cache.tail` still advances.
  - Added `RelayConnectionDriver` and
    `RelayConnectionPort::from_driver(driver~)` so adapters build a port from
    one typed `SessionDriver` / `QuicSessionPump` handle; the old
    `RelayConnectionPort::new` callback constructor remains.
  - `RelayServer`'s event loop moved to a generic `RelayEngine[C]` with
    `RelayConnectionOps` and listener callbacks, so `cycle`/`poll` run against
    fake listeners and connections in white-box tests. The per-connection send
    buffer budget aggregates opened link queues, pending-open target buffers,
    and relayed upstream FETCH job buffers; pending-open and FETCH overflow
    always abort the target/job, and `link_overflow_policy` applies only to
    opened Object-stream send queues.
  - `RelayCore` split from `tracks.mbt` into `publication.mbt`,
    `subscription.mbt`, `target.mbt`, `notices.mbt`, `cache.mbt`, and
    `tracks.mbt` without behavior changes.
  - `TrackCache` is created with explicit limits (`TrackCache::with_limits`)
    and duplicate default constants were removed. `relay_session(config~)` uses
    the shared configuration, and the internal `relay_setup(config)` honors
    `max_filter_ranges`.
  - `PUBLISH_DONE` retries are event-driven with exponential backoff, and
    notices from a failed driver are discarded before cleanup. Failed drivers
    and unexpected session errors are observable through `RelayStats` and
    `RelayFailure`.
  - `src/cmd/moq_relay` exposes the new limits and timeouts as CLI flags,
    including `--max-buffered-bytes-per-connection`,
    `--max-session-buffered-bytes`, and
    `--pending-overflow=backpressure|fail-session`; other `session_config` /
    `driver_config` fields are set through `RelayConfig`.

- **Browser / JavaScript adapter**
  - `WebTransportConnection` now records the negotiated subprotocol version
    when its `ready` promise resolves (`negotiated_version()`) and exposes the
    offered version (`offered_version()`). `WebTransportSessionDriver::from_setup`
    uses the negotiated version when resolved and the offered version before
    `ready`; an unsupported subprotocol still rejects `ready` with
    `ProtocolError` and leaves `negotiated_version()` as `None`.
  - `WebTransportConnection`, `WebTransportSessionDriver`, and `BrowserClient`
    are opaque public types; internal JS handles are not exposed as fields.
    The previously readable `BrowserClient::connection` and
    `BrowserClient::driver` fields were removed, as was
    `WebTransportSessionDriver::connection`. Migration: use the facade methods
    (`operations()`, `next_notice()`, `next_opened_stream()`, `start()`,
    `close()`, `closed()`, `stream_statistics()`, `backpressured()`,
    `is_closed()`, and the new `negotiated_version()`, `offered_version()`,
    `was_closed_locally()`, and `receiving_paused()`).
    `BrowserClient::negotiated_version()`, `offered_version()`,
    `was_closed_locally()`, and `receiving_paused()` were added for state that
    was previously reached through `BrowserClient::connection`; the same
    read-only methods were added to `WebTransportSessionDriver`. Low-level
    WebTransport operations remain available on a `WebTransportConnection`
    obtained directly from `WebTransportConnection::connect`, but not through
    the facades.
  - `WebTransportError` gained URL admission, API availability, and
    connection-setup variants. It is an exhaustive `suberror` (not
    `#non_exhaustive`): the old variants `InvalidCloseCode(Int64)` and
    `CloseReasonTooLong(Int32)` remain, and the new variants are
    `InvalidUrl(String)`, `UnsupportedScheme(String)`, `MissingHost(String)`,
    `UrlHasCredentials(String)`, `UrlHasFragment(String)`, `ApiUnavailable`,
    and `ConnectionFailed(String)`. Exhaustive matches must add arms for the
    new variants (or a fallback arm). `WebTransportConnection::connect` now
    returns `Result[WebTransportConnection, WebTransportError]` instead of
    raising/returning a bare string message; use `message()` / `Show` on the
    error.
  - `WebTransportSessionDriver::from_setup` now returns
    `Result[WebTransportSessionDriver, @session.SessionError]` (previously
    `Result[WebTransportSessionDriver, @protocol.CodecError]`), accepts
    `driver_config~`, and selects the session version from the negotiated
    subprotocol when available. Migration: handle
    `Err(error : @session.SessionError)` and render it with `message()` /
    `Show` (for example `error.protocol_close_code()` remains available).
  - `BrowserClientError` changed from `Connection(String)` /
    `InvalidSetup(@protocol.CodecError)` to `Connection(WebTransportError)` /
    `InvalidSetup(@session.SessionError)`, and `BrowserClient::connect` accepts
    `driver_config~`. Migration: match `BrowserClientError::Connection(error)`
    and render `error.message()`, or match `InvalidSetup(error :
    @session.SessionError)`; use the wrapped error type for structured
    handling instead of the old string / codec-error payloads.
  - Backpressure pauses and resumes stream/datagram reading without losing
    events. URL validation and `moqt:` to `https:` translation moved into
    MoonBit; the JavaScript FFI only parses URLs and returns statuses.
  - `src/js_adapter/pkg.generated.mbti` and
    `src/cmd/web_interop_probe/pkg.generated.mbti` are now committed; CI checks
    JS-only interfaces against `moon check --target js` output.
  - `Setup::for_webtransport` moved out of `protocol` to `js_adapter` as
    `setup_for_webtransport(setup)`; use
    `@js_adapter.setup_for_webtransport(setup)`.

- **Protocol, core, and build**
  - `protocol` gained `measure.mbt` (encoded-size measurement),
    `version.mbt` (`Version::Draft22`, `alpn_for`, `alpn_bytes_for`,
    `version_from_alpn`, `version_from_alpn_bytes`,
    `implementation_version`, `implementation_name`,
    `implementation_name_bytes`), and SETUP option constants. The version,
    ALPN, and implementation name have a single source; keep
    `implementation_version` in sync with `moon.mod`. Tests derive the
    implementation names from `protocol`, so a version bump only updates
    `moon.mod` and `protocol/version.mbt`.
  - `moq_core`'s public API was narrowed; shared helpers such as
    `min_deadline`, `hex_encode`, and `sorted_int64s` were added, and duplicate
    helpers were consolidated. The previous public helpers
    `filter_property_type_even`, `filter_span_end_before_start`,
    `filter_priority_span_invalid`, `filter_clause_spans_invalid`,
    `filter_clause_local_invalid`, `filter_clause_same_key`,
    `filter_clauses_have_any_invalid`, `filter_clauses_have_duplicate`,
    `filter_span_match`, `property_values_match_spans`, `clauses_match`,
    `any_set_matches`, `next_object_point`, `fetch_location_before`, and
    `fetch_location_after_start` are kept as `#deprecated` wrappers in
    `moq_core/deprecated.mbt` for one minor release and will be removed in the
    minor release after this one. Migration: filter validation →
    `range_filters_invalid_spec`; matching → `value_in_filter_spans` /
    `optional_value_in_filter_spans`; fetch-range →
    `fetch_location_in_range` / `fetch_location_not_after` /
    `exclusive_end_point`. `clauses_match` and `any_set_matches` are boolean
    aggregation helpers with no direct public replacement; implement the
    aggregation at the call site.
  - `protocol` depends on `moq_core` / `vi64`; `driver` depends on `protocol`;
    `relay_core` depends on `transport` for `DatagramSendCapability`.
  - Added `src/interop_fixture` for the deterministic payloads, properties, and
    datagram payloads shared by the native and browser probes.
  - Added `src/examples/native` (compile-checked native publish/subscribe
    example, now built on `NativeClient`), `test_support` fake-clock / session
    / driver helpers, and `scripts/check-interfaces.sh` /
    `scripts/check-version-sync.sh` in CI.
  - `track_probe` and `setup_probe` now wait for the QUIC handshake and select
    their client session version from the negotiated ALPN instead of always
    using `Draft22`; an unsupported ALPN is an explicit failure.
  - The relay test suite gained a deterministic fan-out regression test for
    `PUBLISH_DONE` arriving before late Object stream data, asserting that each
    subscriber receives `stream_count` matching the forwarded streams.

### Deprecations

The following APIs are deprecated in this release and will be removed in the
next minor release:

- `moq_core` — the 15 wrappers listed above (`filter_*`, `clauses_match`,
  `any_set_matches`, `next_object_point`, `fetch_location_before`,
  `fetch_location_after_start`). Use the replacements listed there. Keeping the
  wrappers gives downstream callers one minor release to migrate; see
  `src/moq_core/deprecated.mbt`.

Other old entry points covered by the breaking changes above were replaced
rather than silently retained. Future deprecations are kept in a per-package
`deprecated.mbt` and announced in this file before removal; see `AGENTS.md`.
