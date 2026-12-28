///|
fn read_i32_le(bytes : Bytes, offset : Int32) -> Int32 {
  let b0 = bytes[offset].to_int()
  let b1 = bytes[offset + 1].to_int()
  let b2 = bytes[offset + 2].to_int()
  let b3 = bytes[offset + 3].to_int()
  b0 | (b1 << 8) | (b2 << 16) | (b3 << 24)
}

///|
priv enum StreamOrigin {
  Local
  Peer
}

///|
priv enum StreamEventAction {
  Closed(StreamOrigin?)
  Started(StreamDirection)
  Dropped
}

///|
priv enum CloseDecision {
  Wait
  RequestForceShutdown
  Release
  Abandon
}

///|
fn decide_close_step(
  shutdown_complete : Bool,
  force_requested : Bool,
  elapsed : UInt64,
  timeout_ms : UInt64,
  force_elapsed : UInt64,
) -> CloseDecision {
  if shutdown_complete {
    Release
  } else if !force_requested {
    if elapsed < timeout_ms {
      Wait
    } else {
      RequestForceShutdown
    }
  } else if force_elapsed < timeout_ms {
    Wait
  } else {
    Abandon
  }
}

///|
fn should_drain_close_events(
  shutdown_complete : Bool,
  event_queue_failed : Bool,
) -> Bool {
  !shutdown_complete && !event_queue_failed
}

///|
fn is_event_queue_failed_code(code : Int32) -> Bool {
  code == NativeEventCodes::new().event_queue_failed
}

///|
fn is_stream_lifecycle_event_code(event_type : Int32) -> Bool {
  let codes = NativeEventCodes::new()
  event_type == codes.stream_shutdown_complete ||
  event_type == codes.connection_peer_stream_started
}

///|
fn stream_direction_from_id(id : Int64) -> StreamDirection {
  // QUIC stream ID bit 1 marks a unidirectional stream (RFC 9000 §2.1).
  if (id & 0x2L) != 0L {
    Unidirectional
  } else {
    Bidirectional
  }
}

///|
fn peer_stream_within_limits(
  table_len : Int32,
  active_incoming : Int32,
  config : TransportConfig,
) -> Bool {
  table_len < config.max_local_streams &&
  active_incoming < config.max_active_incoming_streams
}

///|
fn decide_stream_event(
  event_type : Int32,
  id : Int64,
  origin : StreamOrigin?,
  table_len : Int32,
  active_incoming : Int32,
  config : TransportConfig,
) -> StreamEventAction? {
  let codes = NativeEventCodes::new()
  if event_type == codes.stream_shutdown_complete {
    Some(Closed(origin))
  } else if event_type == codes.connection_peer_stream_started {
    let direction = stream_direction_from_id(id)
    if peer_stream_within_limits(table_len, active_incoming, config) {
      Some(Started(direction))
    } else {
      Some(Dropped)
    }
  } else {
    None
  }
}

///|
fn validate_datagram_send(
  length : Int32,
  capability : DatagramSendCapability,
  pending_bytes : Int32,
  pending_sends : Int32,
  config : TransportConfig,
) -> Unit raise TransportError {
  if !capability.enabled {
    raise DatagramSendUnavailable
  }
  if length > capability.max_length {
    raise DatagramTooLarge(length, capability.max_length)
  }
  if length > config.max_queued_bytes - pending_bytes ||
    pending_sends >= config.max_datagram_sends {
    raise DatagramSendQueueFull
  }
}

///|
/// Map the native datagram send result fields to the transport error taxonomy.
fn datagram_send_result_error(
  status : Int32,
  allocation_failed : Bool,
) -> TransportError? {
  if allocation_failed {
    Some(DatagramSendAllocationFailed)
  } else if status != 0 {
    Some(DatagramSendFailed(status))
  } else {
    None
  }
}

///|
fn Connection::record_send_complete(self : Connection, stream : Int64) -> Unit {
  guard self.send_sizes.get(stream) is Some(queue) else { return }
  guard queue.pop_front() is Some(size) else { return }
  self.pending_send_bytes -= size
  self.pending_sends -= 1
  if queue.is_empty() {
    self.send_sizes.remove(stream)
  }
}

///|
fn Connection::record_datagram_send_state(
  self : Connection,
  id : Int64,
  state : DatagramSendState,
) -> Unit raise TransportError {
  if state.is_final() {
    match self.datagram_send_sizes.get(id) {
      Some(size) => {
        self.pending_datagram_bytes -= size
        self.pending_datagrams -= 1
        self.datagram_send_sizes.remove(id)
      }
      None => raise TransportError("unknown datagram send ID \{id}")
    }
  }
}

///|
/// Call `close` when finished; methods run on the calling thread.
struct Connection {
  mut raw : RawConnection?
  config : TransportConfig
  version : @protocol.Version
  mut closing : Bool
  mut close_started_ms : UInt64?
  mut force_shutdown_requested : Bool
  mut force_shutdown_ms : UInt64?
  mut event_queue_failed : Bool
  mut pending_event : Event?
  /// Negotiated ALPN carried by the native `Connected` event.
  mut negotiated_alpn : Bytes?
  /// Latest datagram capability reported by the native event stream.
  mut datagram_capability : DatagramSendCapability
  mut close_observers : Array[() -> Unit]
  streams : Map[Int64, RawStream]
  stream_origins : Map[Int64, StreamOrigin]
  mut active_incoming : Int32
  mut active_outgoing : Int32
  send_sizes : Map[Int64, @deque.Deque[Int32]]
  datagram_send_sizes : Map[Int64, Int32]
  mut next_datagram_id : Int64
  mut pending_sends : Int32
  mut pending_send_bytes : Int32
  mut pending_datagram_bytes : Int32
  mut pending_datagrams : Int32
  /// Leaf SHA-256 pins for a fingerprint-pinned client connection; empty for
  /// all other trust modes and for accepted server connections.
  fingerprint_pins : Array[Bytes]
}

///|
/// Start a QUIC connection offering the ALPN for `version`. Wait for
/// `Connected` before sending; the negotiated ALPN is available afterwards
/// through `negotiated_alpn` / `negotiated_version`.
///
/// `trust` selects the server-certificate verification policy. Validation
/// errors, including an unreadable trust file or a certificate that matches
/// no pin, are reported as `TransportError` before `Connected`.
pub fn Connection::connect_with_trust(
  host : String,
  port : Int32,
  trust~ : Trust = System,
  config~ : TransportConfig = TransportConfig::default(),
  version~ : @protocol.Version = Draft22,
) -> Connection raise TransportError {
  if port <= 0 ||
    port > 65535 ||
    host.is_empty() ||
    host.length() > 65535 ||
    host.contains("\u0000") {
    raise TransportError("invalid host or port")
  }
  config.validate()
  let credential = prepare_client_credential(trust)
  let host_cstr = @utf8.encode(host) + b"\x00"
  let alpn = @protocol.alpn_bytes_for(version)
  let event_codes = NativeEventCodes::new().to_bytes()
  let raw = native_connect(
    host_cstr,
    port,
    alpn,
    alpn.length(),
    credential.mode,
    credential.ca_path,
    credential.ca_path.length(),
    credential.exclude_system_roots,
    config.max_queued_bytes,
    config.max_queued_events,
    config.resume_queued_bytes,
    config.resume_queued_events,
    config.max_peer_bidi_streams,
    config.max_peer_unidi_streams,
    config.handshake_timeout_ms,
    config.idle_timeout_ms,
    config.execution_profile.code(),
    config.send_buffering,
    config.datagram_receive,
    native_registration_name,
    event_codes,
    event_codes.length(),
  )
  match credential.temp_path {
    Some(path) => remove_temp_file(path)
    None => ()
  }
  if !native_connection_valid(raw) {
    raise TransportError("MsQuic connection initialization failed")
  }
  Connection::from_raw(raw, config, version, pins=credential.pins)
}

///|
fn Connection::from_raw(
  raw : RawConnection,
  config : TransportConfig,
  version : @protocol.Version,
  pins~ : Array[Bytes] = [],
) -> Connection {
  {
    raw: Some(raw),
    config,
    version,
    closing: false,
    close_started_ms: None,
    force_shutdown_requested: false,
    force_shutdown_ms: None,
    event_queue_failed: false,
    pending_event: None,
    negotiated_alpn: None,
    datagram_capability: { enabled: false, max_length: 0, },
    close_observers: [],
    streams: {},
    stream_origins: {},
    active_incoming: 0,
    active_outgoing: 0,
    send_sizes: {},
    datagram_send_sizes: {},
    next_datagram_id: 1L,
    pending_sends: 0,
    pending_send_bytes: 0,
    pending_datagram_bytes: 0,
    pending_datagrams: 0,
    fingerprint_pins: pins,
  }
}

///|
fn Connection::handle(self : Connection) -> RawConnection raise TransportError {
  guard self.raw is Some(raw) else { raise ConnectionClosed }
  raw
}

///|
fn stream_event_purge_mask() -> Int32 {
  let codes = NativeEventCodes::new()
  let mask : Int32 = (1 << codes.stream_data) |
    (1 << codes.stream_peer_send_shutdown) |
    (1 << codes.stream_peer_send_aborted) |
    (1 << codes.stream_send_complete) |
    (1 << codes.stream_peer_receive_aborted) |
    (1 << codes.stream_shutdown_complete) |
    (1 << codes.stream_send_shutdown_complete)
  mask
}

///|
#warnings("-missing_doc")
pub fn Connection::has_stream_capacity(
  self : Connection,
) -> Bool raise TransportError {
  ignore(self.handle())
  self.streams.length() < self.config.max_local_streams &&
  self.active_outgoing < self.config.max_active_outgoing_streams
}

///|
/// Latest datagram capability reported by the transport event stream. The
/// native stub forwards the MsQuic event payload and MoonBit keeps the state.
pub fn Connection::datagram_send_capability(
  self : Connection,
) -> DatagramSendCapability raise TransportError {
  ignore(self.handle())
  self.datagram_capability
}

///|
/// Returns `None` when the transport has no value yet or MsQuic does not expose it.
pub fn Connection::initial_destination_connection_id(
  self : Connection,
) -> Bytes? raise TransportError {
  let raw = self.handle()
  let out = Bytes::make(64, 0)
  let length = native_orig_dest_cid(raw, out, out.length())
  if length <= 0 {
    None
  } else {
    Some(out[:length].to_owned())
  }
}

///|
/// The MoQ version this connection offered in its TLS configuration. A client
/// offers the version passed to `Connection::connect_with_trust`; an accepted server
/// connection inherits the version offered by its listener.
pub fn Connection::offered_version(self : Connection) -> @protocol.Version {
  self.version
}

///|
/// The MoQ version selected by the TLS handshake, derived from the negotiated
/// ALPN. Returns `None` before the handshake completes or when the transport
/// does not expose the ALPN. An ALPN that names no supported version also
/// returns `None`.
pub fn Connection::negotiated_version(
  self : Connection,
) -> @protocol.Version? raise TransportError {
  match self.negotiated_alpn() {
    Some(alpn) => @protocol.version_from_alpn_bytes(alpn)
    None => None
  }
}

///|
/// The ALPN selected by TLS for this connection, recorded from the native
/// `Connected` event. Returns `None` before the handshake completes.
pub fn Connection::negotiated_alpn(
  self : Connection,
) -> Bytes? raise TransportError {
  ignore(self.handle())
  self.negotiated_alpn
}

///|
/// Register a callback invoked once when the connection begins closing. Used
/// by `QuicSessionTransport` so every close path abandons pending waiters.
fn Connection::add_close_observer(
  self : Connection,
  observer : () -> Unit,
) -> Unit {
  if self.closing {
    observer()
  } else {
    self.close_observers.push(observer)
  }
}

///|
/// The returned value is the QUIC stream ID.
pub fn Connection::open_uni(self : Connection) -> Int64 raise TransportError {
  let raw = self.handle()
  if self.streams.length() >= self.config.max_local_streams ||
    self.active_outgoing >= self.config.max_active_outgoing_streams {
    raise StreamLimitReached
  }
  let stream = native_open_uni(raw)
  let id = native_stream_id(raw, stream)
  if id < 0L {
    native_stream_close(raw, stream, stream_event_purge_mask())
    raise TransportError("cannot open unidirectional stream")
  }
  self.streams[id] = stream
  self.stream_origins[id] = Local
  self.active_outgoing += 1
  id
}

///|
/// The returned value is the QUIC stream ID.
pub fn Connection::open_bidi(self : Connection) -> Int64 raise TransportError {
  let raw = self.handle()
  if self.streams.length() >= self.config.max_local_streams ||
    self.active_outgoing >= self.config.max_active_outgoing_streams {
    raise StreamLimitReached
  }
  let stream = native_open_bidi(raw)
  let id = native_stream_id(raw, stream)
  if id < 0L {
    native_stream_close(raw, stream, stream_event_purge_mask())
    raise TransportError("cannot open bidirectional stream")
  }
  self.streams[id] = stream
  self.stream_origins[id] = Local
  self.active_outgoing += 1
  id
}

///|
/// Sentinel returned by `native_send` when the stream send side is already
/// aborted or closed, for example after the peer sent STOP_SENDING.
let native_send_aborted_status : Int32 = -2147483647 - 1

///|
/// Stable message raised by `Connection::send` when the stream send side is
/// already closed.
let stream_send_side_closed_message : String = "stream send side closed"

///|
/// Whether `error` reports a send on a stream whose send side is already
/// closed. Callers treat this as a canceled stream send, not a connection
/// failure.
pub fn is_stream_send_side_closed(error : TransportError) -> Bool {
  match error {
    TransportError(message) => message == stream_send_side_closed_message
    _ => false
  }
}

///|
/// Copy bytes into a send buffer retained until MsQuic completes the send.
/// `SendComplete(stream, false)` releases the local send buffer; `true` means
/// the send was canceled. Only `StreamDataCommitted` confirms QUIC commitment.
pub fn Connection::send(
  self : Connection,
  stream : Int64,
  data : Bytes,
  fin~ : Bool = false,
) -> Unit raise TransportError {
  let raw = self.handle()
  let length = data.length()
  if length > self.config.max_queued_bytes {
    raise SendTooLarge(length, self.config.max_queued_bytes)
  }
  if length > self.config.max_queued_bytes - self.pending_send_bytes ||
    self.pending_sends >= self.config.max_queued_events {
    raise SendQueueFull
  }
  guard self.streams.get(stream) is Some(handle) else {
    raise TransportError("unknown stream \{stream}")
  }
  let status = native_send(raw, handle, data, length, fin)
  if status != 0 {
    if status == native_send_aborted_status {
      raise TransportError(stream_send_side_closed_message)
    }
    raise TransportError("stream send failed (status \{status})")
  }
  self.pending_send_bytes += length
  self.pending_sends += 1
  match self.send_sizes.get(stream) {
    Some(queue) => queue.push_back(length)
    None => {
      let queue = @deque.from_array([])
      queue.push_back(length)
      self.send_sizes[stream] = queue
    }
  }
}

///|
/// Copy one unreliable datagram into a buffer retained until MsQuic reports a final state.
/// The returned ID is included in each `DatagramSendStateChanged` event. An
/// acknowledged state confirms QUIC acknowledgement only, not application delivery.
pub fn Connection::send_datagram(
  self : Connection,
  data : Bytes,
) -> DatagramSendId raise TransportError {
  let raw = self.handle()
  let length = data.length()
  let capability = self.datagram_send_capability()
  validate_datagram_send(
    length,
    capability,
    self.pending_datagram_bytes,
    self.pending_datagrams,
    self.config,
  )
  let id = self.next_datagram_id
  let result_buffer = Bytes::make(8, 0)
  native_send_datagram(raw, data, length, id, result_buffer)
  let status = read_i32_le(result_buffer, 0)
  let allocation_failed = read_i32_le(result_buffer, 4) != 0
  match datagram_send_result_error(status, allocation_failed) {
    Some(error) => raise error
    None => ()
  }
  self.next_datagram_id += 1L
  self.pending_datagram_bytes += length
  self.pending_datagrams += 1
  self.datagram_send_sizes[id] = length
  DatagramSendId(id)
}

///|
#warnings("-missing_doc")
pub fn Connection::abort_send(
  self : Connection,
  stream : Int64,
  error_code : Int64,
) -> Unit raise TransportError {
  let raw = self.handle()
  guard self.streams.get(stream) is Some(handle) else {
    raise TransportError("unknown stream \{stream}")
  }
  let status = native_abort_send(raw, handle, error_code)
  if status != 0 {
    raise TransportError("stream send abort failed (status \{status})")
  }
}

///|
#warnings("-missing_doc")
pub fn Connection::stop_receiving(
  self : Connection,
  stream : Int64,
  error_code : Int64,
) -> Unit raise TransportError {
  let raw = self.handle()
  guard self.streams.get(stream) is Some(handle) else {
    raise TransportError("unknown stream \{stream}")
  }
  let status = native_stop_receiving(raw, handle, error_code)
  if status != 0 {
    raise TransportError("stream receive stop failed (status \{status})")
  }
}

///|
fn Connection::apply_stream_lifecycle_event(
  self : Connection,
  raw : RawConnection,
  event_type : Int32,
) -> Event? {
  if !is_stream_lifecycle_event_code(event_type) {
    return None
  }
  let id = native_event_id(raw)
  let origin = self.stream_origins.get(id)
  match
    decide_stream_event(
      event_type,
      id,
      origin,
      self.streams.length(),
      self.active_incoming,
      self.config,
    ) {
    Some(Closed(origin)) => {
      match self.streams.get(id) {
        Some(handle) => {
          self.streams.remove(id)
          self.stream_origins.remove(id)
          native_stream_close(raw, handle, stream_event_purge_mask())
        }
        None => ()
      }
      match origin {
        Some(Local) => self.active_outgoing -= 1
        Some(Peer) => self.active_incoming -= 1
        None => ()
      }
      Some(StreamClosed(StreamId(id)))
    }
    Some(Started(direction)) => {
      let handle = native_event_stream(raw)
      self.streams[id] = handle
      self.stream_origins[id] = Peer
      self.active_incoming += 1
      Some(StreamStarted(StreamId(id), direction))
    }
    Some(Dropped) => {
      let handle = native_event_stream(raw)
      native_stream_close(raw, handle, stream_event_purge_mask())
      Some(StreamDropped(StreamId(id), ActiveStreamLimit))
    }
    None => None
  }
}

///|
/// Remaining wait budget for one `Connection::next_event` call. The budget is
/// capped to the positive `Int32` range MsQuic accepts.
fn remaining_event_wait_ms(deadline_ms : UInt64, now_ms : UInt64) -> Int32 {
  if now_ms >= deadline_ms {
    0
  } else {
    let remaining = deadline_ms - now_ms
    if remaining > 2147483647UL {
      2147483647
    } else {
      remaining.to_int()
    }
  }
}

///|
/// Wait at most `timeout_ms` for an event; a negative timeout waits until an
/// event arrives or the connection closes. Stream data may arrive in arbitrary
/// chunks. Receive callbacks pause at the configured event/byte limits and
/// resume after the application drains events; only an internal allocation
/// failure ends the connection with `AllocationFailed`. Once the connection
/// has been closed and released, `next_event` and `peek_event` report
/// `ConnectionClosed` instead of returning stale buffered events.
pub fn Connection::next_event(
  self : Connection,
  timeout_ms : Int32,
) -> Event raise TransportError {
  if self.raw is None {
    self.pending_event = None
    raise ConnectionClosed
  }
  match self.pending_event {
    Some(event) => {
      self.pending_event = None
      return event
    }
    None => ()
  }
  let codes = NativeEventCodes::new()
  let raw = self.handle()
  let mut wait_override : Int32? = None
  let deadline_ms : UInt64? = if timeout_ms < 0 {
    None
  } else {
    Some(monotonic_now_ms() + timeout_ms.to_uint64())
  }
  while true {
    let wait_ms = match wait_override {
      Some(value) => value
      None =>
        match deadline_ms {
          Some(deadline) =>
            remaining_event_wait_ms(deadline, monotonic_now_ms())
          None => -1
        }
    }
    let kind = native_pop_wait(raw, wait_ms)
    if kind == 0 {
      return Timeout
    } else if kind == codes.event_queue_failed {
      self.event_queue_failed = true
      native_shutdown(raw, self.config.internal_shutdown_code)
      return AllocationFailed
    } else if kind == codes.connection_connected {
      let alpn = native_event_data(raw)
      self.negotiated_alpn = if alpn.is_empty() { None } else { Some(alpn) }
      return Connected
    } else if kind == codes.stream_data {
      return Data(StreamId(native_event_id(raw)), native_event_data(raw))
    } else if kind == codes.stream_peer_send_shutdown {
      return StreamFinished(StreamId(native_event_id(raw)))
    } else if kind == codes.connection_peer_shutdown {
      return Closed(native_event_code(raw))
    } else if kind == codes.connection_transport_shutdown {
      return TransportClosed(native_event_code(raw).to_int())
    } else if kind == codes.stream_peer_send_aborted {
      return StreamReset(StreamId(native_event_id(raw)), native_event_code(raw))
    } else if kind == codes.stream_send_complete {
      let id = native_event_id(raw)
      self.record_send_complete(id)
      return SendComplete(StreamId(id), native_event_code(raw) != 0L)
    } else if kind == codes.stream_peer_receive_aborted {
      return SendStopped(StreamId(native_event_id(raw)), native_event_code(raw))
    } else if kind == codes.stream_shutdown_complete ||
      kind == codes.connection_peer_stream_started {
      match self.apply_stream_lifecycle_event(raw, kind) {
        Some(event) => return event
        None => raise TransportError("stream event decode failed")
      }
    } else if kind == codes.connection_datagram_received {
      return Datagram(native_event_data(raw))
    } else if kind == codes.connection_datagram_send_state_changed {
      let id = native_event_id(raw)
      let state = datagram_send_state_from_code(native_event_code(raw).to_int())
      self.record_datagram_send_state(id, state)
      return DatagramSendStateChanged(DatagramSendId(id), state)
    } else if kind == codes.connection_datagram_state_changed {
      let capability = DatagramSendCapability::{
        enabled: native_event_id(raw) != 0L,
        max_length: native_event_code(raw).to_int(),
      }
      self.datagram_capability = capability
      return DatagramStateChanged(capability)
    } else if kind == codes.stream_send_shutdown_complete {
      if native_event_code(raw) != 0L {
        return StreamDataCommitted(StreamId(native_event_id(raw)))
      } else {
        wait_override = Some(0)
      }
    } else if kind == codes.connection_shutdown_complete {
      return ShutdownComplete
    } else if kind == codes.connection_peer_certificate_received {
      let der = native_event_data(raw)
      if der.length() == 0 {
        ignore(native_set_peer_certificate_valid(raw, false))
        raise TransportError("server provided an empty TLS certificate")
      }
      let digest = @sha256.sum256(der)
      let accepted = fingerprint_pins_match(self.fingerprint_pins, digest)
      let status = native_set_peer_certificate_valid(raw, accepted)
      if status != 0 {
        raise TransportError(
          "could not report TLS certificate validation result (status \{status})",
        )
      }
      if !accepted {
        raise TransportError(
          "server certificate SHA-256 fingerprint \{@hex.encode(digest)} does not match any configured fingerprint",
        )
      }
    } else {
      raise TransportError("unknown native event kind \{kind}")
    }
  } nobreak {
    Timeout
  }
}

///|
/// Return the next event without consuming it, so an adapter can decide
/// whether to hand it to a backpressured driver. `Timeout` reports that no
/// event was available and returns `None`. A buffered event is returned
/// again until it is consumed by `next_event`. The event is still removed
/// from the native queue (and stream-table bookkeeping is applied) while it
/// waits here, so adapters must not peek indefinitely without consuming.
/// Closing the connection discards a buffered peeked event.
pub fn Connection::peek_event(
  self : Connection,
  timeout_ms : Int32,
) -> Event? raise TransportError {
  if self.raw is None {
    self.pending_event = None
    raise ConnectionClosed
  }
  match self.pending_event {
    Some(event) => Some(event)
    None =>
      match self.next_event(timeout_ms) {
        Timeout => None
        event => {
          self.pending_event = Some(event)
          Some(event)
        }
      }
  }
}

///|
/// Start closing the connection without waiting for shutdown to complete.
/// Calling this method more than once is harmless. Adapters that must not
/// block their event loop call this and then poll `poll_close` from the loop.
pub fn Connection::begin_close(
  self : Connection,
  error_code~ : Int64 = 0,
) -> Unit {
  match self.raw {
    Some(raw) =>
      if !self.closing {
        self.closing = true
        native_shutdown(raw, error_code)
        let observers = self.close_observers
        self.close_observers = []
        for observer in observers {
          observer()
        }
      }
    None => ()
  }
}

///|
fn Connection::drain_close_events(
  self : Connection,
  raw : RawConnection,
) -> Unit {
  let codes = NativeEventCodes::new()
  while true {
    let event = native_pop(raw)
    if event == 0 {
      break
    }
    if is_event_queue_failed_code(event) {
      self.event_queue_failed = true
      native_shutdown(raw, self.config.internal_shutdown_code)
      break
    }
    if event == codes.connection_peer_certificate_received {
      ignore(native_set_peer_certificate_valid(raw, false))
    } else {
      ignore(self.apply_stream_lifecycle_event(raw, event))
    }
    if native_shutdown_complete(raw) {
      break
    }
  }
}

///|
/// Advance a non-blocking close by one step and report whether the connection
/// is fully released. `now_ms` is the caller's monotonic time. When
/// `timeout_ms` elapses since the first poll, the connection requests an
/// immediate silent shutdown and keeps waiting up to one more `timeout_ms` for
/// `SHUTDOWN_COMPLETE`, so a stalled shutdown can take up to twice
/// `timeout_ms`. If that callback never arrives, the MsQuic handle is closed
/// and the native context is leaked rather than freed while callbacks may
/// still reference it. Passing `timeout_ms = 0` requests forced shutdown on
/// the first poll and abandons on the next poll if shutdown has not completed.
/// Releasing or abandoning discards any `peek_event` result.
pub fn Connection::poll_close(
  self : Connection,
  now_ms : UInt64,
  timeout_ms : UInt64,
) -> Bool {
  let raw = match self.raw {
    Some(value) => value
    None => return true
  }
  if !self.closing {
    self.begin_close()
  }
  match self.close_started_ms {
    None => self.close_started_ms = Some(now_ms)
    Some(_) => ()
  }
  if should_drain_close_events(
      native_shutdown_complete(raw),
      self.event_queue_failed,
    ) {
    self.drain_close_events(raw)
  }
  let elapsed = match self.close_started_ms {
    Some(started) => if now_ms > started { now_ms - started } else { 0UL }
    None => 0UL
  }
  let force_elapsed = match self.force_shutdown_ms {
    Some(started) => if now_ms > started { now_ms - started } else { 0UL }
    None => 0UL
  }
  match
    decide_close_step(
      native_shutdown_complete(raw),
      self.force_shutdown_requested,
      elapsed,
      timeout_ms,
      force_elapsed,
    ) {
    Wait => false
    RequestForceShutdown => {
      native_force_close(raw, self.config.internal_shutdown_code)
      self.force_shutdown_requested = true
      self.force_shutdown_ms = Some(now_ms)
      false
    }
    Release => {
      // MsQuic delivers QUIC_CONNECTION_EVENT_SHUTDOWN_COMPLETE as the last
      // connection callback, so the handle and stream handles can be freed:
      // https://microsoft.github.io/msquic/msquicdocs/docs/api/QUIC_CONNECTION_EVENT.html
      for _, stream in self.streams {
        native_stream_close(raw, stream, stream_event_purge_mask())
      }
      self.streams.clear()
      self.stream_origins.clear()
      self.active_incoming = 0
      self.active_outgoing = 0
      self.raw = None
      self.closing = false
      self.close_started_ms = None
      self.force_shutdown_requested = false
      self.force_shutdown_ms = None
      self.event_queue_failed = false
      self.pending_event = None
      native_free(raw)
      true
    }
    Abandon => {
      native_abandon(raw)
      self.streams.clear()
      self.stream_origins.clear()
      self.active_incoming = 0
      self.active_outgoing = 0
      self.raw = None
      self.closing = false
      self.close_started_ms = None
      self.force_shutdown_requested = false
      self.force_shutdown_ms = None
      self.event_queue_failed = false
      self.pending_event = None
      true
    }
  }
}

///|
/// Close streams and the connection, waiting for `SHUTDOWN_COMPLETE` before
/// freeing memory. A connection owned by a `QuicSessionPump` or
/// `QuicSessionDriver` should normally be closed through that facade or the
/// `SessionTransport` so driver waiters are abandoned consistently; direct
/// closes also notify registered close observers. The wait is bounded by
/// `TransportConfig::close_timeout_ms`
/// before requesting a forced shutdown, and by one more
/// `TransportConfig::close_timeout_ms` before abandoning the connection, so a
/// stalled shutdown takes at most twice `close_timeout_ms`. Calling this
/// method more than once is harmless.
pub fn Connection::close(self : Connection, error_code~ : Int64 = 0) -> Unit {
  if self.raw is None {
    return
  }
  self.begin_close(error_code~)
  let timeout = self.config.close_timeout_ms.to_uint64()
  while !self.poll_close(monotonic_now_ms(), timeout) {
    native_sleep_ms(1)
  }
}
