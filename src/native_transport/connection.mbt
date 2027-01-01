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
priv enum ReceiveFlowDecision {
  Keep
  PauseStream
  ResumeStreams
}

///|
/// Decide whether a stream's receive callbacks must pause or paused streams
/// can resume after MoonBit drains one native event. `queued_bytes` and
/// `queued_events` are the queue occupancy after the pop; `event_bytes` is
/// the size of the event just popped, so the occupancy including it is
/// `queued_bytes + event_bytes` events `queued_events + 1`. The drained
/// occupancy decides first: a queue at or below the resume thresholds resumes
/// paused streams and never pauses a new one, so a paused stream always has
/// queued events to pop before the next blocking wait. A stream pauses only
/// while the drained queue is still above the resume thresholds and the
/// occupancy including the popped event reaches the configured limits.
fn decide_receive_flow(
  queued_bytes : Int32,
  queued_events : Int32,
  event_bytes : Int32,
  is_stream_data : Bool,
  has_paused_streams : Bool,
  config : TransportConfig,
) -> ReceiveFlowDecision {
  if queued_bytes <= config.resume_queued_bytes &&
    queued_events <= config.resume_queued_events {
    if has_paused_streams {
      ResumeStreams
    } else {
      Keep
    }
  } else if is_stream_data &&
    (
      queued_bytes.to_int64() + event_bytes.to_int64() >=
      config.max_queued_bytes.to_int64() ||
      queued_events.to_int64() + 1L >= config.max_queued_events.to_int64()
    ) {
    PauseStream
  } else {
    Keep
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
/// Release the exact buffer length reported by the transport for one completed
/// send. Completions may arrive in any order, so the transport reports the
/// length instead of relying on a FIFO of issued sizes.
fn Connection::record_send_complete(
  self : Connection,
  stream : Int64,
  length : Int32,
) -> Unit {
  guard self.send_sizes.get(stream) is Some(pending) else { return }
  let requested = if length < 0 { 0 } else { length }
  let released = if requested > pending { pending } else { requested }
  self.pending_send_bytes -= released
  if self.pending_send_bytes < 0 {
    self.pending_send_bytes = 0
  }
  if self.pending_sends > 0 {
    self.pending_sends -= 1
  }
  match self.send_counts.get(stream) {
    Some(count) =>
      if count <= 1 {
        self.send_counts.remove(stream)
      } else {
        self.send_counts[stream] = count - 1
      }
    None => ()
  }
  let remaining = pending - released
  if remaining <= 0 {
    self.send_sizes.remove(stream)
  } else {
    self.send_sizes[stream] = remaining
  }
}

///|
/// Release the send budget held by in-flight sends of a stream whose queued
/// send-completion events were purged when the stream closed or was dropped.
fn Connection::release_stream_sends(self : Connection, stream : Int64) -> Unit {
  match self.send_sizes.get(stream) {
    Some(pending) => {
      self.pending_send_bytes -= pending
      if self.pending_send_bytes < 0 {
        self.pending_send_bytes = 0
      }
      self.send_sizes.remove(stream)
    }
    None => ()
  }
  match self.send_counts.get(stream) {
    Some(count) => {
      self.pending_sends -= count
      if self.pending_sends < 0 {
        self.pending_sends = 0
      }
      self.send_counts.remove(stream)
    }
    None => ()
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
  mut negotiated_alpn : Bytes?
  mut datagram_capability : DatagramSendCapability
  mut close_observers : Array[() -> Unit]
  streams : Map[Int64, RawStream]
  stream_origins : Map[Int64, StreamOrigin]
  /// Stream handles whose receive callback MoonBit disabled because the
  /// receive queue reached its limits.
  paused_receive_streams : Map[Int64, RawStream]
  mut active_incoming : Int32
  mut active_outgoing : Int32
  /// Bytes of sends accepted by the transport and not yet reported complete,
  /// per stream.
  send_sizes : Map[Int64, Int32]
  /// Number of sends accepted by the transport and not yet reported complete,
  /// per stream. Needed to release the global pending-send budget when a
  /// stream close purges queued send-completion events.
  send_counts : Map[Int64, Int32]
  datagram_send_sizes : Map[Int64, Int32]
  mut next_datagram_id : Int64
  mut pending_sends : Int32
  mut pending_send_bytes : Int32
  mut pending_datagram_bytes : Int32
  mut pending_datagrams : Int32
  fingerprint_pins : Array[Bytes]
  verify_roots_pem : Bytes?
  server_name : String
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
  Connection::connect_with_alpn(
    host,
    port,
    alpn=@protocol.alpn_bytes_for(version),
    trust~,
    config~,
    version~,
  )
}

///|
/// Start a QUIC connection offering `alpn` and, when non-empty, `extra_alpn`
/// in order. The negotiated ALPN is reported by `negotiated_alpn` after
/// `Connected`. Use this to offer both a MoQ ALPN and `h3` for WebTransport.
pub fn Connection::connect_with_alpn(
  host : String,
  port : Int32,
  alpn~ : Bytes,
  extra_alpn~ : Bytes = b"",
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
  if alpn.is_empty() {
    raise TransportError("ALPN must not be empty")
  }
  config.validate()
  let credential = prepare_client_credential(trust)
  let host_cstr = @utf8.encode(host) + b"\x00"
  let event_codes = NativeEventCodes::new().to_bytes()
  let raw = native_connect(
    host_cstr,
    port,
    alpn,
    alpn.length(),
    extra_alpn,
    extra_alpn.length(),
    credential.mode,
    credential.ca_path,
    credential.ca_path.length(),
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
  Connection::from_raw(
    raw,
    config,
    version,
    pins=credential.pins,
    verify_roots_pem=credential.verify_roots_pem,
    server_name=host,
  )
}

///|
/// Start a QUIC connection offering only the `h3` ALPN for WebTransport over
/// HTTP/3. `version` is the MoQ version the caller intends to negotiate in
/// the WebTransport `WT-Protocol` subprotocol; the TLS ALPN is always `h3`.
pub fn Connection::connect_h3_with_trust(
  host : String,
  port : Int32,
  trust~ : Trust = System,
  config~ : TransportConfig = TransportConfig::default(),
  version~ : @protocol.Version = Draft22,
) -> Connection raise TransportError {
  Connection::connect_with_alpn(
    host,
    port,
    alpn=@protocol.http3_alpn_bytes(),
    trust~,
    config~,
    version~,
  )
}

///|
fn Connection::from_raw(
  raw : RawConnection,
  config : TransportConfig,
  version : @protocol.Version,
  pins~ : Array[Bytes] = [],
  verify_roots_pem~ : Bytes? = None,
  server_name~ : String = "",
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
    negotiated_alpn: None,
    datagram_capability: { enabled: false, max_length: 0, },
    close_observers: [],
    streams: {},
    stream_origins: {},
    paused_receive_streams: {},
    active_incoming: 0,
    active_outgoing: 0,
    send_sizes: {},
    send_counts: {},
    datagram_send_sizes: {},
    next_datagram_id: 1L,
    pending_sends: 0,
    pending_send_bytes: 0,
    pending_datagram_bytes: 0,
    pending_datagrams: 0,
    fingerprint_pins: pins,
    verify_roots_pem,
    server_name,
  }
}

///|
fn Connection::handle(self : Connection) -> RawConnection raise TransportError {
  guard self.raw is Some(raw) else { raise ConnectionClosed }
  raw
}

///|
fn stream_event_purge_codes() -> Bytes {
  NativeEventCodes::new().purge_codes()
}

///|
fn close_stream_handle(raw : RawConnection, stream : RawStream) -> Unit {
  let purge = stream_event_purge_codes()
  native_stream_close(raw, stream, purge, purge.length())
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
/// Latest datagram capability reported by the transport event stream.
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
/// Register a callback invoked once when the connection begins closing.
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
    close_stream_handle(raw, stream)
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
    close_stream_handle(raw, stream)
    raise TransportError("cannot open bidirectional stream")
  }
  self.streams[id] = stream
  self.stream_origins[id] = Local
  self.active_outgoing += 1
  id
}

///|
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
/// `SendCompleted(stream, false)` releases the local send buffer; `true` means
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
    Some(pending) => self.send_sizes[stream] = pending + length
    None => self.send_sizes[stream] = length
  }
  match self.send_counts.get(stream) {
    Some(count) => self.send_counts[stream] = count + 1
    None => self.send_counts[stream] = 1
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
      self.paused_receive_streams.remove(id)
      match self.streams.get(id) {
        Some(handle) => {
          self.streams.remove(id)
          self.stream_origins.remove(id)
          close_stream_handle(raw, handle)
          self.release_stream_sends(id)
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
      self.paused_receive_streams.remove(id)
      close_stream_handle(raw, handle)
      self.release_stream_sends(id)
      Some(StreamDropped(StreamId(id), ActiveStreamLimit))
    }
    None => None
  }
}

///|
/// Apply the receive-queue pause/resume decision for the event just popped.
fn Connection::apply_receive_flow(
  self : Connection,
  raw : RawConnection,
  is_stream_data : Bool,
  event_id : Int64,
  event_bytes : Int32,
) -> Unit {
  let state = Bytes::make(8, 0)
  native_event_queue_state(raw, state)
  let queued_bytes = read_i32_le(state, 0)
  let queued_events = read_i32_le(state, 4)
  match
    decide_receive_flow(
      queued_bytes,
      queued_events,
      event_bytes,
      is_stream_data,
      self.paused_receive_streams.length() > 0,
      self.config,
    ) {
    ResumeStreams => {
      for _, handle in self.paused_receive_streams {
        ignore(native_stream_receive_enabled(raw, handle, true))
      }
      self.paused_receive_streams.clear()
    }
    PauseStream =>
      if !self.paused_receive_streams.contains(event_id) {
        match self.streams.get(event_id) {
          Some(handle) => {
            ignore(native_stream_receive_enabled(raw, handle, false))
            self.paused_receive_streams[event_id] = handle
          }
          None => ()
        }
      }
    Keep => ()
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
/// has been closed and released, `next_event` reports `ConnectionClosed`.
pub fn Connection::next_event(
  self : Connection,
  timeout_ms : Int32,
) -> Event raise TransportError {
  if self.raw is None {
    raise ConnectionClosed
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
      self.apply_receive_flow(raw, false, 0L, 0)
      return Timeout
    }
    let is_stream_data = kind == codes.stream_data
    self.apply_receive_flow(
      raw,
      is_stream_data,
      if is_stream_data {
        native_event_id(raw)
      } else {
        0L
      },
      native_event_size(raw),
    )
    if kind == codes.event_queue_failed {
      self.event_queue_failed = true
      native_shutdown(raw, self.config.internal_shutdown_code)
      return AllocationFailed
    } else if kind == codes.connection_connected {
      let alpn = native_event_data(raw)
      self.negotiated_alpn = if alpn.is_empty() { None } else { Some(alpn) }
      return Connected
    } else if kind == codes.stream_data {
      return StreamData(StreamId(native_event_id(raw)), native_event_data(raw))
    } else if kind == codes.stream_peer_send_shutdown {
      return StreamFinished(StreamId(native_event_id(raw)))
    } else if kind == codes.connection_peer_shutdown {
      return PeerClosed(native_event_code(raw))
    } else if kind == codes.connection_transport_shutdown {
      return TransportClosed(native_event_code(raw).to_int())
    } else if kind == codes.stream_peer_send_aborted {
      return StreamReset(StreamId(native_event_id(raw)), native_event_code(raw))
    } else if kind == codes.stream_send_complete {
      let id = native_event_id(raw)
      self.record_send_complete(id, native_event_aux(raw).to_int())
      return SendCompleted(StreamId(id), native_event_code(raw) != 0L)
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
      return DatagramSendCapabilityChanged(capability)
    } else if kind == codes.stream_send_shutdown_complete {
      if native_event_code(raw) != 0L {
        return StreamDataCommitted(StreamId(native_event_id(raw)))
      } else {
        wait_override = Some(0)
      }
    } else if kind == codes.connection_shutdown_complete {
      return ShutdownComplete
    } else if kind == codes.connection_peer_certificate_received {
      let blob = native_event_data(raw)
      if blob.length() < 4 {
        ignore(native_set_peer_certificate_valid(raw, false))
        raise TransportError("malformed peer certificate event")
      }
      let leaf_len = read_i32_le(blob, 0)
      if leaf_len <= 0 || 4 + leaf_len > blob.length() {
        ignore(native_set_peer_certificate_valid(raw, false))
        raise TransportError("malformed peer certificate event")
      }
      let leaf = blob[4:4 + leaf_len].to_owned()
      let chain = blob[4 + leaf_len:].to_owned()
      let failure : String? = match self.verify_roots_pem {
        Some(roots) => {
          let result = Bytes::make(8, 0)
          let host_bytes = @utf8.encode(self.server_name)
          native_tls_verify_server_chain(
            leaf,
            leaf.length(),
            chain,
            chain.length(),
            roots,
            roots.length(),
            host_bytes,
            host_bytes.length(),
            tls_host_is_ip(self.server_name),
            tls_host_flag_no_partial_wildcards,
            native_unix_time_seconds(),
            result,
          )
          let status = read_i32_le(result, 0)
          let detail = read_i32_le(result, 4)
          if status == tls_verify_status_ok {
            None
          } else {
            Some(tls_verify_failure_message(status, detail))
          }
        }
        None => {
          let digest = @sha256.sum256(leaf)
          if fingerprint_pins_match(self.fingerprint_pins, digest) {
            None
          } else {
            Some(
              "server certificate SHA-256 fingerprint \{@hex.encode(digest)} does not match any configured fingerprint",
            )
          }
        }
      }
      let accepted = failure is None
      let status = native_set_peer_certificate_valid(raw, accepted)
      if status != 0 {
        raise TransportError(
          "could not report TLS certificate validation result (status \{status})",
        )
      }
      match failure {
        Some(message) => raise TransportError(message)
        None => ()
      }
    } else {
      raise TransportError("unknown native event kind \{kind}")
    }
  } nobreak {
    Timeout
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
      for id, stream in self.streams {
        close_stream_handle(raw, stream)
        self.release_stream_sends(id)
      }
      self.streams.clear()
      self.stream_origins.clear()
      self.paused_receive_streams.clear()
      self.active_incoming = 0
      self.active_outgoing = 0
      self.raw = None
      self.closing = false
      self.close_started_ms = None
      self.force_shutdown_requested = false
      self.force_shutdown_ms = None
      self.event_queue_failed = false
      native_free(raw)
      true
    }
    Abandon => {
      native_abandon_keep_context(raw)
      for id, _ in self.streams {
        self.release_stream_sends(id)
      }
      self.streams.clear()
      self.stream_origins.clear()
      self.paused_receive_streams.clear()
      self.active_incoming = 0
      self.active_outgoing = 0
      self.raw = None
      self.closing = false
      self.close_started_ms = None
      self.force_shutdown_requested = false
      self.force_shutdown_ms = None
      self.event_queue_failed = false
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
