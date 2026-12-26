///|
/// Read a little-endian 32-bit integer written by the native stub into an out
/// buffer. The native side uses this only to return numeric status details.
fn read_i32_le(bytes : Bytes, offset : Int32) -> Int32 {
  let b0 = bytes[offset].to_int()
  let b1 = bytes[offset + 1].to_int()
  let b2 = bytes[offset + 2].to_int()
  let b3 = bytes[offset + 3].to_int()
  b0 | (b1 << 8) | (b2 << 16) | (b3 << 24)
}

///|
/// Whether a stream was opened locally or by the peer.
priv enum StreamOrigin {
  Local
  Peer
}

///|
/// How a decoded stream lifecycle event updates the local stream table.
priv enum StreamEventAction {
  Closed(StreamOrigin?)
  Started(StreamDirection)
  Dropped
}

///|
/// Decision for one `poll_close` step. The pure helper keeps the
/// force-shutdown and abandon deadlines testable without a live MsQuic
/// connection.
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
/// Whether `poll_close` may drain queued native events. A completed shutdown
/// has no more events to apply, and a failed native event queue returns the
/// permanent failure status on every pop, so polling it again would spin.
fn should_drain_close_events(
  shutdown_complete : Bool,
  event_queue_failed : Bool,
) -> Bool {
  !shutdown_complete && !event_queue_failed
}

///|
/// Event code 6 is the permanent native event-queue allocation failure.
fn is_failed_event(code : Int32) -> Bool {
  code == 6
}

///|
/// Pure stream-table decision shared by `next_event` and `close`.
///
/// Event code 10 is `SHUTDOWN_COMPLETE`; event code 11 is a peer-opened stream.
/// The local stream table, the incoming active-stream limit, and the peer QUIC
/// limits are distinct: this function only enforces the local table and the
/// adapter's active incoming limit.
fn decide_stream_event(
  event_type : Int32,
  id : Int64,
  origin : StreamOrigin?,
  table_len : Int32,
  active_incoming : Int32,
  config : TransportConfig,
) -> StreamEventAction? {
  match event_type {
    10 => Some(Closed(origin))
    11 => {
      // QUIC stream ID bit 1 distinguishes unidirectional streams.
      let direction = if (id & 0x2L) != 0L {
        Unidirectional
      } else {
        Bidirectional
      }
      if table_len >= config.max_local_streams ||
        active_incoming >= config.max_active_incoming_streams {
        Some(Dropped)
      } else {
        Some(Started(direction))
      }
    }
    _ => None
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
/// Native QUIC connection, created by `Connection::connect` or `Server::accept`.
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
  /// An event popped by `peek_event` that `next_event` will return first.
  mut pending_event : Event?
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
}

///|
/// Start a QUIC connection offering the ALPN for `version`. Wait for
/// `Connected` before sending; the negotiated ALPN is available afterwards
/// through `negotiated_alpn` / `negotiated_version`.
/// Certificate validation is enabled unless `insecure=true` is explicitly supplied.
/// `config` supplies all operational limits and FFI policy; see `TransportConfig`.
pub fn Connection::connect(
  host : String,
  port : Int32,
  insecure~ : Bool = false,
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
  let host_cstr = @utf8.encode(host) + b"\x00"
  let alpn = @protocol.alpn_bytes_for(version)
  let raw = native_connect(
    host_cstr,
    port,
    alpn,
    alpn.length(),
    insecure,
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
  )
  if !native_connection_valid(raw) {
    raise TransportError("MsQuic connection initialization failed")
  }
  Connection::from_raw(raw, config, version)
}

///|
fn Connection::from_raw(
  raw : RawConnection,
  config : TransportConfig,
  version : @protocol.Version,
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
  }
}

///|
fn Connection::handle(self : Connection) -> RawConnection raise TransportError {
  guard self.raw is Some(raw) else { raise ConnectionClosed }
  raw
}

///|
/// Bit mask of native event codes that belong to one stream and must be
/// discarded from the event queue when that stream is closed or dropped.
/// Event codes match the `native_pop` / `native_pop_wait` mapping in
/// `next_event`: data, finish, reset, send complete, send stopped, stream
/// closed, and committed data. The native stub applies this mask to its queue;
/// the classification stays here in MoonBit.
fn stream_event_purge_mask() -> Int32 {
  let mask : Int32 = (1 << 2) |
    (1 << 3) |
    (1 << 7) |
    (1 << 8) |
    (1 << 9) |
    (1 << 10) |
    (1 << 15)
  mask
}

///|
/// Whether the local stream table and outgoing active-stream limit have room
/// for another locally opened stream.
pub fn Connection::has_stream_capacity(
  self : Connection,
) -> Bool raise TransportError {
  ignore(self.handle())
  self.streams.length() < self.config.max_local_streams &&
  self.active_outgoing < self.config.max_active_outgoing_streams
}

///|
/// Current peer datagram-send capability and the maximum size of one datagram.
pub fn Connection::datagram_send_capability(
  self : Connection,
) -> DatagramSendCapability raise TransportError {
  let raw = self.handle()
  let state = native_datagram_state(raw)
  { enabled: (state & 1L) != 0L, max_length: (state >> 1).to_int(), }
}

///|
/// The QUIC Initial Destination Connection ID chosen for this connection.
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
/// offers the version passed to `Connection::connect`; an accepted server
/// connection inherits the version offered by its listener.
pub fn Connection::offered_version(self : Connection) -> @protocol.Version {
  self.version
}

///|
/// The MoQ version selected by the TLS handshake, derived from the negotiated
/// ALPN. Returns `None` before the handshake completes or when the transport
/// does not expose the ALPN. An ALPN that names no supported version also
/// returns `None`; callers that need to distinguish it can inspect
/// `negotiated_alpn` directly.
pub fn Connection::negotiated_version(
  self : Connection,
) -> @protocol.Version? raise TransportError {
  match self.negotiated_alpn() {
    Some(alpn) => @protocol.version_from_alpn_bytes(alpn)
    None => None
  }
}

///|
/// The ALPN selected by TLS for this connection.
/// Returns `None` when the transport has no value yet or MsQuic does not expose it.
pub fn Connection::negotiated_alpn(
  self : Connection,
) -> Bytes? raise TransportError {
  let raw = self.handle()
  let out = Bytes::make(255, 0)
  let length = native_negotiated_alpn(raw, out, out.length())
  if length <= 0 {
    None
  } else {
    Some(out[:length].to_owned())
  }
}

///|
/// Open a unidirectional stream. The returned value is the QUIC stream ID.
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
/// Open a bidirectional request stream. The returned value is the QUIC stream ID.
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
  let status_buffer = Bytes::make(4, 0)
  let code = native_send_datagram(raw, data, length, id, status_buffer)
  match code {
    0 => ()
    1 => raise DatagramSendAllocationFailed
    2 => {
      let status = read_i32_le(status_buffer, 0)
      raise DatagramSendFailed(status)
    }
    _ => raise DatagramSendFailed(code)
  }
  self.next_datagram_id += 1L
  self.pending_datagram_bytes += length
  self.pending_datagrams += 1
  self.datagram_send_sizes[id] = length
  DatagramSendId(id)
}

///|
/// Abort the local send side of a stream.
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
/// Stop receiving data on a stream.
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
/// Apply stream-table bookkeeping for one raw event. Returns the decoded event
/// for stream lifecycle event codes and `None` for other codes. `next_event`
/// and `close` both use this so their stream tracking cannot drift.
fn Connection::apply_stream_event(
  self : Connection,
  raw : RawConnection,
  event_type : Int32,
) -> Event? {
  if event_type != 10 && event_type != 11 {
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
      // Drop only this peer stream. Closing it also purges queued events for
      // the same stream so late data cannot reach the session after the drop.
      native_stream_close(raw, handle, stream_event_purge_mask())
      Some(StreamDropped(StreamId(id), ActiveStreamLimit))
    }
    None => None
  }
}

///|
/// Wait at most `timeout_ms` for an event. Stream data may arrive in arbitrary chunks.
/// Receive callbacks pause at the configured event/byte limits and resume after
/// the application drains events; only an internal allocation failure ends the
/// connection with `AllocationFailed`. Once the connection has been closed and
/// released, `next_event` and `peek_event` report `ConnectionClosed` instead
/// of returning stale buffered events.
pub fn Connection::next_event(
  self : Connection,
  timeout_ms : Int32,
) -> Event raise TransportError {
  if timeout_ms < 0 {
    raise TransportError("negative event timeout")
  }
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
  let raw = self.handle()
  let code = native_pop_wait(raw, timeout_ms)
  match code {
    0 => Timeout
    1 => Connected
    2 => Data(StreamId(native_event_id(raw)), native_event_data(raw))
    3 => StreamFinished(StreamId(native_event_id(raw)))
    4 => Closed(native_event_code(raw))
    5 => TransportClosed(native_event_code(raw).to_int())
    6 => {
      // MoonBit owns the decision and the application error code; the stub
      // only reports that its internal queue could not allocate memory.
      self.event_queue_failed = true
      native_shutdown(raw, self.config.internal_shutdown_code)
      AllocationFailed
    }
    7 => StreamReset(StreamId(native_event_id(raw)), native_event_code(raw))
    8 => {
      let id = native_event_id(raw)
      self.record_send_complete(id)
      SendComplete(StreamId(id), native_event_code(raw) != 0L)
    }
    9 => SendStopped(StreamId(native_event_id(raw)), native_event_code(raw))
    10 | 11 =>
      match self.apply_stream_event(raw, code) {
        Some(event) => event
        None => raise TransportError("stream event decode failed")
      }
    12 => Datagram(native_event_data(raw))
    13 => {
      let id = native_event_id(raw)
      let state = datagram_send_state_from_code(native_event_code(raw).to_int())
      self.record_datagram_send_state(id, state)
      DatagramSendStateChanged(DatagramSendId(id), state)
    }
    14 =>
      DatagramStateChanged({
        enabled: native_event_id(raw) != 0L,
        max_length: native_event_code(raw).to_int(),
      })
    15 => StreamDataCommitted(StreamId(native_event_id(raw)))
    _ => raise TransportError("event queue failed")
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
/// block their event loop call this and then poll `poll_close` from the loop;
/// `close_connection` on `ConnectionOps` uses this entry point.
pub fn Connection::begin_close(
  self : Connection,
  error_code~ : Int64 = 0,
) -> Unit {
  match self.raw {
    Some(raw) =>
      if !self.closing {
        self.closing = true
        native_shutdown(raw, error_code)
      }
    None => ()
  }
}

///|
/// Advance a non-blocking close by one step and report whether the connection
/// is fully released. Queued native events are popped without blocking so
/// stream bookkeeping stays consistent while shutdown completes. `now_ms` is
/// the caller's monotonic time; when `timeout_ms` elapses since the first
/// poll, the connection requests an immediate silent shutdown and keeps
/// waiting up to one more `timeout_ms` for `SHUTDOWN_COMPLETE`, so a stalled
/// shutdown can take up to twice `timeout_ms`. The handle and stream handles
/// are only released after that callback; if it never arrives, the MsQuic
/// handle is closed and the native context is intentionally leaked rather
/// than freed while callbacks may still reference it. Passing `timeout_ms = 0`
/// requests the forced shutdown on the first poll and abandons on the next
/// poll if shutdown has not completed. Releasing or abandoning the connection
/// discards any `peek_event` result so a closed connection never returns a
/// stale event.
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
    while true {
      let event = native_pop(raw)
      if event == 0 {
        break
      }
      if is_failed_event(event) {
        // The native event queue failed permanently and will report the same
        // status on every pop; stop draining and let the shutdown deadline
        // force the connection closed instead of spinning.
        self.event_queue_failed = true
        native_shutdown(raw, self.config.internal_shutdown_code)
        break
      }
      ignore(self.apply_stream_event(raw, event))
      if native_shutdown_complete(raw) {
        break
      }
    }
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
      // Ask MsQuic to complete shutdown immediately, but keep the context and
      // handle alive until its SHUTDOWN_COMPLETE callback. Release is decided
      // on a later poll once that callback (or the abandon deadline) arrives.
      native_force_close(raw)
      self.force_shutdown_requested = true
      self.force_shutdown_ms = Some(now_ms)
      false
    }
    Release => {
      // SHUTDOWN_COMPLETE is the last callback for the connection, so the
      // handle and every stream handle can now be closed safely.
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
      // SHUTDOWN_COMPLETE never arrived within the grace period. Close the
      // MsQuic handle but deliberately leak the context instead of freeing
      // memory callbacks may still reference, and never touch the stream
      // handles after the forced handle close.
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
/// freeing memory. The wait is bounded by `TransportConfig::close_timeout_ms`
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
