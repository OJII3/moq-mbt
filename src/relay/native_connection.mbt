///|
/// How an accepted native connection is being adapted.
///
/// `PendingMode` lasts from accept until the TLS handshake reveals the
/// negotiated ALPN. `RawMode` passes MoQ QUIC events through unchanged.
/// `H3Mode` drives the HTTP/3 WebTransport server core and only exposes the
/// accepted WebTransport session to MoQ.
priv enum NativeConnectionMode {
  PendingMode
  RawMode
  H3Mode
}

///|
/// The mapping from a WebTransport application error code to the wire
/// code used on a WebTransport data stream's RESET_STREAM / STOP_SENDING.
fn h3_error_code_from_moq_code(code : Int64) -> Int64 {
  let value = code.reinterpret_as_uint64()
  let application : UInt32 = if value <= 0xffffffffUL {
    value.to_uint()
  } else {
    0U
  }
  @http3.webtransport_error_to_http3(application).reinterpret_as_int64()
}

///|
/// Low 32 bits of a MoQ connection error code for
/// CLOSE_WEBTRANSPORT_SESSION and `SessionClosed`.
fn low32_code(code : Int64) -> UInt32 {
  (code.reinterpret_as_uint64() & 0xffffffffUL).to_uint()
}

///|
/// Reverse-map a wire code on a WebTransport data stream to a MoQ application
/// code. Codes outside the WebTransport range become 0.
fn moq_code_from_h3_wire_code(code : UInt64) -> Int64 {
  match @http3.http3_error_to_webtransport(code) {
    Some(application) => application.to_uint64().reinterpret_as_int64()
    None => 0L
  }
}

///|
fn transport_direction_from_h3(
  direction : @http3.StreamDirection,
) -> @transport.StreamDirection {
  match direction {
    Unidirectional => Unidirectional
    Bidirectional => Bidirectional
  }
}

///|
fn h3_direction_from_transport(
  direction : @transport.StreamDirection,
) -> @http3.StreamDirection {
  match direction {
    Unidirectional => Unidirectional
    Bidirectional => Bidirectional
    @transport.StreamDirection::.. => Bidirectional
  }
}

///|
fn disabled_datagram_capability() -> @transport.DatagramSendCapability {
  { enabled: false, max_length: 0, }
}

///|
/// Adapt an accepted `@transport.Connection` to both MoQ-over-QUIC and
/// MoQ-over-WebTransport (HTTP/3).
///
/// The MoQ engine only sees a connection after its `Connected` event. For an
/// `h3` connection that event is withheld until the HTTP/3 server accepts the
/// WebTransport CONNECT request and queues the 2xx response. Until then the
/// wrapper reports no negotiated ALPN, so the engine falls back to the offered
/// MoQ version and does not treat `h3` as an unsupported ALPN.
priv struct NativeConnection {
  raw : @transport.Connection
  mut mode : NativeConnectionMode
  mut h3 : @http3.Server?
  mut session_id : Int64?
  mut session_version : @protocol.Version?
  mut session_ready : Bool
  mut terminal : Bool
  events : @deque.Deque[@transport.Event]
  pending_actions : @deque.Deque[@http3.Action]
  /// Locally opened WebTransport streams. The value is the pending stream
  /// preamble, replaced by empty bytes once the preamble was sent.
  local_wt_streams : Map[Int64, Bytes]
  /// Peer WebTransport data streams reported by the HTTP/3 core.
  peer_wt_streams : Map[Int64, @transport.StreamDirection]
  mut last_raw_datagram_capability : @transport.DatagramSendCapability?
}

///|
fn NativeConnection::new(raw : @transport.Connection) -> NativeConnection {
  {
    raw,
    mode: PendingMode,
    h3: None,
    session_id: None,
    session_version: None,
    session_ready: false,
    terminal: false,
    events: @deque.from_array([]),
    pending_actions: @deque.from_array([]),
    local_wt_streams: {},
    peer_wt_streams: {},
    last_raw_datagram_capability: None,
  }
}

///|
fn NativeConnection::queue_event(
  self : NativeConnection,
  event : @transport.Event,
) -> Unit {
  self.events.push_back(event)
}

///|
/// Queue a terminal event at most once and stop forwarding afterwards.
fn NativeConnection::emit_terminal(
  self : NativeConnection,
  event : @transport.Event,
) -> Unit {
  if self.terminal {
    return
  }
  self.terminal = true
  self.events.push_back(event)
}

///|
fn NativeConnection::close_raw_with_terminal(
  self : NativeConnection,
  code : Int64,
) -> Unit {
  @transport.ConnectionOps::close_connection(self.raw, code)
  self.emit_terminal(Closed(code))
}

///|
/// The accepted WebTransport session ID from the HTTP/3 core, if any.
fn NativeConnection::h3_session_id(self : NativeConnection) -> Int64? {
  if self.terminal {
    return None
  }
  match self.h3 {
    Some(server) =>
      if @http3.Server::session_established(server) {
        match server.session_id() {
          Some(id) => Some(id)
          None => self.session_id
        }
      } else {
        None
      }
    None => None
  }
}

///|
fn NativeConnection::require_h3_session_id(
  self : NativeConnection,
) -> Int64 raise @transport.TransportError {
  match self.h3_session_id() {
    Some(id) => id
    None => raise ConnectionClosed
  }
}

///|
fn NativeConnection::is_known_wt_stream(
  self : NativeConnection,
  stream : Int64,
) -> Bool {
  self.local_wt_streams.contains(stream) ||
  self.peer_wt_streams.contains(stream)
}

///|
fn NativeConnection::raw_datagram_capability(
  self : NativeConnection,
) -> @transport.DatagramSendCapability {
  @transport.Connection::datagram_send_capability(self.raw) catch {
    _ =>
      match self.last_raw_datagram_capability {
        Some(capability) => capability
        None => disabled_datagram_capability()
      }
  }
}

///|
/// HTTP/3 datagrams for this connection are only usable when the WebTransport
/// session is established, the client enabled HTTP/3 datagrams, and the raw
/// QUIC connection still allows datagrams long enough for the session prefix.
fn NativeConnection::adjusted_datagram_capability(
  self : NativeConnection,
  capability : @transport.DatagramSendCapability,
) -> @transport.DatagramSendCapability {
  if !self.session_ready {
    return disabled_datagram_capability()
  }
  let server = match self.h3 {
    Some(server) => server
    None => return disabled_datagram_capability()
  }
  if !server.datagrams_enabled() {
    return disabled_datagram_capability()
  }
  let session_id = match self.h3_session_id() {
    Some(id) => id
    None => return disabled_datagram_capability()
  }
  if !capability.enabled {
    return disabled_datagram_capability()
  }
  let prefix_length = @http3.http_datagram_prefix(session_id).length()
  let max_length = capability.max_length - prefix_length
  if max_length > 0 {
    { enabled: true, max_length, }
  } else {
    disabled_datagram_capability()
  }
}

///|
fn NativeConnection::connection_datagram_capability(
  self : NativeConnection,
) -> @transport.DatagramSendCapability raise @transport.TransportError {
  match self.mode {
    PendingMode => disabled_datagram_capability()
    RawMode => @transport.Connection::datagram_send_capability(self.raw)
    H3Mode => self.adjusted_datagram_capability(self.raw_datagram_capability())
  }
}

///|
fn NativeConnection::connection_negotiated_alpn(
  self : NativeConnection,
) -> Bytes? raise @transport.TransportError {
  match self.mode {
    PendingMode => None
    RawMode => @transport.Connection::negotiated_alpn(self.raw)
    H3Mode =>
      if self.session_ready {
        match self.session_version {
          Some(version) => Some(@protocol.alpn_bytes_for(version))
          None => None
        }
      } else {
        None
      }
  }
}

///|
fn NativeConnection::handle_connected(self : NativeConnection) -> Unit {
  let alpn = @transport.Connection::negotiated_alpn(self.raw) catch {
    _ => None
  }
  match alpn {
    Some(value) =>
      if value == b"h3" {
        self.start_h3()
      } else {
        match @protocol.version_from_alpn_bytes(value) {
          Some(_) => {
            self.mode = RawMode
            self.queue_event(Connected)
          }
          None => self.close_raw_with_terminal(0)
        }
      }
    None => self.close_raw_with_terminal(0)
  }
}

///|
/// Enter HTTP/3 mode: open the server control stream, create the HTTP/3
/// server, and immediately send the control stream type and SETTINGS.
fn NativeConnection::start_h3(self : NativeConnection) -> Unit {
  self.mode = H3Mode
  let control_stream = @transport.ConnectionOps::open_uni_stream(self.raw) catch {
    _ => {
      self.close_raw_with_terminal(0)
      return
    }
  }
  self.h3 = Some(@http3.Server::new(control_stream))
  self.flush_h3_actions()
}

///|
/// Apply all actions queued by the HTTP/3 core to the raw QUIC connection.
fn NativeConnection::flush_h3_actions(self : NativeConnection) -> Unit {
  if self.terminal {
    return
  }
  guard self.h3 is Some(server) else { return }
  for action in server.take_actions() {
    self.pending_actions.push_back(action)
  }
  while !self.terminal {
    let action = match self.pending_actions.front() {
      Some(action) => action
      None => break
    }
    match self.apply_h3_action(action) {
      Retry => break
      Applied => ignore(self.pending_actions.pop_front())
    }
  }
  if self.terminal {
    self.pending_actions.clear()
  }
}

///|
/// Result of applying one HTTP/3 action to the raw connection.
priv enum H3ActionApplyResult {
  Applied
  Retry
}

///|
fn h3_stream_cleanup_error(message : String) -> Bool {
  message.has_prefix("unknown stream") ||
  message.has_prefix("stream send abort failed") ||
  message.has_prefix("stream receive stop failed")
}

///|
/// Classify a raw transport error raised while applying an HTTP/3 action.
priv enum H3ActionErrorKind {
  RetryH3Action
  IgnoreH3Action
  FatalH3Action
}

///|
fn classify_h3_action_error(
  action : @http3.Action,
  error : @transport.TransportError,
) -> H3ActionErrorKind {
  match error {
    SendQueueFull => RetryH3Action
    ConnectionClosed | ServerClosed => FatalH3Action
    SendTooLarge(_, _) => FatalH3Action
    TransportError(message) =>
      match action {
        ResetStream(..) | StopSending(..) =>
          if h3_stream_cleanup_error(message) {
            IgnoreH3Action
          } else {
            FatalH3Action
          }
        _ => FatalH3Action
      }
    _ => FatalH3Action
  }
}

///|
fn NativeConnection::handle_h3_action_error(
  self : NativeConnection,
  action : @http3.Action,
  error : @transport.TransportError,
) -> H3ActionApplyResult {
  match classify_h3_action_error(action, error) {
    RetryH3Action => Retry
    IgnoreH3Action => Applied
    FatalH3Action => {
      match error {
        ConnectionClosed | ServerClosed => self.emit_terminal(Closed(0))
        _ => self.close_raw_with_terminal(0)
      }
      Applied
    }
  }
}

///|
fn NativeConnection::apply_h3_action(
  self : NativeConnection,
  action : @http3.Action,
) -> H3ActionApplyResult {
  match action {
    Send(stream_id~, data~, fin~) =>
      @transport.ConnectionOps::send_bytes(self.raw, stream_id, data, fin) catch {
        error => return self.handle_h3_action_error(action, error)
      }
    ResetStream(stream_id~, code~) =>
      @transport.ConnectionOps::abort_send_stream(
        self.raw,
        stream_id,
        code.reinterpret_as_int64(),
      ) catch {
        error => return self.handle_h3_action_error(action, error)
      }
    StopSending(stream_id~, code~) =>
      @transport.ConnectionOps::stop_receiving_stream(
        self.raw,
        stream_id,
        code.reinterpret_as_int64(),
      ) catch {
        error => return self.handle_h3_action_error(action, error)
      }
    CloseConnection(code~) => {
      let wire = code.reinterpret_as_int64()
      @transport.ConnectionOps::close_connection(self.raw, wire)
      self.emit_terminal(Closed(wire))
    }
  }
  Applied
}

///|
fn NativeConnection::drain_h3_events(self : NativeConnection) -> Unit {
  guard self.h3 is Some(server) else { return }
  let events = server.take_events()
  for event in events {
    self.translate_h3_event(event)
  }
}

///|
fn NativeConnection::pump_h3(self : NativeConnection) -> Unit {
  self.flush_h3_actions()
  self.drain_h3_events()
}

///|
fn NativeConnection::translate_h3_event(
  self : NativeConnection,
  event : @http3.Event,
) -> Unit {
  if self.terminal {
    return
  }
  match event {
    SessionOpened(session_id~, protocol~, path~, authority~) => {
      ignore(path)
      ignore(authority)
      if protocol != @protocol.alpn_for(Draft22) {
        self.close_raw_with_terminal(0)
        return
      }
      self.session_id = Some(session_id)
      self.session_version = Some(Draft22)
      self.session_ready = true
      self.queue_event(Connected)
    }
    StreamStarted(stream_id~, direction~) => {
      let direction = transport_direction_from_h3(direction)
      self.peer_wt_streams[stream_id] = direction
      self.queue_event(StreamStarted(StreamId(stream_id), direction))
    }
    StreamData(stream_id~, data~) =>
      self.queue_event(Data(StreamId(stream_id), data))
    StreamFinished(stream_id~) =>
      self.queue_event(StreamFinished(StreamId(stream_id)))
    StreamReset(stream_id~, code~) =>
      self.queue_event(
        StreamReset(StreamId(stream_id), moq_code_from_h3_wire_code(code)),
      )
    StreamStopped(stream_id~, code~) =>
      self.queue_event(
        SendStopped(StreamId(stream_id), moq_code_from_h3_wire_code(code)),
      )
    StreamClosed(stream_id~) => {
      self.peer_wt_streams.remove(stream_id)
      self.queue_event(StreamClosed(StreamId(stream_id)))
    }
    Datagram(payload) => self.queue_event(Datagram(payload))
    SessionClosed(error_code~, reason~) => {
      ignore(reason)
      let code = error_code.to_uint64().reinterpret_as_int64()
      self.emit_terminal(Closed(code))
    }
  }
}

///|
fn NativeConnection::handle_pending_event(
  self : NativeConnection,
  event : @transport.Event,
) -> Unit {
  match event {
    DatagramStateChanged(capability) =>
      self.last_raw_datagram_capability = Some(capability)
    Closed(code) => self.emit_terminal(Closed(code))
    TransportClosed(status) => self.emit_terminal(TransportClosed(status))
    AllocationFailed => self.emit_terminal(AllocationFailed)
    _ => ()
  }
}

///|
fn NativeConnection::handle_h3_event(
  self : NativeConnection,
  event : @transport.Event,
) -> Unit {
  match event {
    Timeout | Connected => ()
    StreamDropped(_, _) => ()
    Datagram(data) =>
      match self.h3 {
        Some(server) => {
          server.on_datagram(data)
          self.pump_h3()
        }
        None => ()
      }
    DatagramStateChanged(capability) => {
      self.last_raw_datagram_capability = Some(capability)
      if self.session_ready {
        let adjusted = self.adjusted_datagram_capability(capability)
        self.queue_event(DatagramStateChanged(adjusted))
      }
    }
    DatagramSendStateChanged(id, state) =>
      self.queue_event(DatagramSendStateChanged(id, state))
    SendComplete(stream, canceled) =>
      if self.is_known_wt_stream(stream.to_int64()) {
        self.queue_event(SendComplete(stream, canceled))
      }
    StreamDataCommitted(stream) =>
      if self.is_known_wt_stream(stream.to_int64()) {
        self.queue_event(StreamDataCommitted(stream))
      }
    Closed(code) => self.emit_terminal(Closed(code))
    TransportClosed(status) => self.emit_terminal(TransportClosed(status))
    AllocationFailed => self.emit_terminal(AllocationFailed)
    StreamStarted(stream, direction) =>
      if self.local_wt_streams.contains(stream.to_int64()) {
        self.queue_event(StreamStarted(stream, direction))
      } else {
        match self.h3 {
          Some(server) => {
            server.on_stream_started(
              stream.to_int64(),
              h3_direction_from_transport(direction),
            )
            self.pump_h3()
          }
          None => ()
        }
      }
    Data(stream, data) =>
      if self.local_wt_streams.contains(stream.to_int64()) {
        self.queue_event(Data(stream, data))
      } else {
        match self.h3 {
          Some(server) => {
            server.on_stream_data(stream.to_int64(), data)
            self.pump_h3()
          }
          None => ()
        }
      }
    StreamFinished(stream) =>
      if self.local_wt_streams.contains(stream.to_int64()) {
        self.queue_event(StreamFinished(stream))
      } else {
        match self.h3 {
          Some(server) => {
            server.on_stream_finished(stream.to_int64())
            self.pump_h3()
          }
          None => ()
        }
      }
    StreamReset(stream, code) =>
      if self.local_wt_streams.contains(stream.to_int64()) {
        self.queue_event(
          StreamReset(
            stream,
            moq_code_from_h3_wire_code(code.reinterpret_as_uint64()),
          ),
        )
      } else {
        match self.h3 {
          Some(server) => {
            server.on_stream_reset(
              stream.to_int64(),
              code.reinterpret_as_uint64(),
            )
            self.pump_h3()
          }
          None => ()
        }
      }
    SendStopped(stream, code) =>
      if self.local_wt_streams.contains(stream.to_int64()) {
        self.queue_event(
          SendStopped(
            stream,
            moq_code_from_h3_wire_code(code.reinterpret_as_uint64()),
          ),
        )
      } else {
        match self.h3 {
          Some(server) => {
            server.on_stream_stopped(
              stream.to_int64(),
              code.reinterpret_as_uint64(),
            )
            self.pump_h3()
          }
          None => ()
        }
      }
    StreamClosed(stream) => {
      let id = stream.to_int64()
      if self.local_wt_streams.contains(id) {
        self.local_wt_streams.remove(id)
        self.queue_event(StreamClosed(stream))
      } else {
        let known_peer = self.peer_wt_streams.contains(id)
        match self.h3 {
          Some(server) => {
            server.on_stream_closed(id)
            self.pump_h3()
          }
          None => ()
        }
        if known_peer {
          self.peer_wt_streams.remove(id)
        }
      }
    }
    @transport.Event::.. => ()
  }
}

///|
fn NativeConnection::process_raw_event(
  self : NativeConnection,
  event : @transport.Event,
) -> Unit {
  if self.terminal {
    return
  }
  match event {
    Connected =>
      match self.mode {
        PendingMode => self.handle_connected()
        _ => ()
      }
    _ =>
      match self.mode {
        RawMode => self.queue_event(event)
        PendingMode => self.handle_pending_event(event)
        H3Mode => self.handle_h3_event(event)
      }
  }
}

///|
/// Pull raw events until one produces a MoQ-facing event. Never blocks: a raw
/// `Timeout` returns `Timeout` when nothing is queued.
fn NativeConnection::next_connection_event(
  self : NativeConnection,
) -> @transport.Event raise @transport.TransportError {
  self.flush_h3_actions()
  match self.events.pop_front() {
    Some(event) => return event
    None => ()
  }
  if self.terminal {
    raise ConnectionClosed
  }
  match self.mode {
    RawMode => @transport.Connection::next_event(self.raw, 0)
    _ => {
      while true {
        let raw_event = @transport.Connection::next_event(self.raw, 0)
        self.process_raw_event(raw_event)
        self.flush_h3_actions()
        match self.events.pop_front() {
          Some(event) => return event
          None => ()
        }
        if self.terminal {
          raise ConnectionClosed
        }
        match raw_event {
          Timeout => return Timeout
          _ => ()
        }
        match self.mode {
          RawMode => return @transport.Connection::next_event(self.raw, 0)
          _ => ()
        }
      }
      raise ConnectionClosed
    }
  }
}

///|
/// Close the raw connection and wait for shutdown to complete. Used by
/// `RelayServer::close` outside the event loop.
fn NativeConnection::close_now(self : NativeConnection) -> Unit {
  self.close_webtransport_session_before_raw(0L)
  @transport.Connection::close(self.raw)
}

///|
/// Send CLOSE_WEBTRANSPORT_SESSION and FIN on an established session before
/// shutting down the raw connection.
fn NativeConnection::close_webtransport_session_before_raw(
  self : NativeConnection,
  code : Int64,
) -> Unit {
  match self.mode {
    H3Mode => ()
    _ => return
  }
  guard self.h3 is Some(server) else { return }
  if self.terminal || !@http3.Server::session_established(server) {
    return
  }
  server.close_webtransport_session(low32_code(code), "")
  self.flush_h3_actions()
}

///|
impl RelayConnectionOps for NativeConnection with fn next_event(self) {
  self.next_connection_event()
}

///|
impl RelayConnectionOps for NativeConnection with fn datagram_send_capability(
  self,
) {
  self.connection_datagram_capability()
}

///|
impl RelayConnectionOps for NativeConnection with fn negotiated_alpn(self) {
  self.connection_negotiated_alpn()
}

///|
impl RelayConnectionOps for NativeConnection with fn offered_version(self) {
  @transport.Connection::offered_version(self.raw)
}

///|
impl @transport.ConnectionOps for NativeConnection with fn stream_capacity(self) {
  @transport.ConnectionOps::stream_capacity(self.raw)
}

///|
impl @transport.ConnectionOps for NativeConnection with fn open_uni_stream(self) {
  match self.mode {
    H3Mode => {
      let session_id = self.require_h3_session_id()
      let stream = @transport.ConnectionOps::open_uni_stream(self.raw)
      self.local_wt_streams[stream] = @http3.webtransport_uni_preamble(
        session_id,
      )
      stream
    }
    _ => @transport.ConnectionOps::open_uni_stream(self.raw)
  }
}

///|
impl @transport.ConnectionOps for NativeConnection with fn open_bidi_stream(
  self,
) {
  match self.mode {
    H3Mode => {
      let session_id = self.require_h3_session_id()
      let stream = @transport.ConnectionOps::open_bidi_stream(self.raw)
      self.local_wt_streams[stream] = @http3.webtransport_bidi_preamble(
        session_id,
      )
      stream
    }
    _ => @transport.ConnectionOps::open_bidi_stream(self.raw)
  }
}

///|
impl @transport.ConnectionOps for NativeConnection with fn send_bytes(
  self,
  stream,
  bytes,
  fin,
) {
  match self.mode {
    H3Mode => {
      ignore(self.require_h3_session_id())
      match self.local_wt_streams.get(stream) {
        Some(preamble) if preamble.length() > 0 => {
          let payload = preamble + bytes
          @transport.ConnectionOps::send_bytes(self.raw, stream, payload, fin)
          self.local_wt_streams[stream] = b""
        }
        _ => @transport.ConnectionOps::send_bytes(self.raw, stream, bytes, fin)
      }
    }
    _ => @transport.ConnectionOps::send_bytes(self.raw, stream, bytes, fin)
  }
}

///|
impl @transport.ConnectionOps for NativeConnection with fn send_datagram_bytes(
  self,
  bytes,
) {
  match self.mode {
    H3Mode => {
      let session_id = self.require_h3_session_id()
      let payload = @http3.http_datagram_prefix(session_id) + bytes
      @transport.ConnectionOps::send_datagram_bytes(self.raw, payload)
    }
    _ => @transport.ConnectionOps::send_datagram_bytes(self.raw, bytes)
  }
}

///|
impl @transport.ConnectionOps for NativeConnection with fn abort_send_stream(
  self,
  stream,
  code,
) {
  match self.mode {
    H3Mode => {
      ignore(self.require_h3_session_id())
      @transport.ConnectionOps::abort_send_stream(
        self.raw,
        stream,
        h3_error_code_from_moq_code(code),
      )
    }
    _ => @transport.ConnectionOps::abort_send_stream(self.raw, stream, code)
  }
}

///|
impl @transport.ConnectionOps for NativeConnection with fn stop_receiving_stream(
  self,
  stream,
  code,
) {
  match self.mode {
    H3Mode => {
      ignore(self.require_h3_session_id())
      @transport.ConnectionOps::stop_receiving_stream(
        self.raw,
        stream,
        h3_error_code_from_moq_code(code),
      )
    }
    _ => @transport.ConnectionOps::stop_receiving_stream(self.raw, stream, code)
  }
}

///|
impl @transport.ConnectionOps for NativeConnection with fn close_connection(
  self,
  code,
) {
  self.close_webtransport_session_before_raw(code)
  @transport.ConnectionOps::close_connection(self.raw, code)
}

///|
impl @transport.ConnectionOps for NativeConnection with fn poll_close_connection(
  self,
  now_ms,
  timeout_ms,
) {
  @transport.ConnectionOps::poll_close_connection(self.raw, now_ms, timeout_ms)
}
