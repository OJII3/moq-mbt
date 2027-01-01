///|
priv enum NativeConnectionMode {
  PendingMode
  RawMode
  H3Mode
}

///|
fn transport_direction_from_h3(
  direction : @http3.StreamDirection,
) -> @native_transport.StreamDirection {
  match direction {
    Unidirectional => Unidirectional
    Bidirectional => Bidirectional
  }
}

///|
fn h3_direction_from_transport(
  direction : @native_transport.StreamDirection,
) -> @http3.StreamDirection {
  match direction {
    Unidirectional => Unidirectional
    Bidirectional => Bidirectional
    @native_transport.StreamDirection::.. => Unidirectional
  }
}

///|
fn disabled_datagram_capability() -> @native_transport.DatagramSendCapability {
  { enabled: false, max_length: 0, }
}

///|
priv enum LocalWtStreamState {
  Pending(Bytes)
  Sent
}

///|
priv struct NativeConnection {
  raw : @native_transport.Connection
  mut mode : NativeConnectionMode
  mut h3 : @http3.Server?
  mut session_id : Int64?
  mut session_version : @protocol.Version?
  mut session_ready : Bool
  mut terminal : Bool
  events : @deque.Deque[@native_transport.Event]
  pending_actions : @deque.Deque[@http3.Action]
  local_wt_streams : Map[Int64, LocalWtStreamState]
  peer_wt_streams : Map[Int64, @native_transport.StreamDirection]
  mut last_raw_datagram_capability : @native_transport.DatagramSendCapability?
}

///|
fn NativeConnection::new(
  raw : @native_transport.Connection,
) -> NativeConnection {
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
  event : @native_transport.Event,
) -> Unit {
  self.events.push_back(event)
}

///|
fn NativeConnection::emit_terminal(
  self : NativeConnection,
  event : @native_transport.Event,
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
  @native_transport.ConnectionOps::close_connection(self.raw, code)
  self.emit_terminal(PeerClosed(code))
}

///|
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
) -> Int64 raise @native_transport.TransportError {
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
) -> @native_transport.DatagramSendCapability {
  @native_transport.Connection::datagram_send_capability(self.raw) catch {
    _ =>
      match self.last_raw_datagram_capability {
        Some(capability) => capability
        None => disabled_datagram_capability()
      }
  }
}

///|
fn NativeConnection::adjusted_datagram_capability(
  self : NativeConnection,
  capability : @native_transport.DatagramSendCapability,
) -> @native_transport.DatagramSendCapability {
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
) -> @native_transport.DatagramSendCapability raise @native_transport.TransportError {
  match self.mode {
    PendingMode => disabled_datagram_capability()
    RawMode => @native_transport.Connection::datagram_send_capability(self.raw)
    H3Mode => self.adjusted_datagram_capability(self.raw_datagram_capability())
  }
}

///|
fn NativeConnection::connection_negotiated_alpn(
  self : NativeConnection,
) -> Bytes? raise @native_transport.TransportError {
  match self.mode {
    PendingMode => None
    RawMode => @native_transport.Connection::negotiated_alpn(self.raw)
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
  let alpn = @native_transport.Connection::negotiated_alpn(self.raw) catch {
    _ => None
  }
  match alpn {
    Some(value) =>
      if value == @protocol.http3_alpn_bytes() {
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
fn NativeConnection::start_h3(self : NativeConnection) -> Unit {
  self.mode = H3Mode
  let control_stream = @native_transport.ConnectionOps::open_uni_stream(
    self.raw,
  ) catch {
    _ => {
      self.close_raw_with_terminal(0)
      return
    }
  }
  self.h3 = Some(@http3.Server::new(control_stream))
  self.flush_h3_actions()
}

///|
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
priv enum H3ActionErrorKind {
  RetryH3Action
  IgnoreH3Action
  FatalH3Action
}

///|
fn classify_h3_action_error(
  action : @http3.Action,
  error : @native_transport.TransportError,
) -> H3ActionErrorKind {
  if @native_transport.is_stream_send_side_closed(error) {
    return IgnoreH3Action
  }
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
  error : @native_transport.TransportError,
) -> H3ActionApplyResult {
  match classify_h3_action_error(action, error) {
    RetryH3Action => Retry
    IgnoreH3Action => Applied
    FatalH3Action => {
      match error {
        ConnectionClosed | ServerClosed => self.emit_terminal(PeerClosed(0))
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
      @native_transport.ConnectionOps::send_bytes(
        self.raw,
        stream_id,
        data,
        fin,
      ) catch {
        error => return self.handle_h3_action_error(action, error)
      }
    ResetStream(stream_id~, code~) =>
      @native_transport.ConnectionOps::abort_send_stream(
        self.raw,
        stream_id,
        code.reinterpret_as_int64(),
      ) catch {
        error => return self.handle_h3_action_error(action, error)
      }
    StopSending(stream_id~, code~) =>
      @native_transport.ConnectionOps::stop_receiving_stream(
        self.raw,
        stream_id,
        code.reinterpret_as_int64(),
      ) catch {
        error => return self.handle_h3_action_error(action, error)
      }
    CloseConnection(code~) => {
      let wire = code.reinterpret_as_int64()
      @native_transport.ConnectionOps::close_connection(self.raw, wire)
      self.emit_terminal(PeerClosed(wire))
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
      self.queue_event(StreamData(StreamId(stream_id), data))
    StreamFinished(stream_id~) =>
      self.queue_event(StreamFinished(StreamId(stream_id)))
    StreamReset(stream_id~, code~) =>
      self.queue_event(
        StreamReset(
          StreamId(stream_id),
          @http3.webtransport_error_code_to_moq_code(code),
        ),
      )
    SendStopped(stream_id~, code~) =>
      self.queue_event(
        SendStopped(
          StreamId(stream_id),
          @http3.webtransport_error_code_to_moq_code(code),
        ),
      )
    StreamClosed(stream_id~) => {
      self.peer_wt_streams.remove(stream_id)
      self.queue_event(StreamClosed(StreamId(stream_id)))
    }
    Datagram(payload) => self.queue_event(Datagram(payload))
    SessionClosed(error_code~, reason~) => {
      ignore(reason)
      let code = error_code.to_uint64().reinterpret_as_int64()
      self.emit_terminal(PeerClosed(code))
    }
  }
}

///|
fn NativeConnection::handle_pending_event(
  self : NativeConnection,
  event : @native_transport.Event,
) -> Unit {
  match event {
    DatagramSendCapabilityChanged(capability) =>
      self.last_raw_datagram_capability = Some(capability)
    PeerClosed(code) => self.emit_terminal(PeerClosed(code))
    TransportClosed(status) => self.emit_terminal(TransportClosed(status))
    AllocationFailed => self.emit_terminal(AllocationFailed)
    _ => ()
  }
}

///|
fn NativeConnection::handle_h3_event(
  self : NativeConnection,
  event : @native_transport.Event,
) -> Unit {
  match event {
    Timeout | Connected | ShutdownComplete => ()
    StreamDropped(_, _) => ()
    Datagram(data) =>
      match self.h3 {
        Some(server) => {
          server.on_datagram(data)
          self.pump_h3()
        }
        None => ()
      }
    DatagramSendCapabilityChanged(capability) => {
      self.last_raw_datagram_capability = Some(capability)
      if self.session_ready {
        let adjusted = self.adjusted_datagram_capability(capability)
        self.queue_event(DatagramSendCapabilityChanged(adjusted))
      }
    }
    DatagramSendStateChanged(id, state) =>
      self.queue_event(DatagramSendStateChanged(id, state))
    SendCompleted(stream, canceled) =>
      if self.is_known_wt_stream(stream.to_int64()) {
        self.queue_event(SendCompleted(stream, canceled))
      }
    StreamDataCommitted(stream) =>
      if self.is_known_wt_stream(stream.to_int64()) {
        self.queue_event(StreamDataCommitted(stream))
      }
    PeerClosed(code) => self.emit_terminal(PeerClosed(code))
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
    StreamData(stream, data) =>
      if self.local_wt_streams.contains(stream.to_int64()) {
        self.queue_event(StreamData(stream, data))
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
            @http3.webtransport_error_code_to_moq_code(
              code.reinterpret_as_uint64(),
            ),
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
            @http3.webtransport_error_code_to_moq_code(
              code.reinterpret_as_uint64(),
            ),
          ),
        )
      } else {
        match self.h3 {
          Some(server) => {
            server.on_send_stopped(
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
    @native_transport.Event::.. => ()
  }
}

///|
fn NativeConnection::process_raw_event(
  self : NativeConnection,
  event : @native_transport.Event,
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
fn NativeConnection::next_connection_event(
  self : NativeConnection,
) -> @native_transport.Event raise @native_transport.TransportError {
  self.flush_h3_actions()
  match self.events.pop_front() {
    Some(event) => return event
    None => ()
  }
  if self.terminal {
    raise ConnectionClosed
  }
  match self.mode {
    RawMode => @native_transport.Connection::next_event(self.raw, 0)
    _ => {
      while true {
        let raw_event = @native_transport.Connection::next_event(self.raw, 0)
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
          RawMode =>
            return @native_transport.Connection::next_event(self.raw, 0)
          _ => ()
        }
      }
      raise ConnectionClosed
    }
  }
}

///|
fn NativeConnection::close_now(self : NativeConnection) -> Unit {
  self.close_webtransport_session_before_raw(0L)
  @native_transport.Connection::close(self.raw)
}

///|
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
  server.close_webtransport_session(
    @http3.moq_code_to_application_error_code(code),
    "",
  )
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
  @native_transport.Connection::offered_version(self.raw)
}

///|
impl @native_transport.ConnectionOps for NativeConnection with fn stream_capacity(
  self,
) {
  @native_transport.ConnectionOps::stream_capacity(self.raw)
}

///|
impl @native_transport.ConnectionOps for NativeConnection with fn open_uni_stream(
  self,
) {
  match self.mode {
    H3Mode => {
      let session_id = self.require_h3_session_id()
      let stream = @native_transport.ConnectionOps::open_uni_stream(self.raw)
      self.local_wt_streams[stream] = Pending(
        @http3.webtransport_uni_preamble(session_id),
      )
      stream
    }
    _ => @native_transport.ConnectionOps::open_uni_stream(self.raw)
  }
}

///|
impl @native_transport.ConnectionOps for NativeConnection with fn open_bidi_stream(
  self,
) {
  match self.mode {
    H3Mode => {
      let session_id = self.require_h3_session_id()
      let stream = @native_transport.ConnectionOps::open_bidi_stream(self.raw)
      self.local_wt_streams[stream] = Pending(
        @http3.webtransport_bidi_preamble(session_id),
      )
      stream
    }
    _ => @native_transport.ConnectionOps::open_bidi_stream(self.raw)
  }
}

///|
impl @native_transport.ConnectionOps for NativeConnection with fn send_bytes(
  self,
  stream,
  bytes,
  fin,
) {
  match self.mode {
    H3Mode => {
      ignore(self.require_h3_session_id())
      match self.local_wt_streams.get(stream) {
        Some(Pending(preamble)) => {
          let payload = preamble + bytes
          @native_transport.ConnectionOps::send_bytes(
            self.raw,
            stream,
            payload,
            fin,
          )
          self.local_wt_streams[stream] = Sent
        }
        _ =>
          @native_transport.ConnectionOps::send_bytes(
            self.raw,
            stream,
            bytes,
            fin,
          )
      }
    }
    _ =>
      @native_transport.ConnectionOps::send_bytes(self.raw, stream, bytes, fin)
  }
}

///|
impl @native_transport.ConnectionOps for NativeConnection with fn send_datagram_bytes(
  self,
  bytes,
) {
  match self.mode {
    H3Mode => {
      let session_id = self.require_h3_session_id()
      let payload = @http3.http_datagram_prefix(session_id) + bytes
      @native_transport.ConnectionOps::send_datagram_bytes(self.raw, payload)
    }
    _ => @native_transport.ConnectionOps::send_datagram_bytes(self.raw, bytes)
  }
}

///|
impl @native_transport.ConnectionOps for NativeConnection with fn abort_send_stream(
  self,
  stream,
  code,
) {
  match self.mode {
    H3Mode => {
      ignore(self.require_h3_session_id())
      @native_transport.ConnectionOps::abort_send_stream(
        self.raw,
        stream,
        @http3.moq_code_to_webtransport_error_code(code),
      )
    }
    _ =>
      @native_transport.ConnectionOps::abort_send_stream(self.raw, stream, code)
  }
}

///|
impl @native_transport.ConnectionOps for NativeConnection with fn stop_receiving_stream(
  self,
  stream,
  code,
) {
  match self.mode {
    H3Mode => {
      ignore(self.require_h3_session_id())
      @native_transport.ConnectionOps::stop_receiving_stream(
        self.raw,
        stream,
        @http3.moq_code_to_webtransport_error_code(code),
      )
    }
    _ =>
      @native_transport.ConnectionOps::stop_receiving_stream(
        self.raw,
        stream,
        code,
      )
  }
}

///|
impl @native_transport.ConnectionOps for NativeConnection with fn close_connection(
  self,
  code,
) {
  self.close_webtransport_session_before_raw(code)
  // The QUIC application close code mirrors the MoQ close code so native
  // peers can observe it; the WebTransport CLOSE capsule already carries the
  // 32-bit application code.
  @native_transport.ConnectionOps::close_connection(self.raw, code)
}

///|
impl @native_transport.ConnectionOps for NativeConnection with fn poll_close_connection(
  self,
  now_ms,
  timeout_ms,
) {
  @native_transport.ConnectionOps::poll_close_connection(
    self.raw,
    now_ms,
    timeout_ms,
  )
}

///|
impl @native_transport.ConnectionOps for NativeConnection with fn on_close(
  self,
  observer,
) {
  @native_transport.ConnectionOps::on_close(self.raw, observer)
}
