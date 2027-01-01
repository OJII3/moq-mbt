///|
priv enum WtLocalStreamState {
  WtPending(Bytes)
  WtSent
}

///|
fn wt_disabled_datagram_capability() -> DatagramSendCapability {
  { enabled: false, max_length: 0, }
}

///|
fn wt_transport_error_message(error : TransportError) -> String {
  match error {
    TransportError(message) => message
    _ => "transport error"
  }
}

///|
fn wt_direction_from_h3(direction : @http3.StreamDirection) -> StreamDirection {
  match direction {
    Unidirectional => Unidirectional
    Bidirectional => Bidirectional
  }
}

///|
fn wt_h3_direction_from_transport(
  direction : StreamDirection,
) -> @http3.StreamDirection {
  match direction {
    Unidirectional => Unidirectional
    Bidirectional => Bidirectional
  }
}

///|
priv enum WtActionApplyResult {
  WtApplied
  WtRetry
}

///|
priv enum WtActionErrorKind {
  WtRetryAction
  WtIgnoreAction
  WtFatalAction
}

///|
fn wt_h3_stream_cleanup_error(message : String) -> Bool {
  message.has_prefix("unknown stream") ||
  message.has_prefix("stream send abort failed") ||
  message.has_prefix("stream receive stop failed")
}

///|
/// Validate a WebTransport CONNECT `:authority` value before it reaches the
/// HTTP/3 encoder. Empty, whitespace, control characters, userinfo, path, and
/// query/fragment delimiters are rejected.
fn wt_valid_authority(authority : String) -> Bool {
  if authority.is_empty() || authority.length() > 65535 {
    return false
  }
  for byte in @utf8.encode(authority) {
    let code = byte.to_int()
    if code <= 0x20 ||
      code == 0x7f ||
      code == 0x2f ||
      code == 0x3f ||
      code == 0x23 ||
      code == 0x40 {
      return false
    }
  }
  true
}

///|
/// Validate a WebTransport CONNECT `:path` value: it must be absolute and
/// contain no control characters or fragment delimiter.
fn wt_valid_path(path : String) -> Bool {
  if !path.has_prefix("/") {
    return false
  }
  for byte in @utf8.encode(path) {
    let code = byte.to_int()
    if code < 0x20 || code == 0x7f || code == 0x23 {
      return false
    }
  }
  true
}

///|
fn classify_wt_action_error(
  action : @http3.Action,
  error : TransportError,
) -> WtActionErrorKind {
  if is_stream_send_side_closed(error) {
    return WtIgnoreAction
  }
  match error {
    SendQueueFull => WtRetryAction
    ConnectionClosed | ServerClosed => WtFatalAction
    SendTooLarge(_, _) => WtFatalAction
    TransportError(message) =>
      match action {
        ResetStream(..) | StopSending(..) =>
          if wt_h3_stream_cleanup_error(message) {
            WtIgnoreAction
          } else {
            WtFatalAction
          }
        _ => WtFatalAction
      }
    _ => WtFatalAction
  }
}

///|
/// Native WebTransport-over-HTTP/3 draft-02 client connection.
///
/// Wraps a raw QUIC `Connection` negotiated with ALPN `h3` and the Sans-I/O
/// HTTP/3 `Client` state machine. It implements `ConnectionOps` and
/// `NativeConnectionOps`, so session drivers and probes use it like a raw
/// QUIC connection: WebTransport stream preambles, datagram prefixes,
/// capabilities, error-code translation, and session close capsules are
/// handled here.
#warnings("-pub_struct_all_private")
pub struct WebTransportConnection {
  priv raw : Connection
  priv authority : String
  priv path : String
  priv protocol : String
  priv version : @protocol.Version
  priv mut raw_connected : Bool
  priv mut client : @http3.Client?
  priv mut session_opened : Bool
  priv mut terminal : Bool
  priv mut handshake_error : String?
  priv mut close_sent : Bool
  priv events : @deque.Deque[Event]
  priv pending_actions : @deque.Deque[@http3.Action]
  priv local_wt_streams : Map[Int64, WtLocalStreamState]
  priv mut last_raw_datagram_capability : DatagramSendCapability?
  priv mut last_emitted_datagram_capability : DatagramSendCapability?
}

///|
/// Connect to a WebTransport endpoint over HTTP/3 and begin the WebTransport
/// handshake. The CONNECT request is sent after the server's SETTINGS enable
/// WebTransport. `path` is the `:path` value (default `/`); `authority`
/// defaults to `host:port` with IPv6 brackets.
pub fn WebTransportConnection::connect_with_trust(
  host : String,
  port : Int32,
  path~ : String = "/",
  authority~ : String? = None,
  trust~ : Trust = System,
  config~ : TransportConfig = TransportConfig::default(),
  version~ : @protocol.Version = Draft22,
) -> WebTransportConnection raise TransportError {
  let resolved_path = if path.is_empty() || path.has_prefix("?") {
    "/" + path
  } else if !path.has_prefix("/") {
    "/" + path
  } else {
    path
  }
  let resolved_authority = match authority {
    Some(value) => value
    None =>
      if host.contains(":") {
        "[" + host + "]:" + port.to_string()
      } else {
        host + ":" + port.to_string()
      }
  }
  if !wt_valid_authority(resolved_authority) {
    raise TransportError("invalid WebTransport authority")
  }
  if !wt_valid_path(resolved_path) {
    raise TransportError("invalid WebTransport path")
  }
  let raw = Connection::connect_h3_with_trust(
    host,
    port,
    trust~,
    config~,
    version~,
  )
  {
    raw,
    authority: resolved_authority,
    path: resolved_path,
    protocol: @protocol.alpn_for(version),
    version,
    raw_connected: false,
    client: None,
    session_opened: false,
    terminal: false,
    handshake_error: None,
    close_sent: false,
    events: @deque.from_array([]),
    pending_actions: @deque.from_array([]),
    local_wt_streams: {},
    last_raw_datagram_capability: None,
    last_emitted_datagram_capability: None,
  }
}

///|
fn WebTransportConnection::queue_event(
  self : WebTransportConnection,
  event : Event,
) -> Unit {
  self.events.push_back(event)
}

///|
fn WebTransportConnection::emit_terminal(
  self : WebTransportConnection,
  event : Event,
) -> Unit {
  if self.terminal {
    return
  }
  self.terminal = true
  self.session_opened = false
  self.events.push_back(event)
}

///|
fn WebTransportConnection::fail_handshake(
  self : WebTransportConnection,
  reason : String,
) -> Unit {
  if self.handshake_error is None {
    self.handshake_error = Some(reason)
  }
  self.terminal = true
  self.session_opened = false
  self.pending_actions.clear()
  self.raw.begin_close(error_code=0L)
}

///|
fn WebTransportConnection::close_raw_with_terminal(
  self : WebTransportConnection,
  code : Int64,
) -> Unit {
  self.raw.begin_close(error_code=code)
  self.emit_terminal(PeerClosed(code))
}

///|
fn WebTransportConnection::require_session_id(
  self : WebTransportConnection,
) -> Int64 raise TransportError {
  match self.client {
    Some(client) =>
      if client.session_established() {
        match client.session_id() {
          Some(id) => id
          None => raise ConnectionClosed
        }
      } else {
        raise ConnectionClosed
      }
    None => raise ConnectionClosed
  }
}

///|
fn WebTransportConnection::raw_datagram_capability(
  self : WebTransportConnection,
) -> DatagramSendCapability {
  self.raw.datagram_send_capability() catch {
    _ =>
      match self.last_raw_datagram_capability {
        Some(capability) => capability
        None => wt_disabled_datagram_capability()
      }
  }
}

///|
fn WebTransportConnection::adjusted_datagram_capability(
  self : WebTransportConnection,
  capability : DatagramSendCapability,
) -> DatagramSendCapability {
  if !self.session_opened {
    return wt_disabled_datagram_capability()
  }
  let client = match self.client {
    Some(client) => client
    None => return wt_disabled_datagram_capability()
  }
  if !client.datagrams_enabled() {
    return wt_disabled_datagram_capability()
  }
  let session_id = match client.session_id() {
    Some(id) => id
    None => return wt_disabled_datagram_capability()
  }
  if !capability.enabled {
    return wt_disabled_datagram_capability()
  }
  let prefix_length = @http3.http_datagram_prefix(session_id).length()
  let max_length = capability.max_length - prefix_length
  if max_length > 0 {
    { enabled: true, max_length, }
  } else {
    wt_disabled_datagram_capability()
  }
}

///|
fn WebTransportConnection::publish_datagram_capability(
  self : WebTransportConnection,
) -> Unit {
  if !self.session_opened {
    return
  }
  let adjusted = self.adjusted_datagram_capability(
    self.raw_datagram_capability(),
  )
  let changed = match self.last_emitted_datagram_capability {
    Some(previous) => previous != adjusted
    None => true
  }
  if changed {
    self.last_emitted_datagram_capability = Some(adjusted)
    self.queue_event(DatagramSendCapabilityChanged(adjusted))
  }
}

///|
fn WebTransportConnection::handle_action_error(
  self : WebTransportConnection,
  action : @http3.Action,
  error : TransportError,
) -> WtActionApplyResult {
  match classify_wt_action_error(action, error) {
    WtRetryAction => WtRetry
    WtIgnoreAction => WtApplied
    WtFatalAction => {
      match error {
        ConnectionClosed | ServerClosed => self.emit_terminal(PeerClosed(0))
        _ => self.close_raw_with_terminal(0)
      }
      WtApplied
    }
  }
}

///|
fn WebTransportConnection::apply_action(
  self : WebTransportConnection,
  action : @http3.Action,
) -> WtActionApplyResult {
  match action {
    Send(stream_id~, data~, fin~) =>
      self.raw.send(stream_id, data, fin~) catch {
        error => return self.handle_action_error(action, error)
      }
    ResetStream(stream_id~, code~) =>
      self.raw.abort_send(stream_id, code.reinterpret_as_int64()) catch {
        error => return self.handle_action_error(action, error)
      }
    StopSending(stream_id~, code~) =>
      self.raw.stop_receiving(stream_id, code.reinterpret_as_int64()) catch {
        error => return self.handle_action_error(action, error)
      }
    CloseConnection(code~) => {
      let wire = code.reinterpret_as_int64()
      self.raw.begin_close(error_code=wire)
      self.emit_terminal(PeerClosed(wire))
    }
  }
  WtApplied
}

///|
fn WebTransportConnection::flush_actions(self : WebTransportConnection) -> Unit {
  if self.terminal {
    return
  }
  guard self.client is Some(client) else { return }
  for action in client.take_actions() {
    self.pending_actions.push_back(action)
  }
  while !self.terminal {
    let action = match self.pending_actions.front() {
      Some(action) => action
      None => break
    }
    match self.apply_action(action) {
      WtRetry => break
      WtApplied => ignore(self.pending_actions.pop_front())
    }
  }
  if self.terminal {
    self.pending_actions.clear()
  }
}

///|
fn WebTransportConnection::translate_client_event(
  self : WebTransportConnection,
  event : @http3.Event,
) -> Unit {
  if self.terminal {
    return
  }
  match event {
    SessionOpened(protocol~, ..) =>
      if protocol != self.protocol {
        self.fail_handshake(
          "WebTransport negotiated unexpected protocol " + protocol,
        )
      } else {
        self.session_opened = true
        self.queue_event(Connected)
        self.publish_datagram_capability()
      }
    StreamStarted(stream_id~, direction~) => {
      let direction = wt_direction_from_h3(direction)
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
    StreamClosed(stream_id~) =>
      self.queue_event(StreamClosed(StreamId(stream_id)))
    Datagram(payload) => self.queue_event(Datagram(payload))
    SessionClosed(error_code~, reason~) =>
      if !self.session_opened {
        self.fail_handshake(
          if reason.is_empty() {
            "WebTransport session closed"
          } else {
            reason
          },
        )
      } else {
        let code = error_code.to_uint64().reinterpret_as_int64()
        self.emit_terminal(PeerClosed(code))
      }
  }
}

///|
fn WebTransportConnection::drain_client_events(
  self : WebTransportConnection,
) -> Unit {
  guard self.client is Some(client) else { return }
  let events = client.take_events()
  for event in events {
    self.translate_client_event(event)
  }
}

///|
fn WebTransportConnection::pump_client(self : WebTransportConnection) -> Unit {
  self.flush_actions()
  self.drain_client_events()
}

///|
fn WebTransportConnection::start_handshake(
  self : WebTransportConnection,
) -> Unit {
  self.raw_connected = true
  let alpn = self.raw.negotiated_alpn() catch { _ => None }
  match alpn {
    Some(value) =>
      if value != @protocol.http3_alpn_bytes() {
        self.fail_handshake(
          "transport negotiated " + @utf8.decode_lossy(value) + " instead of h3",
        )
        return
      }
    None => {
      self.fail_handshake("transport did not report a negotiated ALPN")
      return
    }
  }
  let control_stream = self.raw.open_uni() catch {
    error => {
      self.fail_handshake(
        "could not open the HTTP/3 control stream: " +
        wt_transport_error_message(error),
      )
      return
    }
  }
  let request_stream = self.raw.open_bidi() catch {
    error => {
      self.fail_handshake(
        "could not open the WebTransport CONNECT stream: " +
        wt_transport_error_message(error),
      )
      return
    }
  }
  self.client = Some(
    @http3.Client::new(
      control_stream,
      request_stream,
      self.authority,
      self.path,
      self.protocol,
    ),
  )
  self.flush_actions()
}

///|
fn WebTransportConnection::handle_raw_event(
  self : WebTransportConnection,
  event : Event,
) -> Unit {
  match event {
    Timeout | Connected | ShutdownComplete | StreamDropped(_, _) => ()
    Datagram(data) =>
      match self.client {
        Some(client) => {
          client.on_datagram(data)
          self.pump_client()
        }
        None => ()
      }
    DatagramSendCapabilityChanged(capability) => {
      self.last_raw_datagram_capability = Some(capability)
      self.publish_datagram_capability()
    }
    DatagramSendStateChanged(id, state) =>
      self.queue_event(DatagramSendStateChanged(id, state))
    SendCompleted(stream, canceled) =>
      if self.local_wt_streams.contains(stream.to_int64()) {
        self.queue_event(SendCompleted(stream, canceled))
      }
    StreamDataCommitted(stream) =>
      if self.local_wt_streams.contains(stream.to_int64()) {
        self.queue_event(StreamDataCommitted(stream))
      }
    PeerClosed(code) => self.emit_terminal(PeerClosed(code))
    TransportClosed(status) => self.emit_terminal(TransportClosed(status))
    AllocationFailed => self.emit_terminal(AllocationFailed)
    StreamStarted(stream, direction) =>
      if self.local_wt_streams.contains(stream.to_int64()) {
        self.queue_event(StreamStarted(stream, direction))
      } else {
        match self.client {
          Some(client) => {
            client.on_stream_started(
              stream.to_int64(),
              wt_h3_direction_from_transport(direction),
            )
            self.pump_client()
          }
          None => ()
        }
      }
    StreamData(stream, data) =>
      if self.local_wt_streams.contains(stream.to_int64()) {
        self.queue_event(StreamData(stream, data))
      } else {
        match self.client {
          Some(client) => {
            client.on_stream_data(stream.to_int64(), data)
            self.pump_client()
          }
          None => ()
        }
      }
    StreamFinished(stream) =>
      if self.local_wt_streams.contains(stream.to_int64()) {
        self.queue_event(StreamFinished(stream))
      } else {
        match self.client {
          Some(client) => {
            client.on_stream_finished(stream.to_int64())
            self.pump_client()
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
        match self.client {
          Some(client) => {
            client.on_stream_reset(
              stream.to_int64(),
              code.reinterpret_as_uint64(),
            )
            self.pump_client()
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
        match self.client {
          Some(client) => {
            client.on_send_stopped(
              stream.to_int64(),
              code.reinterpret_as_uint64(),
            )
            self.pump_client()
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
        match self.client {
          Some(client) => {
            client.on_stream_closed(id)
            self.pump_client()
          }
          None => ()
        }
      }
    }
  }
}

///|
fn WebTransportConnection::process_raw_event(
  self : WebTransportConnection,
  event : Event,
) -> Unit {
  if self.terminal {
    return
  }
  match event {
    Connected => if !self.raw_connected { self.start_handshake() }
    Timeout => ()
    _ =>
      if !self.raw_connected {
        match event {
          PeerClosed(code) => self.emit_terminal(PeerClosed(code))
          TransportClosed(status) => self.emit_terminal(TransportClosed(status))
          AllocationFailed => self.emit_terminal(AllocationFailed)
          _ => ()
        }
      } else {
        self.handle_raw_event(event)
      }
  }
}

///|
/// Block for the next application transport event, or return `Timeout`.
/// `Connected` is reported once the WebTransport session is established.
pub fn WebTransportConnection::next_event(
  self : WebTransportConnection,
  timeout_ms : Int32,
) -> Event raise TransportError {
  self.pump_client()
  let deadline : UInt64? = if timeout_ms < 0 {
    None
  } else {
    Some(monotonic_now_ms() + timeout_ms.to_uint64())
  }
  while true {
    match self.events.pop_front() {
      Some(event) => return event
      None => ()
    }
    match self.handshake_error {
      Some(reason) => raise TransportError(reason)
      None => ()
    }
    if self.terminal {
      raise ConnectionClosed
    }
    let wait : Int32 = match deadline {
      None => -1
      Some(end) => {
        let now = monotonic_now_ms()
        if now >= end {
          0
        } else {
          let remaining = end - now
          if remaining > 2147483647UL {
            2147483647
          } else {
            remaining.to_int()
          }
        }
      }
    }
    let raw_event = self.raw.next_event(wait)
    match raw_event {
      Timeout => return Timeout
      _ => {
        self.process_raw_event(raw_event)
        self.pump_client()
      }
    }
  }
  Timeout
}

///|
/// The ALPN selected by TLS, `h3` after the QUIC handshake completes.
pub fn WebTransportConnection::negotiated_alpn(
  self : WebTransportConnection,
) -> Bytes? raise TransportError {
  if !self.raw_connected {
    return None
  }
  self.raw.negotiated_alpn()
}

///|
/// The WebTransport application protocol selected by the server, or `None`
/// before the session is established.
pub fn WebTransportConnection::negotiated_protocol(
  self : WebTransportConnection,
) -> String? {
  match self.client {
    Some(client) => client.negotiated_protocol()
    None => None
  }
}

///|
/// The MoQ version offered for WebTransport `WT-Protocol` negotiation.
pub fn WebTransportConnection::offered_version(
  self : WebTransportConnection,
) -> @protocol.Version {
  self.version
}

///|
/// The MoQ version selected by `WT-Protocol` negotiation, or `None` before
/// the session is established and after it closes. The TLS ALPN stays `h3`;
/// callers select the MoQ session version from this value, not the ALPN.
pub fn WebTransportConnection::negotiated_version(
  self : WebTransportConnection,
) -> @protocol.Version? {
  if self.session_established() {
    Some(self.version)
  } else {
    None
  }
}

///|
/// Whether the WebTransport session is established.
pub fn WebTransportConnection::session_established(
  self : WebTransportConnection,
) -> Bool {
  self.session_opened && !self.terminal
}

///|
/// Client Initial Destination Connection ID, when the transport exposes it.
pub fn WebTransportConnection::initial_destination_connection_id(
  self : WebTransportConnection,
) -> Bytes? raise TransportError {
  self.raw.initial_destination_connection_id()
}

///|
/// Latest WebTransport datagram capability. Disabled until the session is
/// established and the server enabled HTTP Datagrams; `max_length` excludes
/// the Quarter Stream ID prefix.
pub fn WebTransportConnection::datagram_send_capability(
  self : WebTransportConnection,
) -> DatagramSendCapability {
  self.adjusted_datagram_capability(self.raw_datagram_capability())
}

///|
fn WebTransportConnection::close_webtransport_session_before_raw(
  self : WebTransportConnection,
  code : Int64,
) -> Unit {
  if self.close_sent {
    return
  }
  guard self.client is Some(client) else { return }
  if self.terminal || !client.session_established() {
    return
  }
  self.close_sent = true
  client.close_webtransport_session(
    @http3.moq_code_to_application_error_code(code),
    "",
  )
  self.flush_actions()
}

///|
/// Close the WebTransport session and the underlying QUIC connection, waiting
/// for shutdown to complete. Sends a CLOSE_WEBTRANSPORT_SESSION capsule and
/// FIN when the session is established.
pub fn WebTransportConnection::close(
  self : WebTransportConnection,
  error_code~ : Int64 = 0,
) -> Unit {
  self.close_webtransport_session_before_raw(error_code)
  self.session_opened = false
  self.terminal = true
  self.raw.close(error_code~)
}

///|
/// Close immediately, waiting for the transport shutdown to complete.
pub fn WebTransportConnection::close_connection_now(
  self : WebTransportConnection,
  code : Int64,
) -> Unit {
  self.close_webtransport_session_before_raw(code)
  self.session_opened = false
  self.terminal = true
  self.raw.close(error_code=code)
}

///|
pub impl ConnectionOps for WebTransportConnection with fn stream_capacity(self) {
  if !self.session_opened || self.terminal {
    return false
  }
  self.raw.has_stream_capacity()
}

///|
pub impl ConnectionOps for WebTransportConnection with fn open_uni_stream(self) {
  let session_id = self.require_session_id()
  let stream = self.raw.open_uni()
  self.local_wt_streams[stream] = WtPending(
    @http3.webtransport_uni_preamble(session_id),
  )
  stream
}

///|
pub impl ConnectionOps for WebTransportConnection with fn open_bidi_stream(self) {
  let session_id = self.require_session_id()
  let stream = self.raw.open_bidi()
  self.local_wt_streams[stream] = WtPending(
    @http3.webtransport_bidi_preamble(session_id),
  )
  stream
}

///|
pub impl ConnectionOps for WebTransportConnection with fn send_bytes(
  self,
  stream,
  bytes,
  fin,
) {
  ignore(self.require_session_id())
  match self.local_wt_streams.get(stream) {
    Some(WtPending(preamble)) => {
      let payload = preamble + bytes
      self.raw.send(stream, payload, fin~)
      self.local_wt_streams[stream] = WtSent
    }
    _ => self.raw.send(stream, bytes, fin~)
  }
}

///|
pub impl ConnectionOps for WebTransportConnection with fn send_datagram_bytes(
  self,
  bytes,
) {
  let session_id = self.require_session_id()
  let capability = self.datagram_send_capability()
  if !capability.enabled {
    raise DatagramSendUnavailable
  }
  if bytes.length() > capability.max_length {
    raise DatagramTooLarge(bytes.length(), capability.max_length)
  }
  let payload = @http3.http_datagram_prefix(session_id) + bytes
  self.raw.send_datagram(payload)
}

///|
pub impl ConnectionOps for WebTransportConnection with fn abort_send_stream(
  self,
  stream,
  code,
) {
  ignore(self.require_session_id())
  self.raw.abort_send(stream, @http3.moq_code_to_webtransport_error_code(code))
}

///|
pub impl ConnectionOps for WebTransportConnection with fn stop_receiving_stream(
  self,
  stream,
  code,
) {
  ignore(self.require_session_id())
  self.raw.stop_receiving(
    stream,
    @http3.moq_code_to_webtransport_error_code(code),
  )
}

///|
pub impl ConnectionOps for WebTransportConnection with fn close_connection(
  self,
  code,
) {
  self.close_webtransport_session_before_raw(code)
  self.session_opened = false
  self.terminal = true
  // The QUIC application close code mirrors the MoQ close code so native
  // peers can observe it; the WebTransport CLOSE capsule already carries the
  // 32-bit application code.
  self.raw.begin_close(error_code=code)
}

///|
pub impl ConnectionOps for WebTransportConnection with fn poll_close_connection(
  self,
  now_ms,
  timeout_ms,
) {
  let released = self.raw.poll_close(now_ms, timeout_ms)
  if released {
    self.local_wt_streams.clear()
  }
  released
}

///|
pub impl ConnectionOps for WebTransportConnection with fn on_close(
  self,
  observer,
) {
  self.raw.add_close_observer(observer)
}

///|
pub impl NativeConnectionOps for WebTransportConnection with fn next_event(
  self,
  timeout_ms,
) {
  self.next_event(timeout_ms)
}

///|
pub impl NativeConnectionOps for WebTransportConnection with fn offered_version(
  self,
) {
  self.offered_version()
}

///|
pub impl NativeConnectionOps for WebTransportConnection with fn negotiated_alpn(
  self,
) {
  self.negotiated_alpn()
}

///|
pub impl NativeConnectionOps for WebTransportConnection with fn negotiated_version(
  self,
) {
  self.negotiated_version()
}

///|
pub impl NativeConnectionOps for WebTransportConnection with fn datagram_send_capability(
  self,
) {
  self.datagram_send_capability()
}

///|
pub impl NativeConnectionOps for WebTransportConnection with fn close_connection_now(
  self,
  code,
) {
  self.close_connection_now(code)
}
