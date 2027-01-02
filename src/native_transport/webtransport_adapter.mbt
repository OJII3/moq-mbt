///|
#warnings("-missing_doc")
#derive(Debug, Eq)
pub(all) enum WebTransportRole {
  ClientRole
  ServerRole
}

///|
priv enum WtLocalStreamState {
  WtPending(Bytes)
  WtSent
}

///|
priv enum WtEndpoint {
  WtClient(@http3.Client)
  WtServer(@http3.Server)
}

///|
fn wt_disabled_datagram_capability() -> DatagramSendCapability {
  { enabled: false, max_length: 0, }
}

///|
fn wt_transport_error_message(error : TransportError) -> String {
  match error {
    TransportError(message) => message
    WebTransportFrame(error) => error.message()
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
    StreamDirection::.. => Unidirectional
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
/// Shared WebTransport-over-HTTP/3 connection state machine used by the native
/// client (`WebTransportConnection`) and the relay server adapter
/// (`native_relay.NativeConnection`). It owns the HTTP/3 endpoint, the
/// WebTransport stream preamble map, datagram capability adjustment, action
/// retry queue (the HTTP/3 action queue itself), and local-versus-peer close
/// classification. Role-specific policy is limited to handshake setup, the
/// protocol check on `SessionOpened`, and peer-stream tracking.
#warnings("-pub_struct_all_private")
pub struct WebTransportAdapter {
  priv role : WebTransportRole
  priv raw : Connection
  priv config : TransportConfig
  priv authority : String
  priv path : String
  priv offered_protocol : String
  priv mut raw_connected : Bool
  priv mut endpoint : WtEndpoint?
  priv mut session_opened : Bool
  priv mut terminal : Bool
  priv mut close_sent : Bool
  priv mut handshake_error : String?
  priv mut session_id : Int64?
  priv mut session_protocol : String?
  priv events : @deque.Deque[Event]
  priv local_wt_streams : Map[Int64, WtLocalStreamState]
  priv peer_wt_streams : Map[Int64, StreamDirection]
  priv mut last_raw_datagram_capability : DatagramSendCapability?
  priv mut last_emitted_datagram_capability : DatagramSendCapability?
}

///|
/// Create a client-role adapter. `protocol` is the offered WebTransport
/// `WT-Protocol`; the TLS ALPN must be `h3`.
pub fn WebTransportAdapter::new_client(
  raw : Connection,
  authority : String,
  path : String,
  protocol : String,
  config : TransportConfig,
) -> WebTransportAdapter {
  {
    role: ClientRole,
    raw,
    config,
    authority,
    path,
    offered_protocol: protocol,
    raw_connected: false,
    endpoint: None,
    session_opened: false,
    terminal: false,
    close_sent: false,
    handshake_error: None,
    session_id: None,
    session_protocol: None,
    events: @deque.from_array([]),
    local_wt_streams: {},
    peer_wt_streams: {},
    last_raw_datagram_capability: None,
    last_emitted_datagram_capability: None,
  }
}

///|
/// Create a server-role adapter for an already-connected raw QUIC connection
/// that negotiated `h3`. `control_stream` is the server's HTTP/3 control stream.
pub fn WebTransportAdapter::new_server(
  raw : Connection,
  control_stream : Int64,
  offered_protocol : String,
  config : TransportConfig,
  initial_capability~ : DatagramSendCapability? = None,
) -> WebTransportAdapter {
  {
    role: ServerRole,
    raw,
    config,
    authority: "",
    path: "",
    offered_protocol,
    raw_connected: true,
    endpoint: Some(
      WtServer(@http3.Server::new(control_stream, protocols=[offered_protocol])),
    ),
    session_opened: false,
    terminal: false,
    close_sent: false,
    handshake_error: None,
    session_id: None,
    session_protocol: None,
    events: @deque.from_array([]),
    local_wt_streams: {},
    peer_wt_streams: {},
    last_raw_datagram_capability: initial_capability,
    last_emitted_datagram_capability: None,
  }
}

///|
fn WebTransportAdapter::queue_event(
  self : WebTransportAdapter,
  event : Event,
) -> Unit {
  self.events.push_back(event)
}

///|
fn WebTransportAdapter::emit_terminal(
  self : WebTransportAdapter,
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
fn WebTransportAdapter::fail_handshake(
  self : WebTransportAdapter,
  reason : String,
) -> Unit {
  if self.handshake_error is None {
    self.handshake_error = Some(reason)
  }
  self.terminal = true
  self.session_opened = false
  self.raw.begin_close(error_code=0L)
}

///|
fn WebTransportAdapter::close_with_terminal(
  self : WebTransportAdapter,
  code : Int64,
) -> Unit {
  self.raw.begin_close(error_code=code)
  self.emit_terminal(LocalClosed(code))
}

///|
/// Whether the WebTransport session is established.
pub fn WebTransportAdapter::session_established(
  self : WebTransportAdapter,
) -> Bool {
  self.session_opened && !self.terminal
}

///|
/// The ALPN selected by TLS, or `None` before the QUIC handshake completes.
pub fn WebTransportAdapter::negotiated_alpn(
  self : WebTransportAdapter,
) -> Bytes? raise TransportError {
  if !self.raw_connected {
    return None
  }
  self.raw.negotiated_alpn()
}

///|
/// The WebTransport `WT-Protocol` selected by the peer, or `None` before the
/// session is established.
pub fn WebTransportAdapter::negotiated_protocol(
  self : WebTransportAdapter,
) -> String? {
  if !self.session_established() {
    return None
  }
  self.session_protocol
}

///|
/// The MoQ version selected by `WT-Protocol` negotiation.
pub fn WebTransportAdapter::negotiated_version(
  self : WebTransportAdapter,
) -> @protocol.Version? {
  match self.negotiated_protocol() {
    Some(protocol) => @protocol.version_from_alpn(protocol)
    None => None
  }
}

///|
/// The accepted WebTransport session ID, or `None` before establishment.
pub fn WebTransportAdapter::session_id(self : WebTransportAdapter) -> Int64? {
  match self.endpoint {
    Some(ep) =>
      if self.session_opened && !self.terminal {
        match ep.session_id() {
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
/// Handshake failure reason, if the adapter failed during setup.
pub fn WebTransportAdapter::handshake_error(
  self : WebTransportAdapter,
) -> String? {
  self.handshake_error
}

///|
/// Whether the adapter has reached a terminal state.
pub fn WebTransportAdapter::is_terminal(self : WebTransportAdapter) -> Bool {
  self.terminal
}

///|
/// Whether the QUIC handshake completed.
pub fn WebTransportAdapter::raw_connected(self : WebTransportAdapter) -> Bool {
  self.raw_connected
}

///|
fn WtEndpoint::take_events(self : WtEndpoint) -> Array[@http3.Event] {
  match self {
    WtClient(client) => client.take_events()
    WtServer(server) => server.take_events()
  }
}

///|
fn WtEndpoint::action_count(self : WtEndpoint) -> Int32 {
  match self {
    WtClient(client) => client.action_count()
    WtServer(server) => server.action_count()
  }
}

///|
fn WtEndpoint::peek_action(self : WtEndpoint) -> @http3.Action? {
  match self {
    WtClient(client) => client.peek_action()
    WtServer(server) => server.peek_action()
  }
}

///|
fn WtEndpoint::pop_action(self : WtEndpoint) -> @http3.Action? {
  match self {
    WtClient(client) => client.pop_action()
    WtServer(server) => server.pop_action()
  }
}

///|
fn WtEndpoint::on_datagram(self : WtEndpoint, data : Bytes) -> Unit {
  match self {
    WtClient(client) => client.on_datagram(data)
    WtServer(server) => server.on_datagram(data)
  }
}

///|
fn WtEndpoint::on_stream_started(
  self : WtEndpoint,
  id : Int64,
  direction : @http3.StreamDirection,
) -> Unit {
  match self {
    WtClient(client) => client.on_stream_started(id, direction)
    WtServer(server) => server.on_stream_started(id, direction)
  }
}

///|
fn WtEndpoint::on_stream_data(
  self : WtEndpoint,
  id : Int64,
  data : Bytes,
) -> Unit {
  match self {
    WtClient(client) => client.on_stream_data(id, data)
    WtServer(server) => server.on_stream_data(id, data)
  }
}

///|
fn WtEndpoint::on_stream_finished(self : WtEndpoint, id : Int64) -> Unit {
  match self {
    WtClient(client) => client.on_stream_finished(id)
    WtServer(server) => server.on_stream_finished(id)
  }
}

///|
fn WtEndpoint::on_stream_reset(
  self : WtEndpoint,
  id : Int64,
  code : UInt64,
) -> Unit {
  match self {
    WtClient(client) => client.on_stream_reset(id, code)
    WtServer(server) => server.on_stream_reset(id, code)
  }
}

///|
fn WtEndpoint::on_send_stopped(
  self : WtEndpoint,
  id : Int64,
  code : UInt64,
) -> Unit {
  match self {
    WtClient(client) => client.on_send_stopped(id, code)
    WtServer(server) => server.on_send_stopped(id, code)
  }
}

///|
fn WtEndpoint::on_stream_closed(self : WtEndpoint, id : Int64) -> Unit {
  match self {
    WtClient(client) => client.on_stream_closed(id)
    WtServer(server) => server.on_stream_closed(id)
  }
}

///|
fn WtEndpoint::datagrams_enabled(self : WtEndpoint) -> Bool {
  match self {
    WtClient(client) => client.datagrams_enabled()
    WtServer(server) => server.datagrams_enabled()
  }
}

///|
fn WtEndpoint::session_id(self : WtEndpoint) -> Int64? {
  match self {
    WtClient(client) => client.session_id()
    WtServer(server) => server.session_id()
  }
}

///|
fn WtEndpoint::session_established(self : WtEndpoint) -> Bool {
  match self {
    WtClient(client) => client.session_established()
    WtServer(server) => server.session_established()
  }
}

///|
fn WtEndpoint::close_webtransport_session(
  self : WtEndpoint,
  error_code : UInt32,
  reason : String,
) -> Unit {
  match self {
    WtClient(client) => client.close_webtransport_session(error_code, reason)
    WtServer(server) => server.close_webtransport_session(error_code, reason)
  }
}

///|
fn WebTransportAdapter::raw_datagram_capability(
  self : WebTransportAdapter,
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
fn WebTransportAdapter::adjusted_datagram_capability(
  self : WebTransportAdapter,
  capability : DatagramSendCapability,
) -> DatagramSendCapability {
  if !self.session_opened || self.terminal {
    return wt_disabled_datagram_capability()
  }
  let ep = match self.endpoint {
    Some(ep) => ep
    None => return wt_disabled_datagram_capability()
  }
  if !ep.datagrams_enabled() {
    return wt_disabled_datagram_capability()
  }
  let session_id = match ep.session_id() {
    Some(id) => id
    None => return wt_disabled_datagram_capability()
  }
  if !capability.enabled {
    return wt_disabled_datagram_capability()
  }
  let prefix = match @http3.http_datagram_prefix(session_id) {
    Ok(prefix) => prefix
    Err(_) => return wt_disabled_datagram_capability()
  }
  let prefix_length = prefix.length()
  let max_length = capability.max_length - prefix_length
  if max_length > 0 {
    { enabled: true, max_length, }
  } else {
    wt_disabled_datagram_capability()
  }
}

///|
fn WebTransportAdapter::publish_datagram_capability(
  self : WebTransportAdapter,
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
/// Latest WebTransport datagram capability. Disabled until the session is
/// established and the server enabled HTTP Datagrams; `max_length` excludes the
/// Quarter Stream ID prefix.
pub fn WebTransportAdapter::datagram_send_capability(
  self : WebTransportAdapter,
) -> DatagramSendCapability {
  self.adjusted_datagram_capability(self.raw_datagram_capability())
}

///|
fn WebTransportAdapter::handle_action_error(
  self : WebTransportAdapter,
  action : @http3.Action,
  error : TransportError,
) -> WtActionApplyResult {
  match classify_wt_action_error(action, error) {
    WtRetryAction => WtRetry
    WtIgnoreAction => WtApplied
    WtFatalAction => {
      match error {
        ConnectionClosed | ServerClosed => self.emit_terminal(LocalClosed(0))
        _ => self.close_with_terminal(0)
      }
      WtApplied
    }
  }
}

///|
fn WebTransportAdapter::apply_action(
  self : WebTransportAdapter,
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
      self.emit_terminal(LocalClosed(wire))
    }
  }
  WtApplied
}

///|
/// Retry queued HTTP/3 actions from the front of the HTTP/3 action queue.
/// The queue is bounded by `TransportConfig::max_pending_actions`; exceeding
/// the bound fails the connection closed instead of buffering without limit.
fn WebTransportAdapter::flush_actions(self : WebTransportAdapter) -> Unit {
  if self.terminal {
    return
  }
  guard self.endpoint is Some(ep) else { return }
  while !self.terminal {
    if ep.action_count() > self.config.max_pending_actions {
      self.close_with_terminal(0)
      return
    }
    match ep.peek_action() {
      Some(action) =>
        match self.apply_action(action) {
          WtRetry => break
          WtApplied => ignore(ep.pop_action())
        }
      None => break
    }
  }
}

///|
fn WebTransportAdapter::translate_endpoint_event(
  self : WebTransportAdapter,
  event : @http3.Event,
) -> Unit {
  if self.terminal {
    return
  }
  match event {
    SessionOpened(protocol~, ..) =>
      if protocol != self.offered_protocol {
        match self.role {
          ClientRole =>
            self.fail_handshake(
              "WebTransport negotiated unexpected protocol " + protocol,
            )
          ServerRole => self.close_with_terminal(0)
        }
      } else {
        let session_id = match event {
          SessionOpened(session_id~, ..) => session_id
          _ => 0L
        }
        self.session_id = Some(session_id)
        self.session_protocol = Some(protocol)
        self.session_opened = true
        self.queue_event(Connected)
        self.publish_datagram_capability()
      }
    StreamStarted(stream_id~, direction~) => {
      let direction = wt_direction_from_h3(direction)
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
          webtransport_error_code_to_moq_code(code),
        ),
      )
    SendStopped(stream_id~, code~) =>
      self.queue_event(
        SendStopped(
          StreamId(stream_id),
          webtransport_error_code_to_moq_code(code),
        ),
      )
    StreamClosed(stream_id~) => {
      self.peer_wt_streams.remove(stream_id)
      self.queue_event(StreamClosed(StreamId(stream_id)))
    }
    Datagram(payload) => self.queue_event(Datagram(payload))
    SessionClosed(error_code~, reason~, local_close~) =>
      if !self.session_opened && self.role is ClientRole {
        self.fail_handshake(
          if reason.is_empty() {
            "WebTransport session closed"
          } else {
            reason
          },
        )
      } else {
        let code = error_code.to_uint64().reinterpret_as_int64()
        if local_close || self.close_sent {
          if !self.close_sent {
            self.close_with_terminal(code)
          } else {
            self.emit_terminal(LocalClosed(code))
          }
        } else {
          self.emit_terminal(PeerClosed(code))
        }
      }
  }
}

///|
fn WebTransportAdapter::drain_endpoint_events(
  self : WebTransportAdapter,
) -> Unit {
  guard self.endpoint is Some(ep) else { return }
  let events = ep.take_events()
  for event in events {
    self.translate_endpoint_event(event)
  }
}

///|
/// Drain HTTP/3 output actions and input events once.
pub fn WebTransportAdapter::pump(self : WebTransportAdapter) -> Unit {
  self.flush_actions()
  self.drain_endpoint_events()
}

///|
fn WebTransportAdapter::is_known_wt_stream(
  self : WebTransportAdapter,
  stream : Int64,
) -> Bool {
  self.local_wt_streams.contains(stream) ||
  self.peer_wt_streams.contains(stream)
}

///|
fn WebTransportAdapter::handle_raw_event(
  self : WebTransportAdapter,
  event : Event,
) -> Unit {
  match event {
    Timeout | Connected | ShutdownComplete | StreamDropped(_, _) => ()
    Datagram(data) =>
      match self.endpoint {
        Some(ep) => {
          ep.on_datagram(data)
          self.pump()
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
      if self.is_known_wt_stream(stream.to_int64()) {
        self.queue_event(SendCompleted(stream, canceled))
      }
    StreamDataCommitted(stream) =>
      if self.is_known_wt_stream(stream.to_int64()) {
        self.queue_event(StreamDataCommitted(stream))
      }
    PeerClosed(code) => self.emit_terminal(PeerClosed(code))
    LocalClosed(code) => self.emit_terminal(LocalClosed(code))
    TransportClosed(status) => self.emit_terminal(TransportClosed(status))
    TransportFailed(error) => self.emit_terminal(TransportFailed(error))
    AllocationFailed => self.emit_terminal(AllocationFailed)
    StreamStarted(stream, direction) =>
      if self.local_wt_streams.contains(stream.to_int64()) {
        self.queue_event(StreamStarted(stream, direction))
      } else {
        match self.endpoint {
          Some(ep) => {
            ep.on_stream_started(
              stream.to_int64(),
              wt_h3_direction_from_transport(direction),
            )
            self.pump()
          }
          None => ()
        }
      }
    StreamData(stream, data) =>
      if self.local_wt_streams.contains(stream.to_int64()) {
        self.queue_event(StreamData(stream, data))
      } else {
        match self.endpoint {
          Some(ep) => {
            ep.on_stream_data(stream.to_int64(), data)
            self.pump()
          }
          None => ()
        }
      }
    StreamFinished(stream) =>
      if self.local_wt_streams.contains(stream.to_int64()) {
        self.queue_event(StreamFinished(stream))
      } else {
        match self.endpoint {
          Some(ep) => {
            ep.on_stream_finished(stream.to_int64())
            self.pump()
          }
          None => ()
        }
      }
    StreamReset(stream, code) =>
      if self.local_wt_streams.contains(stream.to_int64()) {
        self.queue_event(
          StreamReset(
            stream,
            webtransport_error_code_to_moq_code(code.reinterpret_as_uint64()),
          ),
        )
      } else {
        match self.endpoint {
          Some(ep) => {
            ep.on_stream_reset(stream.to_int64(), code.reinterpret_as_uint64())
            self.pump()
          }
          None => ()
        }
      }
    SendStopped(stream, code) =>
      if self.local_wt_streams.contains(stream.to_int64()) {
        self.queue_event(
          SendStopped(
            stream,
            webtransport_error_code_to_moq_code(code.reinterpret_as_uint64()),
          ),
        )
      } else {
        match self.endpoint {
          Some(ep) => {
            ep.on_send_stopped(stream.to_int64(), code.reinterpret_as_uint64())
            self.pump()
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
        self.peer_wt_streams.remove(id)
        match self.endpoint {
          Some(ep) => {
            ep.on_stream_closed(id)
            self.pump()
          }
          None => ()
        }
      }
    }
  }
}

///|
fn WebTransportAdapter::start_client_handshake(
  self : WebTransportAdapter,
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
  self.endpoint = Some(
    WtClient(
      @http3.Client::new(
        control_stream,
        request_stream,
        self.authority,
        self.path,
        self.offered_protocol,
      ),
    ),
  )
  self.flush_actions()
}

///|
fn WebTransportAdapter::process_raw_event(
  self : WebTransportAdapter,
  event : Event,
) -> Unit {
  if self.terminal {
    return
  }
  match event {
    Connected =>
      if !self.raw_connected && self.role is ClientRole {
        self.start_client_handshake()
      }
    Timeout => ()
    _ =>
      if !self.raw_connected {
        match event {
          PeerClosed(code) => self.emit_terminal(PeerClosed(code))
          LocalClosed(code) => self.emit_terminal(LocalClosed(code))
          TransportClosed(status) => self.emit_terminal(TransportClosed(status))
          TransportFailed(error) => self.emit_terminal(TransportFailed(error))
          AllocationFailed => self.emit_terminal(AllocationFailed)
          _ => ()
        }
      } else {
        self.handle_raw_event(event)
      }
  }
}

///|
/// Feed one raw transport event to the adapter after the QUIC handshake.
pub fn WebTransportAdapter::on_raw_event(
  self : WebTransportAdapter,
  event : Event,
) -> Unit {
  self.process_raw_event(event)
}

///|
/// Block for the next application transport event, or return `Timeout`.
/// `Connected` is reported once the WebTransport session is established.
pub fn WebTransportAdapter::next_event(
  self : WebTransportAdapter,
  timeout_ms : Int32,
) -> Event raise TransportError {
  self.pump()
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
        self.pump()
      }
    }
  }
  Timeout
}

///|
/// Client Initial Destination Connection ID, when the transport exposes it.
pub fn WebTransportAdapter::initial_destination_connection_id(
  self : WebTransportAdapter,
) -> Bytes? raise TransportError {
  self.raw.initial_destination_connection_id()
}

///|
fn WebTransportAdapter::require_session_id(
  self : WebTransportAdapter,
) -> Int64 raise TransportError {
  if !self.session_opened || self.terminal {
    raise ConnectionClosed
  }
  match self.endpoint {
    Some(ep) =>
      if ep.session_established() {
        match ep.session_id() {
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
fn WebTransportAdapter::close_webtransport_session_before_raw(
  self : WebTransportAdapter,
  code : Int64,
) -> Unit {
  if self.close_sent {
    return
  }
  guard self.endpoint is Some(ep) else { return }
  if self.terminal || !ep.session_established() {
    return
  }
  self.close_sent = true
  ep.close_webtransport_session(moq_code_to_application_error_code(code), "")
  self.flush_actions()
}

///|
/// Close the WebTransport session and the underlying QUIC connection, waiting
/// for shutdown to complete.
pub fn WebTransportAdapter::close(
  self : WebTransportAdapter,
  error_code~ : Int64 = 0,
  clock~ : () -> UInt64 = fn() { monotonic_now_ms() },
) -> Unit {
  self.close_webtransport_session_before_raw(error_code)
  self.session_opened = false
  self.terminal = true
  self.raw.close(error_code~, clock~)
}

///|
/// Close immediately, waiting for the transport shutdown to complete.
pub fn WebTransportAdapter::close_connection_now(
  self : WebTransportAdapter,
  code : Int64,
) -> Unit {
  self.close_webtransport_session_before_raw(code)
  self.session_opened = false
  self.terminal = true
  self.raw.close(error_code=code)
}

///|
/// Whether the transport has stream capacity and the session is open.
pub fn WebTransportAdapter::stream_capacity(
  self : WebTransportAdapter,
) -> Bool raise TransportError {
  if !self.session_opened || self.terminal {
    return false
  }
  self.raw.has_stream_capacity()
}

///|
/// Open a local unidirectional WebTransport stream and queue its preamble.
pub fn WebTransportAdapter::open_uni_stream(
  self : WebTransportAdapter,
) -> Int64 raise TransportError {
  let session_id = self.require_session_id()
  let preamble = match @http3.webtransport_uni_preamble(session_id) {
    Ok(preamble) => preamble
    Err(error) => raise WebTransportFrame(error)
  }
  let stream = self.raw.open_uni()
  self.local_wt_streams[stream] = WtPending(preamble)
  stream
}

///|
/// Open a local bidirectional WebTransport stream and queue its preamble.
pub fn WebTransportAdapter::open_bidi_stream(
  self : WebTransportAdapter,
) -> Int64 raise TransportError {
  let session_id = self.require_session_id()
  let preamble = match @http3.webtransport_bidi_preamble(session_id) {
    Ok(preamble) => preamble
    Err(error) => raise WebTransportFrame(error)
  }
  let stream = self.raw.open_bidi()
  self.local_wt_streams[stream] = WtPending(preamble)
  stream
}

///|
/// Send bytes on a local stream, prefixing the WebTransport preamble once.
pub fn WebTransportAdapter::send_bytes(
  self : WebTransportAdapter,
  stream : Int64,
  bytes : Bytes,
  fin~ : Bool,
) -> Unit raise TransportError {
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
/// Send one datagram with the Quarter Stream ID prefix.
pub fn WebTransportAdapter::send_datagram_bytes(
  self : WebTransportAdapter,
  bytes : Bytes,
) -> DatagramSendId raise TransportError {
  let session_id = self.require_session_id()
  let capability = self.datagram_send_capability()
  if !capability.enabled {
    raise DatagramSendUnavailable
  }
  if bytes.length() > capability.max_length {
    raise DatagramTooLarge(bytes.length(), capability.max_length)
  }
  let prefix = match @http3.http_datagram_prefix(session_id) {
    Ok(prefix) => prefix
    Err(error) => raise WebTransportFrame(error)
  }
  let payload = prefix + bytes
  self.raw.send_datagram(payload)
}

///|
/// Abort a stream send with the WebTransport application error range.
pub fn WebTransportAdapter::abort_send_stream(
  self : WebTransportAdapter,
  stream : Int64,
  code : Int64,
) -> Unit raise TransportError {
  ignore(self.require_session_id())
  self.raw.abort_send(stream, moq_code_to_webtransport_error_code(code))
}

///|
/// Stop receiving a stream with the WebTransport application error range.
pub fn WebTransportAdapter::stop_receiving_stream(
  self : WebTransportAdapter,
  stream : Int64,
  code : Int64,
) -> Unit raise TransportError {
  ignore(self.require_session_id())
  self.raw.stop_receiving(stream, moq_code_to_webtransport_error_code(code))
}

///|
/// Begin closing: send the WebTransport close capsule, then the QUIC close.
pub fn WebTransportAdapter::close_connection(
  self : WebTransportAdapter,
  code : Int64,
) -> Unit {
  self.close_webtransport_session_before_raw(code)
  self.session_opened = false
  self.terminal = true
  self.raw.begin_close(error_code=code)
}

///|
/// Advance a begun close and report whether the transport is released.
pub fn WebTransportAdapter::poll_close_connection(
  self : WebTransportAdapter,
  now_ms : UInt64,
  timeout_ms : UInt64,
) -> Bool {
  let released = self.raw.poll_close(now_ms, timeout_ms)
  if released {
    self.local_wt_streams.clear()
    self.peer_wt_streams.clear()
  }
  released
}

///|
/// Register a close observer on the raw connection.
pub fn WebTransportAdapter::on_close(
  self : WebTransportAdapter,
  observer : () -> Unit,
) -> Unit {
  self.raw.add_close_observer(observer)
}
