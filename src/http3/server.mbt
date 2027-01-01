///|
#warnings("-missing_doc")
#derive(Debug, Eq)
pub(all) enum StreamDirection {
  Unidirectional
  Bidirectional
}

///|
/// Action for the relay adapter to apply to the raw QUIC connection.
///
/// Codes are passed through unchanged.
#derive(Debug, Eq)
pub(all) enum Action {
  Send(stream_id~ : Int64, data~ : Bytes, fin~ : Bool)
  ResetStream(stream_id~ : Int64, code~ : UInt64)
  StopSending(stream_id~ : Int64, code~ : UInt64)
  CloseConnection(code~ : UInt64)
}

///|
/// Event emitted by the HTTP/3 connection for the relay adapter.
///
/// `Stream*` events describe WebTransport data streams only; HTTP/3 control
/// streams, QPACK streams, and the CONNECT request stream are never reported
/// as stream events. `Datagram` carries the WebTransport payload with the HTTP
/// Datagram prefix removed.
#derive(Debug, Eq)
pub(all) enum Event {
  SessionOpened(
    session_id~ : Int64,
    protocol~ : String,
    path~ : String,
    authority~ : String,
  )
  StreamStarted(stream_id~ : Int64, direction~ : StreamDirection)
  StreamData(stream_id~ : Int64, data~ : Bytes)
  StreamFinished(stream_id~ : Int64)
  StreamReset(stream_id~ : Int64, code~ : UInt64)
  SendStopped(stream_id~ : Int64, code~ : UInt64)
  StreamClosed(stream_id~ : Int64)
  Datagram(Bytes)
  /// `local_close` is true when this endpoint closed the session locally (for
  /// example a protocol error or `close_webtransport_session`); peer-initiated
  /// closes leave it false. Adapters must report local closes as
  /// `LocalClosed` and peer closes as `PeerClosed`.
  SessionClosed(error_code~ : UInt32, reason~ : String, local_close~ : Bool)
}

///|
/// Minimal HTTP/3 WebTransport-over-HTTP/3 draft-02 server core.
///
/// The adapter feeds QUIC stream and datagram events through the `on_*`
/// methods and applies the returned actions. `new` immediately queues the
/// server control stream (type 0x00) and the HTTP/3 SETTINGS frame. The
/// stream, capsule, and close state machine is shared with `Client` in
/// `core.mbt`; this type only supplies the server role policy.
#warnings("-pub_struct_all_private")
pub struct Server {
  priv core : WtCore
}

///|
/// Create the server.
///
/// `control_stream_id` must be a server-initiated unidirectional QUIC stream
/// ID chosen by the adapter. `protocols` lists the WebTransport
/// subprotocols this server accepts in `WT-Protocol` negotiation; an empty
/// list rejects every extended CONNECT request.
pub fn Server::new(
  control_stream_id : Int64,
  protocols~ : Array[String] = [],
) -> Server {
  let core = WtCore::{
    role: WtServer,
    actions: [],
    events: [],
    streams: [],
    peer_control_stream_id: None,
    session_state: SessionIdle,
    session_stream_id: None,
    buffered_stream_count: 0,
    buffered_total_bytes: 0,
    connection_closed: false,
    peer_settings_received: false,
    peer_enable_webtransport: false,
    peer_h3_datagram: false,
    request_stream_id: 0L,
    authority: "",
    path: "",
    protocol: "",
    request_sent: false,
    protocols,
  }
  core.actions.push(
    Send(
      stream_id=control_stream_id,
      data=server_control_stream_bytes(),
      fin=false,
    ),
  )
  { core, }
}

///|
/// Return and clear queued actions.
pub fn Server::take_actions(self : Server) -> Array[Action] {
  self.core.take_actions()
}

///|
/// Number of queued HTTP/3 actions.
pub fn Server::action_count(self : Server) -> Int32 {
  self.core.action_count()
}

///|
/// The oldest queued action without removing it, so adapters can retry it.
pub fn Server::peek_action(self : Server) -> Action? {
  self.core.peek_action()
}

///|
/// Remove and return the oldest queued action.
pub fn Server::pop_action(self : Server) -> Action? {
  self.core.pop_action()
}

///|
/// Return and clear queued events.
pub fn Server::take_events(self : Server) -> Array[Event] {
  self.core.take_events()
}

///|
#warnings("-missing_doc")
pub fn Server::on_stream_started(
  self : Server,
  stream_id : Int64,
  direction : StreamDirection,
) -> Unit {
  self.core.on_stream_started(stream_id, direction)
}

///|
#warnings("-missing_doc")
pub fn Server::on_stream_data(
  self : Server,
  stream_id : Int64,
  data : Bytes,
) -> Unit {
  self.core.on_stream_data(stream_id, data)
}

///|
#warnings("-missing_doc")
pub fn Server::on_stream_finished(self : Server, stream_id : Int64) -> Unit {
  self.core.on_stream_finished(stream_id)
}

///|
#warnings("-missing_doc")
pub fn Server::on_stream_reset(
  self : Server,
  stream_id : Int64,
  code : UInt64,
) -> Unit {
  self.core.on_stream_reset(stream_id, code)
}

///|
#warnings("-missing_doc")
pub fn Server::on_send_stopped(
  self : Server,
  stream_id : Int64,
  code : UInt64,
) -> Unit {
  self.core.on_send_stopped(stream_id, code)
}

///|
#warnings("-missing_doc")
pub fn Server::on_stream_closed(self : Server, stream_id : Int64) -> Unit {
  self.core.on_stream_closed(stream_id)
}

///|
/// Report a received QUIC DATAGRAM payload (the HTTP Datagram payload, without
/// any lower-level packet framing). Only datagrams whose Quarter Stream ID
/// matches the accepted session are surfaced as `Event::Datagram`.
pub fn Server::on_datagram(self : Server, datagram : Bytes) -> Unit {
  self.core.on_datagram(datagram)
}

///|
#warnings("-missing_doc")
pub fn Server::session_established(self : Server) -> Bool {
  self.core.session_established_state()
}

///|
/// Stream ID of the accepted WebTransport session (the CONNECT stream ID), if
/// any. It remains available after the session closes.
pub fn Server::session_id(self : Server) -> Int64? {
  self.core.session_stream_id
}

///|
#warnings("-missing_doc")
pub fn Server::datagrams_enabled(self : Server) -> Bool {
  self.core.peer_h3_datagram && self.core.session_established_state()
}

///|
/// Close the established WebTransport session from the server side.
///
/// Queues a DATA frame carrying a CLOSE_WEBTRANSPORT_SESSION capsule followed
/// by FIN on the CONNECT stream, resets outstanding WebTransport data streams,
/// and emits `SessionClosed`. Does nothing when the session is not established
/// or is already closed.
pub fn Server::close_webtransport_session(
  self : Server,
  error_code : UInt32,
  reason : String,
) -> Unit {
  self.core.close_webtransport_session(error_code, reason)
}

///|
/// Server policy: accept one extended CONNECT request as the WebTransport
/// session and reject every other request with 400.
fn WtCore::process_request(self : WtCore, entry : StreamEntry) -> Unit {
  if entry.request_processed || !self.peer_settings_received {
    return
  }
  let req = match entry.request {
    Some(req) => req
    None => return
  }
  match self.session_state {
    SessionIdle => ()
    _ => {
      self.reject_request(entry, "400")
      return
    }
  }
  if !self.peer_enable_webtransport {
    self.reject_request(entry, "400")
    return
  }
  if req.http_method != "CONNECT" || req.protocol != "webtransport" {
    self.reject_request(entry, "400")
    return
  }
  if req.scheme != "https" || req.authority == "" || req.path == "" {
    self.reject_request(entry, "400")
    return
  }
  let protocol = match self.select_protocol(req) {
    Some(value) => value
    None => {
      self.reject_request(entry, "400")
      return
    }
  }
  entry.request_processed = true
  entry.is_connect_session = true
  self.session_state = SessionEstablished
  self.session_stream_id = Some(entry.id)
  self.actions.push(
    Send(
      stream_id=entry.id,
      data=response_headers_frame("200", Some(protocol)),
      fin=false,
    ),
  )
  self.events.push(
    SessionOpened(
      session_id=entry.id,
      protocol~,
      path=req.path,
      authority=req.authority,
    ),
  )
  self.flush_buffered_streams()
  if entry.peer_finished {
    self.close_session(0U, "", true)
  }
}

///|
fn WtCore::reject_request(
  self : WtCore,
  entry : StreamEntry,
  status : String,
) -> Unit {
  if entry.request_processed {
    return
  }
  entry.request_processed = true
  self.actions.push(
    Send(
      stream_id=entry.id,
      data=response_headers_frame(status, None),
      fin=true,
    ),
  )
}

///|
fn WtCore::select_protocol(self : WtCore, req : Request) -> String? {
  if !req.has_available_protocols {
    return None
  }
  for protocol in self.protocols {
    if request_offers_protocol(req, protocol) {
      return Some(protocol)
    }
  }
  None
}

///|
fn WtCore::process_pending_requests(self : WtCore) -> Unit {
  let pending : Array[Int64] = []
  for entry in self.streams {
    match entry.role {
      Request =>
        if !entry.request_processed && entry.request is Some(_) {
          pending.push(entry.id)
        }
      _ => ()
    }
  }
  for id in pending {
    if self.connection_closed {
      return
    }
    match self.find_stream(id) {
      Some(entry) =>
        match entry.role {
          Request =>
            if !entry.request_processed && entry.request is Some(_) {
              self.process_request(entry)
            }
          _ => ()
        }
      None => ()
    }
  }
}
