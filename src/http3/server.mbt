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
/// Event emitted by the HTTP/3 server for the relay adapter.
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
  SessionClosed(error_code~ : UInt32, reason~ : String)
}

///|
#derive(Eq)
priv enum SessionState {
  SessionIdle
  SessionEstablished
  SessionClosed
}

///|
priv enum StreamRole {
  UniTypePending
  UniWTPreamble
  BidiClassify
  BidiWTPreamble
  Control
  QpackEncoder
  QpackDecoder
  Draining
  Request
  WTData
}

///|
priv struct Request {
  http_method : String
  scheme : String
  authority : String
  path : String
  protocol : String
  available_protocols : Array[String]
  has_available_protocols : Bool
}

///|
priv struct StreamEntry {
  id : Int64
  direction : StreamDirection
  mut role : StreamRole
  q : ByteQueue
  mut frame_active : Bool
  mut frame_type : UInt64
  mut frame_remaining : UInt64
  mut got_headers : Bool
  mut request : Request?
  mut request_processed : Bool
  mut peer_finished : Bool
  mut peer_reset : Bool
  mut peer_reset_code : UInt64
  mut peer_closed : Bool
  mut is_connect_session : Bool
  mut control_first_frame_seen : Bool
  mut control_settings_seen : Bool
  cap_q : ByteQueue
  mut cap_stage : Int32
  mut cap_type : UInt64
  mut cap_remaining : UInt64
  mut cap_closed : Bool
  mut wt_session_id : Int64
  mut started : Bool
  mut finish_emitted : Bool
  mut reset_emitted : Bool
  mut stop_emitted : Bool
  mut closed : Bool
  mut peer_stopped : Bool
  mut peer_stop_code : UInt64
  mut buffered : Array[Byte]
  mut buffered_bytes : Int32
  mut buffered_counted : Bool
  mut session_reset_sent : Bool
}

///|
/// Minimal HTTP/3 WebTransport-over-HTTP/3 draft-02 server core.
///
/// The adapter feeds QUIC stream and datagram events through the `on_*`
/// methods and applies the returned actions. `new` immediately queues the
/// server control stream (type 0x00) and the HTTP/3 SETTINGS frame.
#warnings("-pub_struct_all_private")
pub struct Server {
  priv mut actions : Array[Action]
  priv mut events : Array[Event]
  priv streams : Array[StreamEntry]
  priv mut peer_control_stream_id : Int64?
  priv mut client_settings_received : Bool
  priv mut client_enable_webtransport : Bool
  priv mut client_h3_datagram : Bool
  priv mut session_state : SessionState
  priv mut accepted_session_id : Int64?
  priv mut buffered_stream_count : Int32
  priv mut buffered_total_bytes : Int32
  priv mut connection_closed : Bool
  priv protocols : Array[String]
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
  let server = Server::{
    actions: [],
    events: [],
    streams: [],
    peer_control_stream_id: None,
    client_settings_received: false,
    client_enable_webtransport: false,
    client_h3_datagram: false,
    session_state: SessionIdle,
    accepted_session_id: None,
    buffered_stream_count: 0,
    buffered_total_bytes: 0,
    connection_closed: false,
    protocols,
  }
  server.actions.push(
    Send(
      stream_id=control_stream_id,
      data=server_control_stream_bytes(),
      fin=false,
    ),
  )
  server
}

///|
/// Return and clear queued actions.
pub fn Server::take_actions(self : Server) -> Array[Action] {
  let result = self.actions
  self.actions = []
  result
}

///|
/// Number of queued HTTP/3 actions.
pub fn Server::action_count(self : Server) -> Int32 {
  self.actions.length()
}

///|
/// The oldest queued action without removing it, so adapters can retry it.
pub fn Server::peek_action(self : Server) -> Action? {
  if self.actions.is_empty() {
    None
  } else {
    Some(self.actions[0])
  }
}

///|
/// Remove and return the oldest queued action.
pub fn Server::pop_action(self : Server) -> Action? {
  if self.actions.is_empty() {
    return None
  }
  let action = self.actions[0]
  let rest : Array[Action] = []
  for index in 1..<self.actions.length() {
    rest.push(self.actions[index])
  }
  self.actions = rest
  Some(action)
}

///|
/// Return and clear queued events.
pub fn Server::take_events(self : Server) -> Array[Event] {
  let result = self.events
  self.events = []
  result
}

///|
/// Direction of a client-initiated stream ID, or `None` for server-initiated
/// or negative IDs (RFC 9000 §2.1).
fn stream_direction_from_id(id : Int64) -> StreamDirection? {
  if id < 0L || (id & 1L) != 0L {
    return None
  }
  if (id & 2L) == 0L {
    Some(Bidirectional)
  } else {
    Some(Unidirectional)
  }
}

///|
#warnings("-missing_doc")
pub fn Server::on_stream_started(
  self : Server,
  stream_id : Int64,
  direction : StreamDirection,
) -> Unit {
  if self.connection_closed {
    return
  }
  if stream_direction_from_id(stream_id) is None {
    return
  }
  if self.find_stream(stream_id) is Some(_) {
    return
  }
  let role = match direction {
    Unidirectional => UniTypePending
    Bidirectional => BidiClassify
  }
  self.streams.push(new_stream_entry(stream_id, direction, role))
}

///|
#warnings("-missing_doc")
pub fn Server::on_stream_data(
  self : Server,
  stream_id : Int64,
  data : Bytes,
) -> Unit {
  if self.connection_closed || data.is_empty() {
    return
  }
  let entry = match self.find_stream(stream_id) {
    Some(entry) => entry
    None => {
      let direction = match stream_direction_from_id(stream_id) {
        Some(direction) => direction
        None => return
      }
      let role = match direction {
        Unidirectional => UniTypePending
        Bidirectional => BidiClassify
      }
      let created = new_stream_entry(stream_id, direction, role)
      self.streams.push(created)
      created
    }
  }
  entry.q.append(data)
  self.pump_stream(entry)
}

///|
#warnings("-missing_doc")
pub fn Server::on_stream_finished(self : Server, stream_id : Int64) -> Unit {
  if self.connection_closed {
    return
  }
  match self.find_stream(stream_id) {
    Some(entry) => self.handle_stream_finished(entry)
    None => ()
  }
}

///|
#warnings("-missing_doc")
pub fn Server::on_stream_reset(
  self : Server,
  stream_id : Int64,
  code : UInt64,
) -> Unit {
  if self.connection_closed {
    return
  }
  match self.find_stream(stream_id) {
    Some(entry) => self.handle_stream_reset(entry, code)
    None => ()
  }
}

///|
#warnings("-missing_doc")
pub fn Server::on_send_stopped(
  self : Server,
  stream_id : Int64,
  code : UInt64,
) -> Unit {
  if self.connection_closed {
    return
  }
  match self.find_stream(stream_id) {
    Some(entry) => self.handle_stream_stopped(entry, code)
    None => ()
  }
}

///|
#warnings("-missing_doc")
pub fn Server::on_stream_closed(self : Server, stream_id : Int64) -> Unit {
  if self.connection_closed {
    return
  }
  let mut index = 0
  let mut found = -1
  while index < self.streams.length() {
    if self.streams[index].id == stream_id {
      found = index
      break
    }
    index += 1
  }
  if found < 0 {
    return
  }
  let entry = self.streams[found]
  self.handle_stream_closed(entry)
  let keep_buffered_until_session_opens = match entry.role {
    WTData => !entry.started
    _ => false
  }
  if !keep_buffered_until_session_opens &&
    found < self.streams.length() &&
    self.streams[found].id == stream_id {
    self.release_buffered(entry)
    let _ = self.streams.remove(found)
  }
}

///|
/// Report a received QUIC DATAGRAM payload (the HTTP Datagram payload, without
/// any lower-level packet framing). Only datagrams whose Quarter Stream ID
/// matches the accepted session are surfaced as `Event::Datagram`.
pub fn Server::on_datagram(self : Server, datagram : Bytes) -> Unit {
  if self.connection_closed || !self.datagrams_enabled() {
    return
  }
  let session_id = match self.accepted_session_id {
    Some(id) => id
    None => return
  }
  let (quarter, offset) = match decode_quic_varint(datagram, 0) {
    Some(pair) => pair
    None => return
  }
  if quarter != (session_id / 4L).reinterpret_as_uint64() {
    return
  }
  self.events.push(Datagram(datagram[offset:].to_owned()))
}

///|
#warnings("-missing_doc")
pub fn Server::session_established(self : Server) -> Bool {
  match self.session_state {
    SessionEstablished => true
    _ => false
  }
}

///|
/// Stream ID of the accepted WebTransport session (the CONNECT stream ID), if
/// any. It remains available after the session closes.
pub fn Server::session_id(self : Server) -> Int64? {
  self.accepted_session_id
}

///|
#warnings("-missing_doc")
pub fn Server::datagrams_enabled(self : Server) -> Bool {
  self.client_h3_datagram && self.session_established()
}

///|
fn Server::find_stream(self : Server, stream_id : Int64) -> StreamEntry? {
  for entry in self.streams {
    if entry.id == stream_id {
      return Some(entry)
    }
  }
  None
}

///|
fn new_stream_entry(
  id : Int64,
  direction : StreamDirection,
  role : StreamRole,
) -> StreamEntry {
  {
    id,
    direction,
    role,
    q: ByteQueue::new(),
    frame_active: false,
    frame_type: 0UL,
    frame_remaining: 0UL,
    got_headers: false,
    request: None,
    request_processed: false,
    peer_finished: false,
    peer_reset: false,
    peer_reset_code: 0UL,
    peer_closed: false,
    is_connect_session: false,
    control_first_frame_seen: false,
    control_settings_seen: false,
    cap_q: ByteQueue::new(),
    cap_stage: 0,
    cap_type: 0UL,
    cap_remaining: 0UL,
    cap_closed: false,
    wt_session_id: 0L,
    started: false,
    finish_emitted: false,
    reset_emitted: false,
    stop_emitted: false,
    closed: false,
    peer_stopped: false,
    peer_stop_code: 0UL,
    buffered: [],
    buffered_bytes: 0,
    buffered_counted: false,
    session_reset_sent: false,
  }
}
