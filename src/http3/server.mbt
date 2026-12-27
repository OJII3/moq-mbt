///|
/// Direction of a QUIC stream reported to the HTTP/3 server.
#derive(Debug, Eq)
pub(all) enum StreamDirection {
  Unidirectional
  Bidirectional
}

///|
/// Action for the relay adapter to apply to the raw QUIC connection.
///
/// `Send` sends bytes on a stream with an optional FIN. `ResetStream` sends
/// RESET_STREAM, `StopSending` sends STOP_SENDING, and `CloseConnection`
/// closes the connection with the given HTTP/3 error code. Codes are passed
/// through unchanged.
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
/// `SessionOpened` carries the accepted WebTransport session stream ID and
/// negotiated protocol. `Stream*` events describe WebTransport data streams
/// only; HTTP/3 control streams, QPACK streams, and the CONNECT request stream
/// are never reported as stream events. `Datagram` carries the WebTransport
/// payload with the HTTP Datagram prefix removed.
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
  StreamStopped(stream_id~ : Int64, code~ : UInt64)
  StreamClosed(stream_id~ : Int64)
  Datagram(Bytes)
  SessionClosed(error_code~ : UInt32, reason~ : String)
}

///|
/// Session establishment state.
#derive(Eq)
priv enum SessionState {
  SessionIdle
  SessionEstablished
  SessionClosed
}

///|
/// Role of a tracked stream.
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
/// Decoded CONNECT request fields.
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
/// Per-stream state. A single struct covers all stream roles.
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
}

///|
/// Create the server and queue the server control stream.
///
/// `control_stream_id` must be a server-initiated unidirectional QUIC stream
/// ID chosen by the adapter.
pub fn Server::new(control_stream_id : Int64) -> Server {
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
/// Return and clear queued events.
pub fn Server::take_events(self : Server) -> Array[Event] {
  let result = self.events
  self.events = []
  result
}

///|
/// Report that the peer started a QUIC stream.
pub fn Server::on_stream_started(
  self : Server,
  stream_id : Int64,
  direction : StreamDirection,
) -> Unit {
  if self.connection_closed || stream_id < 0L {
    return
  }
  if (stream_id & 1L) != 0L {
    // Server-initiated streams are not peer events.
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
/// Report bytes received on a stream.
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
      if stream_id < 0L || (stream_id & 1L) != 0L {
        return
      }
      let direction = if (stream_id & 2L) == 0L {
        Bidirectional
      } else {
        Unidirectional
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
/// Report that the peer finished its sending side of a stream.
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
/// Report that the peer reset its sending side of a stream with `code`.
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
/// Report that the peer sent STOP_SENDING on a stream with `code`.
pub fn Server::on_stream_stopped(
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
/// Report that a stream is fully closed and will produce no more events.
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
  // A data stream closed before the session was accepted stays buffered so its
  // data and lifecycle can be reported once the session opens.
  let keep = match entry.role {
    WTData => !entry.started
    _ => false
  }
  if !keep &&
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
/// Whether the WebTransport session is currently established.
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
/// Whether datagrams are currently usable: the client enabled
/// SETTINGS_H3_DATAGRAM and the session is established.
pub fn Server::datagrams_enabled(self : Server) -> Bool {
  self.client_h3_datagram && self.session_established()
}

///|
/// Find the tracked stream with `stream_id`.
fn Server::find_stream(self : Server, stream_id : Int64) -> StreamEntry? {
  for entry in self.streams {
    if entry.id == stream_id {
      return Some(entry)
    }
  }
  None
}

///|
/// Construct an idle stream entry for `id`.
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
