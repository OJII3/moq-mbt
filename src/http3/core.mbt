///|
/// Which endpoint role the shared WebTransport connection core implements.
#derive(Eq)
priv enum WtRole {
  WtClient
  WtServer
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
/// Shared HTTP/3 WebTransport-over-HTTP/3 draft-02 connection core.
///
/// `Client` and `Server` are thin wrappers that choose `role` and supply the
/// role-specific configuration. Every stream, control-frame, capsule, and
/// close transition lives here; the two roles differ only in the small
/// policy branches keyed on `role`.
priv struct WtCore {
  role : WtRole
  mut actions : Array[Action]
  mut events : Array[Event]
  streams : Array[StreamEntry]
  mut peer_control_stream_id : Int64?
  mut session_state : SessionState
  /// CONNECT stream ID that identifies the WebTransport session. The server
  /// records it when the extended CONNECT is accepted; the client knows it
  /// from construction. `None` until the server accepts a session.
  mut session_stream_id : Int64?
  mut buffered_stream_count : Int32
  mut buffered_total_bytes : Int32
  mut connection_closed : Bool
  mut peer_settings_received : Bool
  mut peer_enable_webtransport : Bool
  mut peer_h3_datagram : Bool
  request_stream_id : Int64
  authority : String
  path : String
  protocol : String
  mut request_sent : Bool
  protocols : Array[String]
}

///|
fn WtCore::take_actions(self : WtCore) -> Array[Action] {
  let result = self.actions
  self.actions = []
  result
}

///|
fn WtCore::action_count(self : WtCore) -> Int32 {
  self.actions.length()
}

///|
fn WtCore::peek_action(self : WtCore) -> Action? {
  if self.actions.is_empty() {
    None
  } else {
    Some(self.actions[0])
  }
}

///|
fn WtCore::pop_action(self : WtCore) -> Action? {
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
fn WtCore::take_events(self : WtCore) -> Array[Event] {
  let result = self.events
  self.events = []
  result
}

///|
fn WtCore::session_established_state(self : WtCore) -> Bool {
  match self.session_state {
    SessionEstablished => true
    _ => false
  }
}

///|
fn WtCore::datagrams_enabled_internal(self : WtCore) -> Bool {
  self.peer_h3_datagram &&
  self.session_established_state() &&
  !self.connection_closed
}

///|
/// Direction of a peer-initiated stream ID for `role`, or `None` for local or
/// negative IDs (RFC 9000 §2.1). Clients accept server-initiated (odd) IDs;
/// servers accept client-initiated (even) IDs.
fn peer_stream_direction(role : WtRole, id : Int64) -> StreamDirection? {
  if id < 0L {
    return None
  }
  let expected_parity = match role {
    WtClient => 1L
    WtServer => 0L
  }
  if (id & 1L) != expected_parity {
    return None
  }
  if (id & 2L) == 0L {
    Some(Bidirectional)
  } else {
    Some(Unidirectional)
  }
}

///|
fn WtCore::find_stream(self : WtCore, stream_id : Int64) -> StreamEntry? {
  for entry in self.streams {
    if entry.id == stream_id {
      return Some(entry)
    }
  }
  None
}

///|
fn WtCore::on_stream_started(
  self : WtCore,
  stream_id : Int64,
  direction : StreamDirection,
) -> Unit {
  if self.connection_closed {
    return
  }
  if peer_stream_direction(self.role, stream_id) is None {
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
fn WtCore::on_stream_data(
  self : WtCore,
  stream_id : Int64,
  data : Bytes,
) -> Unit {
  if self.connection_closed || data.is_empty() {
    return
  }
  let entry = match self.find_stream(stream_id) {
    Some(entry) => entry
    None => {
      let direction = match peer_stream_direction(self.role, stream_id) {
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
fn WtCore::on_stream_finished(self : WtCore, stream_id : Int64) -> Unit {
  if self.connection_closed {
    return
  }
  match self.find_stream(stream_id) {
    Some(entry) => self.handle_stream_finished(entry)
    None => ()
  }
}

///|
fn WtCore::on_stream_reset(
  self : WtCore,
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
fn WtCore::on_send_stopped(
  self : WtCore,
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
fn WtCore::on_stream_closed(self : WtCore, stream_id : Int64) -> Unit {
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
/// matches the session stream are surfaced as `Event::Datagram`. Datagrams
/// that arrive before the session is established are dropped rather than
/// buffered: an unbounded pre-session datagram buffer would be a
/// memory-exhaustion vector.
fn WtCore::on_datagram(self : WtCore, datagram : Bytes) -> Unit {
  if self.connection_closed || !self.datagrams_enabled_internal() {
    return
  }
  let session_id = match self.session_stream_id {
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
