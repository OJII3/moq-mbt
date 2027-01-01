///|
/// Minimal HTTP/3 WebTransport-over-HTTP/3 draft-02 client core.
///
/// The adapter feeds QUIC stream and datagram events through the `on_*`
/// methods and applies the returned actions. `new` immediately queues the
/// client control stream (type 0x00) and its SETTINGS frame. The CONNECT
/// request is queued only after the server's SETTINGS enable WebTransport
/// (draft-02 §3.1).
#warnings("-pub_struct_all_private")
pub struct Client {
  priv mut actions : Array[Action]
  priv mut events : Array[Event]
  priv streams : Array[StreamEntry]
  priv request_stream_id : Int64
  priv authority : String
  priv path : String
  priv protocol : String
  priv mut request_sent : Bool
  priv mut peer_control_stream_id : Int64?
  priv mut server_settings_received : Bool
  priv mut server_h3_datagram : Bool
  priv mut session_state : SessionState
  priv mut buffered_stream_count : Int32
  priv mut buffered_total_bytes : Int32
  priv mut connection_closed : Bool
}

///|
/// Create the client with the local unidirectional control stream ID and the
/// local bidirectional CONNECT request stream ID chosen by the adapter.
pub fn Client::new(
  control_stream_id : Int64,
  request_stream_id : Int64,
  authority : String,
  path : String,
  protocol : String,
) -> Client {
  let client = Client::{
    actions: [],
    events: [],
    streams: [],
    request_stream_id,
    authority,
    path,
    protocol,
    request_sent: false,
    peer_control_stream_id: None,
    server_settings_received: false,
    server_h3_datagram: false,
    session_state: SessionIdle,
    buffered_stream_count: 0,
    buffered_total_bytes: 0,
    connection_closed: false,
  }
  client.actions.push(
    Send(
      stream_id=control_stream_id,
      data=client_control_stream_bytes(),
      fin=false,
    ),
  )
  let request = new_stream_entry(request_stream_id, Bidirectional, Request)
  request.is_connect_session = true
  client.streams.push(request)
  client
}

///|
/// Return and clear queued actions.
pub fn Client::take_actions(self : Client) -> Array[Action] {
  let result = self.actions
  self.actions = []
  result
}

///|
/// Number of queued HTTP/3 actions.
pub fn Client::action_count(self : Client) -> Int32 {
  self.actions.length()
}

///|
/// The oldest queued action without removing it, so adapters can retry it.
pub fn Client::peek_action(self : Client) -> Action? {
  if self.actions.is_empty() {
    None
  } else {
    Some(self.actions[0])
  }
}

///|
/// Remove and return the oldest queued action.
pub fn Client::pop_action(self : Client) -> Action? {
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
pub fn Client::take_events(self : Client) -> Array[Event] {
  let result = self.events
  self.events = []
  result
}

///|
/// Whether the WebTransport session has been established by a valid response.
pub fn Client::session_established(self : Client) -> Bool {
  match self.session_state {
    SessionEstablished => !self.connection_closed
    _ => false
  }
}

///|
/// Stream ID of the CONNECT stream that identifies this session.
pub fn Client::session_id(self : Client) -> Int64? {
  if self.session_established() {
    Some(self.request_stream_id)
  } else {
    None
  }
}

///|
/// The WebTransport application protocol selected for the session, or `None`
/// before the response has been validated.
pub fn Client::negotiated_protocol(self : Client) -> String? {
  if self.session_established() {
    Some(self.protocol)
  } else {
    None
  }
}

///|
/// Whether the server enabled HTTP Datagrams for this WebTransport session.
pub fn Client::datagrams_enabled(self : Client) -> Bool {
  self.server_h3_datagram && self.session_established()
}

///|
/// Direction of a server-initiated stream ID, or `None` for client-initiated
/// or negative IDs (RFC 9000 §2.1).
fn server_stream_direction_from_id(id : Int64) -> StreamDirection? {
  if id < 0L || (id & 1L) != 1L {
    return None
  }
  if (id & 2L) == 0L {
    Some(Bidirectional)
  } else {
    Some(Unidirectional)
  }
}

///|
fn Client::find_stream(self : Client, stream_id : Int64) -> StreamEntry? {
  for entry in self.streams {
    if entry.id == stream_id {
      return Some(entry)
    }
  }
  None
}

///|
fn Client::close_connection(self : Client, code : UInt64) -> Unit {
  if self.connection_closed {
    return
  }
  self.connection_closed = true
  self.actions.push(CloseConnection(code~))
}

///|
#warnings("-missing_doc")
pub fn Client::on_stream_started(
  self : Client,
  stream_id : Int64,
  direction : StreamDirection,
) -> Unit {
  if self.connection_closed {
    return
  }
  if server_stream_direction_from_id(stream_id) is None {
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
pub fn Client::on_stream_data(
  self : Client,
  stream_id : Int64,
  data : Bytes,
) -> Unit {
  if self.connection_closed || data.is_empty() {
    return
  }
  let entry = match self.find_stream(stream_id) {
    Some(entry) => entry
    None => {
      let direction = match server_stream_direction_from_id(stream_id) {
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
pub fn Client::on_stream_finished(self : Client, stream_id : Int64) -> Unit {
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
pub fn Client::on_stream_reset(
  self : Client,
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
pub fn Client::on_send_stopped(
  self : Client,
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
pub fn Client::on_stream_closed(self : Client, stream_id : Int64) -> Unit {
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
/// matches the established session are surfaced as `Event::Datagram`.
/// Datagrams that arrive before the session is established are dropped rather
/// than buffered: the draft only permits WebTransport datagrams once the
/// session and its HTTP Datagram support are negotiated, and an unbounded
/// pre-session datagram buffer would be a memory-exhaustion vector.
pub fn Client::on_datagram(self : Client, datagram : Bytes) -> Unit {
  if self.connection_closed || !self.datagrams_enabled() {
    return
  }
  let (quarter, offset) = match decode_quic_varint(datagram, 0) {
    Some(pair) => pair
    None => return
  }
  if quarter != (self.request_stream_id / 4L).reinterpret_as_uint64() {
    return
  }
  self.events.push(Datagram(datagram[offset:].to_owned()))
}

///|
fn Client::release_buffered(self : Client, entry : StreamEntry) -> Unit {
  if entry.buffered_counted {
    entry.buffered_counted = false
    if self.buffered_stream_count > 0 {
      self.buffered_stream_count -= 1
    }
  }
  if entry.buffered_bytes > 0 {
    self.buffered_total_bytes -= entry.buffered_bytes
    if self.buffered_total_bytes < 0 {
      self.buffered_total_bytes = 0
    }
  }
  entry.buffered = []
  entry.buffered_bytes = 0
}

///|
fn Client::start_wt_stream(self : Client, entry : StreamEntry) -> Unit {
  if entry.started {
    return
  }
  entry.started = true
  self.events.push(StreamStarted(stream_id=entry.id, direction=entry.direction))
  if entry.buffered.length() > 0 {
    self.events.push(
      StreamData(stream_id=entry.id, data=Bytes::from_array(entry.buffered)),
    )
  }
  self.release_buffered(entry)
  if entry.peer_stopped && !entry.stop_emitted {
    entry.stop_emitted = true
    self.events.push(SendStopped(stream_id=entry.id, code=entry.peer_stop_code))
  }
  if entry.peer_finished && !entry.finish_emitted {
    entry.finish_emitted = true
    self.events.push(StreamFinished(stream_id=entry.id))
  }
  if entry.peer_reset && !entry.reset_emitted {
    entry.reset_emitted = true
    self.events.push(
      StreamReset(stream_id=entry.id, code=entry.peer_reset_code),
    )
  }
  if entry.peer_closed && !entry.closed {
    entry.closed = true
    self.events.push(StreamClosed(stream_id=entry.id))
  }
}

///|
/// Server-initiated unidirectional streams cannot be reset by the client
/// (RFC 9000 §19.5), so only STOP_SENDING is sent for them.
fn Client::reject_wt_stream(
  self : Client,
  entry : StreamEntry,
  code : UInt64,
) -> Unit {
  if entry.started {
    return
  }
  self.release_buffered(entry)
  match entry.direction {
    Unidirectional => self.actions.push(StopSending(stream_id=entry.id, code~))
    Bidirectional => {
      self.actions.push(ResetStream(stream_id=entry.id, code~))
      self.actions.push(StopSending(stream_id=entry.id, code~))
    }
  }
  entry.role = Draining
  entry.q.clear()
}

///|
fn Client::flush_buffered_streams(self : Client) -> Unit {
  let accepted = self.request_stream_id
  let count = self.streams.length()
  for index in 0..<count {
    let entry = self.streams[index]
    match entry.role {
      WTData =>
        if !entry.started {
          if entry.wt_session_id == accepted {
            self.start_wt_stream(entry)
          } else {
            self.reject_wt_stream(
              entry, h3_webtransport_buffered_stream_rejected,
            )
          }
        }
      _ => ()
    }
  }
  let mut index = 0
  while index < self.streams.length() {
    let entry = self.streams[index]
    let draining = match entry.role {
      Draining => true
      _ => false
    }
    if entry.peer_closed && (draining || (entry.started && entry.closed)) {
      self.release_buffered(entry)
      let _ = self.streams.remove(index)
    } else {
      index += 1
    }
  }
}

///|
fn Client::fail_session(
  self : Client,
  error_code : UInt32,
  reason : String,
) -> Unit {
  if self.session_state == SessionClosed {
    return
  }
  self.session_state = SessionClosed
  let count = self.streams.length()
  for index in 0..<count {
    let entry = self.streams[index]
    match entry.role {
      WTData =>
        if entry.started {
          if !entry.finish_emitted &&
            !entry.reset_emitted &&
            !entry.closed &&
            !entry.session_reset_sent {
            entry.session_reset_sent = true
            match entry.direction {
              Bidirectional =>
                self.actions.push(
                  ResetStream(stream_id=entry.id, code=h3_request_cancelled),
                )
              Unidirectional => ()
            }
            self.actions.push(
              StopSending(stream_id=entry.id, code=h3_request_cancelled),
            )
          }
        } else if entry.buffered_counted || entry.buffered_bytes > 0 {
          self.release_buffered(entry)
          entry.role = Draining
          entry.q.clear()
        }
      _ => ()
    }
  }
  self.events.push(SessionClosed(error_code~, reason~))
}

///|
/// Close the established WebTransport session from the client side.
///
/// Queues a DATA frame carrying a CLOSE_WEBTRANSPORT_SESSION capsule followed
/// by FIN on the CONNECT stream, resets outstanding WebTransport data streams,
/// and emits `SessionClosed`. Does nothing when the session is not established
/// or is already closed.
pub fn Client::close_webtransport_session(
  self : Client,
  error_code : UInt32,
  reason : String,
) -> Unit {
  match self.session_state {
    SessionEstablished => ()
    _ => return
  }
  let data = close_webtransport_data_frame(error_code, reason)
  self.close_session_with_final_data(error_code, reason, Some(data))
}

///|
fn Client::close_session(
  self : Client,
  error_code : UInt32,
  reason : String,
  send_fin : Bool,
) -> Unit {
  let final_data : Bytes? = if send_fin { Some(b"") } else { None }
  self.close_session_with_final_data(error_code, reason, final_data)
}

///|
fn Client::close_session_with_final_data(
  self : Client,
  error_code : UInt32,
  reason : String,
  final_data : Bytes?,
) -> Unit {
  match self.session_state {
    SessionEstablished => ()
    _ => return
  }
  self.session_state = SessionClosed
  let count = self.streams.length()
  for index in 0..<count {
    let entry = self.streams[index]
    match entry.role {
      WTData =>
        if entry.started {
          if !entry.finish_emitted &&
            !entry.reset_emitted &&
            !entry.closed &&
            !entry.session_reset_sent {
            entry.session_reset_sent = true
            match entry.direction {
              Bidirectional =>
                self.actions.push(
                  ResetStream(stream_id=entry.id, code=h3_request_cancelled),
                )
              Unidirectional => ()
            }
            self.actions.push(
              StopSending(stream_id=entry.id, code=h3_request_cancelled),
            )
          }
        } else if entry.buffered_counted || entry.buffered_bytes > 0 {
          self.release_buffered(entry)
          entry.role = Draining
          entry.q.clear()
        }
      _ => ()
    }
  }
  match final_data {
    Some(data) =>
      self.actions.push(Send(stream_id=self.request_stream_id, data~, fin=true))
    None => ()
  }
  self.events.push(SessionClosed(error_code~, reason~))
}

///|
fn Client::pump_stream(self : Client, entry : StreamEntry) -> Unit {
  while !self.connection_closed {
    match entry.role {
      UniTypePending => {
        let head = entry.q.peek_prefix(8)
        if head.length() == 0 {
          return
        }
        match decode_quic_varint(head, 0) {
          Some((stream_type, consumed)) => {
            entry.q.consume(consumed)
            if stream_type == h3_stream_control {
              if self.peer_control_stream_id is Some(_) {
                self.close_connection(h3_stream_creation_error)
                return
              }
              self.peer_control_stream_id = Some(entry.id)
              entry.role = Control
            } else if stream_type == h3_stream_webtransport {
              entry.role = UniWTPreamble
            } else if stream_type == h3_stream_qpack_encoder {
              entry.role = QpackEncoder
              entry.q.clear()
              return
            } else if stream_type == h3_stream_qpack_decoder {
              entry.role = QpackDecoder
              entry.q.clear()
              return
            } else {
              entry.role = Draining
              entry.q.clear()
              return
            }
          }
          None => {
            if entry.q.length() > max_preamble_bytes {
              entry.role = Draining
              entry.q.clear()
            }
            return
          }
        }
      }
      UniWTPreamble => {
        let head = entry.q.peek_prefix(8)
        if head.length() == 0 {
          return
        }
        match decode_quic_varint(head, 0) {
          Some((session_id, consumed)) => {
            entry.q.consume(consumed)
            entry.role = WTData
            entry.wt_session_id = session_id.reinterpret_as_int64()
            self.on_wt_preamble(entry)
          }
          None => {
            if entry.q.length() > max_preamble_bytes {
              entry.role = Draining
              entry.q.clear()
            }
            return
          }
        }
      }
      BidiClassify => {
        let head = entry.q.peek_prefix(8)
        if head.length() == 0 {
          return
        }
        match decode_quic_varint(head, 0) {
          Some((signal, consumed)) =>
            if signal == h3_signal_webtransport_bidi {
              entry.q.consume(consumed)
              entry.role = BidiWTPreamble
            } else {
              self.close_connection(h3_stream_creation_error)
              entry.role = Draining
              entry.q.clear()
              return
            }
          None => {
            if entry.q.length() > max_preamble_bytes {
              entry.role = Draining
              entry.q.clear()
            }
            return
          }
        }
      }
      BidiWTPreamble => {
        let head = entry.q.peek_prefix(8)
        if head.length() == 0 {
          return
        }
        match decode_quic_varint(head, 0) {
          Some((session_id, consumed)) => {
            entry.q.consume(consumed)
            entry.role = WTData
            entry.wt_session_id = session_id.reinterpret_as_int64()
            self.on_wt_preamble(entry)
          }
          None => {
            if entry.q.length() > max_preamble_bytes {
              entry.role = Draining
              entry.q.clear()
            }
            return
          }
        }
      }
      Control => {
        self.process_control_frames(entry)
        return
      }
      QpackEncoder | QpackDecoder => {
        entry.q.clear()
        return
      }
      Request => {
        self.process_response_frames(entry)
        return
      }
      Draining => {
        entry.q.clear()
        return
      }
      WTData => {
        if entry.q.length() == 0 {
          return
        }
        self.handle_wt_stream_data(entry, entry.q.take_all())
      }
    }
  }
}

///|
fn Client::on_wt_preamble(self : Client, entry : StreamEntry) -> Unit {
  let session_id = entry.wt_session_id
  let valid_shape = session_id >= 0L && (session_id & 3L) == 0L
  if !valid_shape {
    self.release_buffered(entry)
    entry.role = Draining
    entry.q.clear()
    self.close_connection(h3_id_error)
    return
  }
  match self.session_state {
    SessionEstablished =>
      if session_id == self.request_stream_id {
        self.start_wt_stream(entry)
      } else {
        self.reject_wt_stream(entry, h3_webtransport_buffered_stream_rejected)
      }
    SessionClosed => self.reject_wt_stream(entry, h3_request_cancelled)
    SessionIdle =>
      if self.buffered_stream_count >= max_buffered_streams {
        self.reject_wt_stream(entry, h3_webtransport_buffered_stream_rejected)
      } else {
        entry.buffered_counted = true
        self.buffered_stream_count += 1
      }
  }
}

///|
fn Client::handle_wt_stream_data(
  self : Client,
  entry : StreamEntry,
  data : Bytes,
) -> Unit {
  if data.is_empty() {
    return
  }
  match self.session_state {
    SessionEstablished =>
      if entry.wt_session_id == self.request_stream_id {
        if !entry.started {
          self.start_wt_stream(entry)
        }
        self.events.push(StreamData(stream_id=entry.id, data~))
      } else if !entry.started {
        self.reject_wt_stream(entry, h3_webtransport_buffered_stream_rejected)
      }
    SessionClosed =>
      if !entry.started {
        self.reject_wt_stream(entry, h3_request_cancelled)
      }
    SessionIdle => {
      if !entry.buffered_counted {
        if self.buffered_stream_count >= max_buffered_streams {
          self.reject_wt_stream(entry, h3_webtransport_buffered_stream_rejected)
          return
        }
        entry.buffered_counted = true
        self.buffered_stream_count += 1
      }
      let stream_total = entry.buffered_bytes.to_int64() +
        data.length().to_int64()
      let connection_total = self.buffered_total_bytes.to_int64() +
        data.length().to_int64()
      if stream_total > max_buffered_stream_bytes.to_int64() ||
        connection_total > max_buffered_total_bytes.to_int64() {
        self.reject_wt_stream(entry, h3_webtransport_buffered_stream_rejected)
        return
      }
      for index in 0..<data.length() {
        entry.buffered.push(data[index])
      }
      entry.buffered_bytes += data.length()
      self.buffered_total_bytes += data.length()
    }
  }
}

///|
fn Client::finish_wt_stream(self : Client, entry : StreamEntry) -> Unit {
  if entry.started {
    if !entry.finish_emitted {
      entry.finish_emitted = true
      self.events.push(StreamFinished(stream_id=entry.id))
    }
  } else {
    entry.peer_finished = true
  }
}

///|
fn Client::finish_request_stream(self : Client, entry : StreamEntry) -> Unit {
  entry.peer_finished = true
  if !entry.got_headers {
    self.actions.push(
      ResetStream(stream_id=entry.id, code=h3_request_incomplete),
    )
    entry.role = Draining
    entry.q.clear()
    self.fail_session(0U, "WebTransport CONNECT stream closed before response")
    return
  }
  if entry.is_connect_session && self.session_state == SessionEstablished {
    self.close_session(0U, "", true)
  }
}

///|
fn Client::handle_stream_finished(self : Client, entry : StreamEntry) -> Unit {
  match entry.role {
    Request => self.finish_request_stream(entry)
    WTData => self.finish_wt_stream(entry)
    BidiClassify => {
      self.actions.push(
        ResetStream(stream_id=entry.id, code=h3_request_incomplete),
      )
      entry.role = Draining
      entry.q.clear()
    }
    UniWTPreamble | BidiWTPreamble => {
      entry.role = Draining
      entry.q.clear()
    }
    UniTypePending | Draining => ()
    Control | QpackEncoder | QpackDecoder =>
      self.close_connection(h3_closed_critical_stream)
  }
}

///|
fn Client::handle_stream_reset(
  self : Client,
  entry : StreamEntry,
  code : UInt64,
) -> Unit {
  match entry.role {
    Request => {
      if entry.is_connect_session && self.session_state == SessionEstablished {
        self.close_session(low_uint32(code), "", false)
      } else if self.session_state == SessionIdle {
        self.fail_session(
          low_uint32(code),
          "WebTransport CONNECT stream was reset",
        )
      }
      entry.role = Draining
      entry.q.clear()
    }
    WTData =>
      if entry.started {
        if !entry.reset_emitted {
          entry.reset_emitted = true
          self.events.push(StreamReset(stream_id=entry.id, code~))
        }
      } else {
        entry.peer_reset = true
        entry.peer_reset_code = code
      }
    BidiClassify | UniWTPreamble | BidiWTPreamble | UniTypePending => {
      entry.role = Draining
      entry.q.clear()
    }
    Draining => ()
    Control | QpackEncoder | QpackDecoder =>
      self.close_connection(h3_closed_critical_stream)
  }
}

///|
fn Client::handle_stream_stopped(
  self : Client,
  entry : StreamEntry,
  code : UInt64,
) -> Unit {
  match entry.role {
    Request =>
      if entry.is_connect_session && self.session_state == SessionEstablished {
        self.close_session(0U, "", false)
        entry.role = Draining
        entry.q.clear()
      } else if self.session_state == SessionIdle {
        entry.request_processed = true
        entry.role = Draining
        entry.q.clear()
        self.fail_session(0U, "WebTransport CONNECT stream was stopped")
      } else if !entry.request_processed {
        entry.request_processed = true
        entry.role = Draining
        entry.q.clear()
      }
    WTData =>
      if entry.started {
        if !entry.stop_emitted {
          entry.stop_emitted = true
          self.events.push(SendStopped(stream_id=entry.id, code~))
        }
      } else {
        entry.peer_stopped = true
        entry.peer_stop_code = code
      }
    _ => ()
  }
}

///|
fn Client::handle_stream_closed(self : Client, entry : StreamEntry) -> Unit {
  match entry.role {
    WTData =>
      if entry.started {
        if !entry.closed {
          entry.closed = true
          self.events.push(StreamClosed(stream_id=entry.id))
        }
      } else {
        entry.peer_closed = true
      }
    Request =>
      if entry.is_connect_session && self.session_state == SessionEstablished {
        self.close_session(0U, "", false)
      } else if self.session_state == SessionIdle {
        self.fail_session(0U, "WebTransport CONNECT stream closed")
      }
    Control | QpackEncoder | QpackDecoder =>
      self.close_connection(h3_closed_critical_stream)
    _ => ()
  }
}

///|
fn Client::process_control_frames(self : Client, entry : StreamEntry) -> Unit {
  while !self.connection_closed {
    if entry.frame_active {
      if entry.q.length() == 0 {
        return
      }
      let available = entry.q.length()
      let take = if entry.frame_remaining < available.to_uint64() {
        entry.frame_remaining.to_int()
      } else {
        available
      }
      entry.q.consume(take)
      entry.frame_remaining -= take.to_uint64()
      if entry.frame_remaining == 0UL {
        entry.frame_active = false
      }
      continue
    }
    let head = entry.q.peek_prefix(16)
    if head.length() == 0 {
      return
    }
    let (frame_type, after_type) = match decode_quic_varint(head, 0) {
      Some(pair) => pair
      None => return
    }
    let (frame_length, header_length) = match
      decode_quic_varint(head, after_type) {
      Some(pair) => pair
      None => return
    }
    if frame_type == h3_frame_settings {
      if entry.control_settings_seen {
        self.close_connection(h3_frame_unexpected)
        return
      }
      if frame_length > max_control_frame_bytes.to_uint64() {
        self.close_connection(h3_excessive_load)
        return
      }
      if entry.q.length() < header_length + frame_length.to_int() {
        return
      }
      entry.q.consume(header_length)
      let payload = entry.q.take(frame_length.to_int())
      entry.control_first_frame_seen = true
      entry.control_settings_seen = true
      match parse_client_settings(payload) {
        Some(settings) => self.apply_server_settings(settings)
        None => {
          self.close_connection(h3_settings_error)
          return
        }
      }
    } else {
      if !entry.control_first_frame_seen {
        self.close_connection(h3_missing_settings)
        return
      }
      entry.q.consume(header_length)
      entry.frame_active = true
      entry.frame_type = frame_type
      entry.frame_remaining = frame_length
      if frame_length == 0UL {
        entry.frame_active = false
      }
    }
  }
}

///|
fn Client::apply_server_settings(
  self : Client,
  settings : ClientSettings,
) -> Unit {
  self.server_settings_received = true
  self.server_h3_datagram = settings.h3_datagram
  if !settings.enable_webtransport {
    self.fail_session(0U, "server did not enable WebTransport")
    return
  }
  if !self.request_sent &&
    !self.connection_closed &&
    self.session_state == SessionIdle {
    self.request_sent = true
    self.actions.push(
      Send(
        stream_id=self.request_stream_id,
        data=connect_request_headers_frame(
          self.authority,
          self.path,
          self.protocol,
        ),
        fin=false,
      ),
    )
  }
}

///|
fn Client::process_response_frames(self : Client, entry : StreamEntry) -> Unit {
  while !self.connection_closed {
    if entry.cap_closed && entry.is_connect_session && entry.q.length() > 0 {
      self.abort_connect_stream(entry)
      return
    }
    if entry.frame_active {
      if entry.q.length() == 0 {
        return
      }
      let available = entry.q.length()
      let take = if entry.frame_remaining < available.to_uint64() {
        entry.frame_remaining.to_int()
      } else {
        available
      }
      if entry.frame_type == h3_frame_data &&
        entry.is_connect_session &&
        self.session_state == SessionEstablished {
        let piece = entry.q.take(take)
        self.feed_capsules(entry, piece)
        if entry.cap_closed {
          match entry.role {
            Draining => return
            _ =>
              if entry.cap_q.length() > 0 {
                self.abort_connect_stream(entry)
                return
              }
          }
        }
      } else {
        entry.q.consume(take)
      }
      entry.frame_remaining -= take.to_uint64()
      if entry.frame_remaining == 0UL {
        entry.frame_active = false
      }
      continue
    }
    let head = entry.q.peek_prefix(16)
    if head.length() == 0 {
      return
    }
    let (frame_type, after_type) = match decode_quic_varint(head, 0) {
      Some(pair) => pair
      None => return
    }
    let (frame_length, header_length) = match
      decode_quic_varint(head, after_type) {
      Some(pair) => pair
      None => return
    }
    if frame_type == h3_frame_headers {
      if frame_length > max_field_section_bytes.to_uint64() {
        self.close_connection(h3_excessive_load)
        return
      }
      let full_length = header_length + frame_length.to_int()
      if entry.q.length() < full_length {
        return
      }
      entry.q.consume(header_length)
      let payload = entry.q.take(frame_length.to_int())
      if !entry.got_headers {
        entry.got_headers = true
        match decode_qpack_field_section(payload) {
          Some(fields) => self.process_response_fields(entry, fields)
          None => {
            self.close_connection(qpack_decompression_failed)
            return
          }
        }
      }
    } else {
      entry.q.consume(header_length)
      entry.frame_active = true
      entry.frame_type = frame_type
      entry.frame_remaining = frame_length
      if frame_length == 0UL {
        entry.frame_active = false
      }
    }
  }
}

///|
fn Client::reject_response(
  self : Client,
  entry : StreamEntry,
  reason : String,
) -> Unit {
  if entry.request_processed {
    return
  }
  entry.request_processed = true
  self.actions.push(ResetStream(stream_id=entry.id, code=h3_message_error))
  entry.role = Draining
  entry.q.clear()
  entry.cap_q.clear()
  self.fail_session(0U, reason)
}

///|
fn Client::process_response_fields(
  self : Client,
  entry : StreamEntry,
  fields : Array[(String, String)],
) -> Unit {
  if entry.request_processed {
    return
  }
  if self.connection_closed || self.session_state != SessionIdle {
    return
  }
  if !self.server_settings_received {
    self.reject_response(
      entry, "WebTransport response arrived before server SETTINGS",
    )
    return
  }
  let response = match decode_response(fields) {
    Some(response) => response
    None => {
      entry.request_processed = true
      self.actions.push(ResetStream(stream_id=entry.id, code=h3_message_error))
      entry.role = Draining
      entry.q.clear()
      entry.cap_q.clear()
      self.fail_session(0U, "malformed WebTransport response headers")
      return
    }
  }
  if !http_status_is_success(response.status) {
    self.reject_response(
      entry,
      "WebTransport request rejected with HTTP " + response.status,
    )
    return
  }
  if !response.has_wt_protocol || response.wt_protocol != Some(self.protocol) {
    self.reject_response(entry, "WebTransport protocol negotiation failed")
    return
  }
  // Draft-02 says the server SHALL echo Sec-Webtransport-Http3-Draft, but
  // Chromium 159 and aiomoqt do not always send it. Accept a missing header
  // for compatibility while still rejecting a present unsupported draft.
  match response.draft {
    Some(draft) =>
      if draft != "draft02" {
        self.reject_response(entry, "unsupported WebTransport draft: " + draft)
        return
      }
    None => ()
  }
  entry.request_processed = true
  entry.is_connect_session = true
  self.session_state = SessionEstablished
  self.events.push(
    SessionOpened(
      session_id=entry.id,
      protocol=self.protocol,
      path=self.path,
      authority=self.authority,
    ),
  )
  self.flush_buffered_streams()
  if entry.peer_finished {
    self.close_session(0U, "", true)
  }
}

///|
fn Client::abort_connect_stream(self : Client, entry : StreamEntry) -> Unit {
  self.actions.push(ResetStream(stream_id=entry.id, code=h3_message_error))
  if self.session_state == SessionEstablished {
    self.close_session(0U, "", false)
  }
  entry.cap_closed = true
  entry.role = Draining
  entry.q.clear()
  entry.cap_q.clear()
}

///|
fn Client::feed_capsules(
  self : Client,
  entry : StreamEntry,
  data : Bytes,
) -> Unit {
  if data.is_empty() || entry.cap_closed {
    return
  }
  entry.cap_q.append(data)
  while !entry.cap_closed && !self.connection_closed {
    if entry.cap_stage == 0 {
      let head = entry.cap_q.peek_prefix(8)
      if head.length() == 0 {
        return
      }
      match decode_quic_varint(head, 0) {
        Some((capsule_type, consumed)) => {
          entry.cap_q.consume(consumed)
          entry.cap_type = capsule_type
          entry.cap_stage = 1
        }
        None => return
      }
    } else if entry.cap_stage == 1 {
      let head = entry.cap_q.peek_prefix(8)
      if head.length() == 0 {
        return
      }
      match decode_quic_varint(head, 0) {
        Some((capsule_length, consumed)) => {
          entry.cap_q.consume(consumed)
          if entry.cap_type == webtransport_close_session_capsule {
            if capsule_length < 4UL ||
              capsule_length > max_close_capsule_bytes.to_uint64() {
              self.abort_connect_stream(entry)
              return
            }
            entry.cap_remaining = capsule_length
            entry.cap_stage = 3
          } else {
            entry.cap_remaining = capsule_length
            entry.cap_stage = if capsule_length == 0UL { 0 } else { 2 }
          }
        }
        None => return
      }
    } else if entry.cap_stage == 2 {
      if entry.cap_remaining == 0UL {
        entry.cap_stage = 0
        continue
      }
      let available = entry.cap_q.length()
      if available == 0 {
        return
      }
      let take = if entry.cap_remaining < available.to_uint64() {
        entry.cap_remaining.to_int()
      } else {
        available
      }
      entry.cap_q.consume(take)
      entry.cap_remaining -= take.to_uint64()
      if entry.cap_remaining == 0UL {
        entry.cap_stage = 0
      }
    } else {
      let needed = entry.cap_remaining.to_int()
      if entry.cap_q.length() < needed {
        return
      }
      let payload = entry.cap_q.take(needed)
      entry.cap_remaining = 0UL
      entry.cap_stage = 0
      entry.cap_closed = true
      if payload.length() < 4 {
        self.abort_connect_stream(entry)
        return
      }
      let code64 = (payload[0].to_uint64() << 24) |
        (payload[1].to_uint64() << 16) |
        (payload[2].to_uint64() << 8) |
        payload[3].to_uint64()
      let reason_bytes = payload[4:].to_owned()
      let reason = @utf8.decode_lossy(reason_bytes)
      self.close_session(code64.to_uint(), reason, true)
      return
    }
  }
}
