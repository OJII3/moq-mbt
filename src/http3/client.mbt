///|
/// Minimal HTTP/3 WebTransport-over-HTTP/3 draft-02 client core.
///
/// The adapter feeds QUIC stream and datagram events through the `on_*`
/// methods and applies the returned actions. `new` immediately queues the
/// client control stream (type 0x00) and its SETTINGS frame. The CONNECT
/// request is queued only after the server's SETTINGS enable WebTransport
/// (draft-02 §3.1). The stream, capsule, and close state machine is shared
/// with `Server` in `core.mbt`; this type only supplies the client role
/// policy.
#warnings("-pub_struct_all_private")
pub struct Client {
  priv core : WtCore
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
  let core = WtCore::{
    role: WtClient,
    actions: [],
    events: [],
    streams: [],
    peer_control_stream_id: None,
    session_state: SessionIdle,
    session_stream_id: Some(request_stream_id),
    buffered_stream_count: 0,
    buffered_total_bytes: 0,
    connection_closed: false,
    peer_settings_received: false,
    peer_enable_webtransport: false,
    peer_h3_datagram: false,
    request_stream_id,
    authority,
    path,
    protocol,
    request_sent: false,
    protocols: [],
  }
  core.actions.push(
    Send(
      stream_id=control_stream_id,
      data=client_control_stream_bytes(),
      fin=false,
    ),
  )
  let request = new_stream_entry(request_stream_id, Bidirectional, Request)
  request.is_connect_session = true
  core.streams.push(request)
  { core, }
}

///|
/// Return and clear queued actions.
pub fn Client::take_actions(self : Client) -> Array[Action] {
  self.core.take_actions()
}

///|
/// Number of queued HTTP/3 actions.
pub fn Client::action_count(self : Client) -> Int32 {
  self.core.action_count()
}

///|
/// The oldest queued action without removing it, so adapters can retry it.
pub fn Client::peek_action(self : Client) -> Action? {
  self.core.peek_action()
}

///|
/// Remove and return the oldest queued action.
pub fn Client::pop_action(self : Client) -> Action? {
  self.core.pop_action()
}

///|
/// Return and clear queued events.
pub fn Client::take_events(self : Client) -> Array[Event] {
  self.core.take_events()
}

///|
/// Whether the WebTransport session has been established by a valid response.
pub fn Client::session_established(self : Client) -> Bool {
  self.core.session_established_state() && !self.core.connection_closed
}

///|
/// Stream ID of the CONNECT stream that identifies this session.
pub fn Client::session_id(self : Client) -> Int64? {
  if self.session_established() {
    Some(self.core.request_stream_id)
  } else {
    None
  }
}

///|
/// The WebTransport application protocol selected for the session, or `None`
/// before the response has been validated.
pub fn Client::negotiated_protocol(self : Client) -> String? {
  if self.session_established() {
    Some(self.core.protocol)
  } else {
    None
  }
}

///|
/// Whether the server enabled HTTP Datagrams for this WebTransport session.
pub fn Client::datagrams_enabled(self : Client) -> Bool {
  self.core.datagrams_enabled_internal()
}

///|
#warnings("-missing_doc")
pub fn Client::on_stream_started(
  self : Client,
  stream_id : Int64,
  direction : StreamDirection,
) -> Unit {
  self.core.on_stream_started(stream_id, direction)
}

///|
#warnings("-missing_doc")
pub fn Client::on_stream_data(
  self : Client,
  stream_id : Int64,
  data : Bytes,
) -> Unit {
  self.core.on_stream_data(stream_id, data)
}

///|
#warnings("-missing_doc")
pub fn Client::on_stream_finished(self : Client, stream_id : Int64) -> Unit {
  self.core.on_stream_finished(stream_id)
}

///|
#warnings("-missing_doc")
pub fn Client::on_stream_reset(
  self : Client,
  stream_id : Int64,
  code : UInt64,
) -> Unit {
  self.core.on_stream_reset(stream_id, code)
}

///|
#warnings("-missing_doc")
pub fn Client::on_send_stopped(
  self : Client,
  stream_id : Int64,
  code : UInt64,
) -> Unit {
  self.core.on_send_stopped(stream_id, code)
}

///|
#warnings("-missing_doc")
pub fn Client::on_stream_closed(self : Client, stream_id : Int64) -> Unit {
  self.core.on_stream_closed(stream_id)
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
  self.core.on_datagram(datagram)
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
  self.core.close_webtransport_session(error_code, reason)
}

///|
/// Client policy: send the extended CONNECT once the server enables
/// WebTransport, and fail closed if it does not.
fn WtCore::apply_server_settings(
  self : WtCore,
  settings : ClientSettings,
) -> Unit {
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
fn WtCore::reject_response(
  self : WtCore,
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
/// Client policy: validate the extended CONNECT response and establish the
/// session.
fn WtCore::process_response_fields(
  self : WtCore,
  entry : StreamEntry,
  fields : Array[(String, String)],
) -> Unit {
  if entry.request_processed {
    return
  }
  if self.connection_closed || self.session_state != SessionIdle {
    return
  }
  if !self.peer_settings_received {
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
