///|
/// Queue a connection-level close with an HTTP/3 error code.
fn Server::close_connection(self : Server, code : UInt64) -> Unit {
  if self.connection_closed {
    return
  }
  self.connection_closed = true
  self.actions.push(CloseConnection(code~))
}

///|
/// Reject a request stream with a 4xx response and FIN. No `wt-protocol`
/// header is sent.
fn Server::reject_request(
  self : Server,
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
/// Process a decoded request once the client SETTINGS have arrived.
fn Server::process_request(self : Server, entry : StreamEntry) -> Unit {
  if entry.request_processed || !self.client_settings_received {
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
  if !self.client_enable_webtransport {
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
  let protocol = @protocol.alpn_for(Draft22)
  if !req.has_available_protocols || !request_offers_protocol(req, protocol) {
    self.reject_request(entry, "400")
    return
  }
  entry.request_processed = true
  entry.is_connect_session = true
  self.session_state = SessionEstablished
  self.accepted_session_id = Some(entry.id)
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
/// Process every request whose HEADERS arrived before client SETTINGS.
fn Server::process_pending_requests(self : Server) -> Unit {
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

///|
/// Apply parsed client SETTINGS and unblock deferred requests.
fn Server::apply_client_settings(
  self : Server,
  settings : ClientSettings,
) -> Unit {
  self.client_settings_received = true
  self.client_enable_webtransport = settings.enable_webtransport
  self.client_h3_datagram = settings.h3_datagram
  self.process_pending_requests()
}

///|
/// Release a stream's pre-session buffered bytes and buffered-stream slot.
fn Server::release_buffered(self : Server, entry : StreamEntry) -> Unit {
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
/// Start a WebTransport data stream: emit StreamStarted, any buffered data,
/// and any pre-session FIN/STOP_SENDING observations.
fn Server::start_wt_stream(self : Server, entry : StreamEntry) -> Unit {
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
    self.events.push(
      StreamStopped(stream_id=entry.id, code=entry.peer_stop_code),
    )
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
/// Reject a WebTransport data stream with a reset/STOP_SENDING pair. Client
/// initiated unidirectional streams cannot be reset by the server, so only
/// STOP_SENDING is sent for them.
fn Server::reject_wt_stream(
  self : Server,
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
/// Start streams that were buffered before the session was accepted and reject
/// streams belonging to other session IDs.
fn Server::flush_buffered_streams(self : Server) -> Unit {
  let accepted = match self.accepted_session_id {
    Some(id) => id
    None => return
  }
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
  match self.session_state {
    SessionEstablished => ()
    _ => return
  }
  let data = close_webtransport_data_frame(error_code, reason)
  self.close_session_with_final_data(error_code, reason, Some(data))
}

///|
/// Terminate the session at most once.
///
/// Emits `SessionClosed`, resets outstanding WebTransport data streams, and
/// optionally queues FIN on the CONNECT stream. The client's reset codes and
/// the session error code are not translated into the WebTransport application
/// error range here.
fn Server::close_session(
  self : Server,
  error_code : UInt32,
  reason : String,
  send_fin : Bool,
) -> Unit {
  let final_data : Bytes? = if send_fin { Some(b"") } else { None }
  self.close_session_with_final_data(error_code, reason, final_data)
}

///|
/// Terminate the session at most once, optionally sending `final_data` on the
/// CONNECT stream before FIN.
fn Server::close_session_with_final_data(
  self : Server,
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
      match self.accepted_session_id {
        Some(id) => self.actions.push(Send(stream_id=id, data~, fin=true))
        None => ()
      }
    None => ()
  }
  self.events.push(SessionClosed(error_code~, reason~))
}

///|
/// Low 32 bits of a QUIC reset code, used for `SessionClosed.error_code`.
fn low_uint32(value : UInt64) -> UInt32 {
  (value & 0xffffffffUL).to_uint()
}
