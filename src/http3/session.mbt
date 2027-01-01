///|
fn WtCore::close_connection(self : WtCore, code : UInt64) -> Unit {
  if self.connection_closed {
    return
  }
  self.connection_closed = true
  self.actions.push(CloseConnection(code~))
}

///|
fn low_uint32(value : UInt64) -> UInt32 {
  (value & 0xffffffffUL).to_uint()
}

///|
/// Apply the peer's HTTP/3 SETTINGS. Both roles parse the same frame; the
/// server re-evaluates pending extended CONNECT requests while the client
/// sends its CONNECT request once the server enables WebTransport.
fn WtCore::apply_peer_settings(
  self : WtCore,
  settings : ClientSettings,
) -> Unit {
  self.peer_settings_received = true
  self.peer_h3_datagram = settings.h3_datagram
  self.peer_enable_webtransport = settings.enable_webtransport
  match self.role {
    WtServer => self.process_pending_requests()
    WtClient => self.apply_server_settings(settings)
  }
}

///|
/// Stop receive callbacks for every WebTransport data stream that is still
/// open when the session ends.
fn WtCore::reset_session_streams(self : WtCore) -> Unit {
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
}

///|
fn WtCore::close_session_with_final_data(
  self : WtCore,
  error_code : UInt32,
  reason : String,
  final_data : Bytes?,
  local_close : Bool,
) -> Unit {
  match self.session_state {
    SessionEstablished => ()
    _ => return
  }
  self.session_state = SessionClosed
  self.reset_session_streams()
  match final_data {
    Some(data) =>
      match self.session_stream_id {
        Some(id) => self.actions.push(Send(stream_id=id, data~, fin=true))
        None => ()
      }
    None => ()
  }
  self.events.push(SessionClosed(error_code~, reason~, local_close~))
}

///|
fn WtCore::close_session(
  self : WtCore,
  error_code : UInt32,
  reason : String,
  send_fin : Bool,
  local_close~ : Bool = false,
) -> Unit {
  let final_data : Bytes? = if send_fin { Some(b"") } else { None }
  self.close_session_with_final_data(
    error_code, reason, final_data, local_close,
  )
}

///|
/// Close the established WebTransport session from either endpoint.
///
/// Queues a DATA frame carrying a CLOSE_WEBTRANSPORT_SESSION capsule followed
/// by FIN on the CONNECT stream, resets outstanding WebTransport data streams,
/// and emits `SessionClosed`. Does nothing when the session is not established
/// or is already closed.
fn WtCore::close_webtransport_session(
  self : WtCore,
  error_code : UInt32,
  reason : String,
) -> Unit {
  match self.session_state {
    SessionEstablished => ()
    _ => return
  }
  let data = close_webtransport_data_frame(error_code, reason)
  self.close_session_with_final_data(error_code, reason, Some(data), true)
}

///|
/// Terminate the session from any state, including before the peer's response
/// established it. The client uses this when its CONNECT stream fails.
fn WtCore::fail_session(
  self : WtCore,
  error_code : UInt32,
  reason : String,
) -> Unit {
  if self.session_state == SessionClosed {
    return
  }
  self.session_state = SessionClosed
  self.reset_session_streams()
  self.events.push(SessionClosed(error_code~, reason~, local_close=true))
}
