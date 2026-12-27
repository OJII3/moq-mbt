///|
/// Advance a stream according to its role, consuming buffered input.
fn Server::pump_stream(self : Server, entry : StreamEntry) -> Unit {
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
              // Push streams and unknown stream types are drained without
              // closing them.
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
              entry.role = Request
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
        self.process_request_frames(entry)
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
/// Handle a parsed WebTransport stream preamble: start, buffer, or reject the
/// data stream depending on session state and the session ID.
fn Server::on_wt_preamble(self : Server, entry : StreamEntry) -> Unit {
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
    SessionEstablished => {
      let accepted = match self.accepted_session_id {
        Some(id) => id
        None => 0L
      }
      if session_id == accepted {
        self.start_wt_stream(entry)
      } else {
        self.reject_wt_stream(entry, h3_webtransport_buffered_stream_rejected)
      }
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
/// Route application bytes of a WebTransport data stream: emit them, buffer
/// them while the session is pending, or reject the stream.
fn Server::handle_wt_stream_data(
  self : Server,
  entry : StreamEntry,
  data : Bytes,
) -> Unit {
  if data.is_empty() {
    return
  }
  match self.session_state {
    SessionEstablished => {
      let matches = match self.accepted_session_id {
        Some(id) => id == entry.wt_session_id
        None => false
      }
      if matches {
        if !entry.started {
          self.start_wt_stream(entry)
        }
        self.events.push(StreamData(stream_id=entry.id, data~))
      } else if !entry.started {
        self.reject_wt_stream(entry, h3_webtransport_buffered_stream_rejected)
      }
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
/// Handle FIN for a WebTransport data stream.
fn Server::finish_wt_stream(self : Server, entry : StreamEntry) -> Unit {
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
/// Handle FIN for a request stream (including the CONNECT stream).
fn Server::finish_request_stream(self : Server, entry : StreamEntry) -> Unit {
  entry.peer_finished = true
  if !entry.got_headers {
    self.actions.push(
      ResetStream(stream_id=entry.id, code=h3_request_incomplete),
    )
    entry.role = Draining
    entry.q.clear()
    return
  }
  if !entry.request_processed {
    self.process_request(entry)
  }
  if entry.is_connect_session && self.session_state == SessionEstablished {
    self.close_session(0U, "", true)
  }
}

///|
/// Handle peer FIN on any stream.
fn Server::handle_stream_finished(self : Server, entry : StreamEntry) -> Unit {
  match entry.role {
    Request => self.finish_request_stream(entry)
    WTData => self.finish_wt_stream(entry)
    BidiClassify => {
      // A request stream that ended without any HTTP/3 frame.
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
/// Handle RESET_STREAM from the peer on a stream.
fn Server::handle_stream_reset(
  self : Server,
  entry : StreamEntry,
  code : UInt64,
) -> Unit {
  match entry.role {
    Request => {
      if entry.is_connect_session && self.session_state == SessionEstablished {
        self.close_session(low_uint32(code), "", false)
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
        // Remember the reset until the session is accepted so the stream can
        // still be started and reported.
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
/// Handle STOP_SENDING from the peer on a stream.
fn Server::handle_stream_stopped(
  self : Server,
  entry : StreamEntry,
  code : UInt64,
) -> Unit {
  match entry.role {
    Request =>
      if entry.is_connect_session && self.session_state == SessionEstablished {
        self.close_session(0U, "", false)
        entry.role = Draining
        entry.q.clear()
      } else if !entry.request_processed {
        entry.request_processed = true
        entry.role = Draining
        entry.q.clear()
      }
    WTData =>
      if entry.started {
        if !entry.stop_emitted {
          entry.stop_emitted = true
          self.events.push(StreamStopped(stream_id=entry.id, code~))
        }
      } else {
        entry.peer_stopped = true
        entry.peer_stop_code = code
      }
    _ => ()
  }
}

///|
/// Handle full stream closure.
fn Server::handle_stream_closed(self : Server, entry : StreamEntry) -> Unit {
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
      }
    Control | QpackEncoder | QpackDecoder =>
      self.close_connection(h3_closed_critical_stream)
    _ => ()
  }
}

///|
/// Parse control-stream frames: SETTINGS must be the first frame and must
/// appear at most once. Other frames are skipped. Unknown frames are drained.
fn Server::process_control_frames(self : Server, entry : StreamEntry) -> Unit {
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
        Some(settings) => self.apply_client_settings(settings)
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
/// Parse HTTP/3 frames on a request stream. HEADERS carry the QPACK field
/// section; DATA on the accepted CONNECT stream carries capsules. Other frames
/// are skipped.
fn Server::process_request_frames(self : Server, entry : StreamEntry) -> Unit {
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
        match decode_qpack_field_section(payload) {
          Some(fields) =>
            match decode_request(fields) {
              Some(request) => {
                entry.got_headers = true
                entry.request = Some(request)
                self.process_request(entry)
              }
              None => {
                entry.got_headers = true
                self.reject_request(entry, "400")
              }
            }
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
/// Abort the CONNECT stream after a malformed capsule and close the session.
fn Server::abort_connect_stream(self : Server, entry : StreamEntry) -> Unit {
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
/// Feed DATA-frame payload bytes of the CONNECT stream into the capsule
/// parser. Capsules may span DATA frames. Unknown capsules are drained.
fn Server::feed_capsules(
  self : Server,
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
