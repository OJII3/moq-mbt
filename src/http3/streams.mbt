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

///|
fn WtCore::release_buffered(self : WtCore, entry : StreamEntry) -> Unit {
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
fn WtCore::start_wt_stream(self : WtCore, entry : StreamEntry) -> Unit {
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
/// Peer-initiated unidirectional streams cannot be reset by the receiving
/// endpoint (RFC 9000 §19.5), so only STOP_SENDING is sent for them.
fn WtCore::reject_wt_stream(
  self : WtCore,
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
fn WtCore::flush_buffered_streams(self : WtCore) -> Unit {
  let accepted = match self.session_stream_id {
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
fn WtCore::pump_stream(self : WtCore, entry : StreamEntry) -> Unit {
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
            } else if self.role == WtServer {
              entry.role = Request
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
        self.process_request_stream_frames(entry)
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
fn WtCore::on_wt_preamble(self : WtCore, entry : StreamEntry) -> Unit {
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
      let accepted = match self.session_stream_id {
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
fn WtCore::handle_wt_stream_data(
  self : WtCore,
  entry : StreamEntry,
  data : Bytes,
) -> Unit {
  if data.is_empty() {
    return
  }
  match self.session_state {
    SessionEstablished => {
      let matches = match self.session_stream_id {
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
fn WtCore::finish_wt_stream(self : WtCore, entry : StreamEntry) -> Unit {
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
fn WtCore::finish_request_stream(self : WtCore, entry : StreamEntry) -> Unit {
  entry.peer_finished = true
  if !entry.got_headers {
    self.actions.push(
      ResetStream(stream_id=entry.id, code=h3_request_incomplete),
    )
    entry.role = Draining
    entry.q.clear()
    if self.role == WtClient {
      self.fail_session(
        0U, "WebTransport CONNECT stream closed before response",
      )
    }
    return
  }
  if self.role == WtServer && !entry.request_processed {
    self.process_request(entry)
  }
  if entry.is_connect_session && self.session_state == SessionEstablished {
    self.close_session(0U, "", true)
  }
}

///|
fn WtCore::handle_stream_finished(self : WtCore, entry : StreamEntry) -> Unit {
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
fn WtCore::handle_stream_reset(
  self : WtCore,
  entry : StreamEntry,
  code : UInt64,
) -> Unit {
  match entry.role {
    Request => {
      if entry.is_connect_session && self.session_state == SessionEstablished {
        self.close_session(low_uint32(code), "", false)
      } else if self.role == WtClient && self.session_state == SessionIdle {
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
fn WtCore::handle_stream_stopped(
  self : WtCore,
  entry : StreamEntry,
  code : UInt64,
) -> Unit {
  match entry.role {
    Request =>
      if entry.is_connect_session && self.session_state == SessionEstablished {
        self.close_session(0U, "", false)
        entry.role = Draining
        entry.q.clear()
      } else if self.role == WtClient && self.session_state == SessionIdle {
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
fn WtCore::handle_stream_closed(self : WtCore, entry : StreamEntry) -> Unit {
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
      } else if self.role == WtClient && self.session_state == SessionIdle {
        self.fail_session(0U, "WebTransport CONNECT stream closed")
      }
    Control | QpackEncoder | QpackDecoder =>
      self.close_connection(h3_closed_critical_stream)
    _ => ()
  }
}

///|
fn WtCore::process_control_frames(self : WtCore, entry : StreamEntry) -> Unit {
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
        Some(settings) => self.apply_peer_settings(settings)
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
/// Parse frames on the CONNECT request stream. The frame loop, DATA/capsule
/// handling, and size limits are shared; the HEADERS payload is interpreted
/// as a CONNECT request on the server and as a response on the client.
fn WtCore::process_request_stream_frames(
  self : WtCore,
  entry : StreamEntry,
) -> Unit {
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
        match self.role {
          WtServer =>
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
          WtClient => {
            entry.got_headers = true
            match decode_qpack_field_section(payload) {
              Some(fields) => self.process_response_fields(entry, fields)
              None => {
                self.close_connection(qpack_decompression_failed)
                return
              }
            }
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
fn WtCore::abort_connect_stream(self : WtCore, entry : StreamEntry) -> Unit {
  self.actions.push(ResetStream(stream_id=entry.id, code=h3_message_error))
  if self.session_state == SessionEstablished {
    self.close_session(0U, "", false, local_close=true)
  }
  entry.cap_closed = true
  entry.role = Draining
  entry.q.clear()
  entry.cap_q.clear()
}

///|
fn WtCore::feed_capsules(
  self : WtCore,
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
