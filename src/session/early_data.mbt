///|
priv struct EarlyDataState {
  datagrams : Map[TrackAlias, Array[Bytes]]
  mut datagram_count : UInt64
  mut datagram_bytes : UInt64
  early_streams : Array[StreamId]
  mut early_stream_count : UInt64
}

///|
fn EarlyDataState::new() -> EarlyDataState {
  {
    datagrams: {},
    datagram_count: 0UL,
    datagram_bytes: 0UL,
    early_streams: [],
    early_stream_count: 0UL,
  }
}

///|
fn EarlyDataState::clear(self : EarlyDataState) -> Unit {
  self.datagrams.clear()
  self.datagram_count = 0UL
  self.datagram_bytes = 0UL
  self.early_streams.clear()
  self.early_stream_count = 0UL
}

///|
fn EarlyDataState::add_stream(self : EarlyDataState, stream : StreamId) -> Unit {
  self.early_streams.push(stream)
  self.early_stream_count = self.early_stream_count + 1UL
}

///|
fn EarlyDataState::remove_stream(
  self : EarlyDataState,
  stream : StreamId,
) -> Unit {
  let mut index = 0
  while index < self.early_streams.length() {
    if self.early_streams[index] == stream {
      ignore(self.early_streams.remove(index))
      if self.early_stream_count > 0UL {
        self.early_stream_count = self.early_stream_count - 1UL
      }
      return
    }
    index = index + 1
  }
}

///|
fn EarlyDataState::remove_datagrams(
  self : EarlyDataState,
  track_alias : TrackAlias,
) -> Array[Bytes]? {
  match self.datagrams.get(track_alias) {
    Some(list) => {
      self.datagrams.remove(track_alias)
      let count = list.length().to_uint64()
      if self.datagram_count >= count {
        self.datagram_count = self.datagram_count - count
      } else {
        self.datagram_count = 0UL
      }
      for wire in list {
        let size = wire.length().to_uint64()
        if self.datagram_bytes >= size {
          self.datagram_bytes = self.datagram_bytes - size
        } else {
          self.datagram_bytes = 0UL
        }
      }
      Some(list)
    }
    None => None
  }
}

///|
fn Session::hold_early_datagram(
  self : Session,
  track_alias : TrackAlias,
  wire : Bytes,
) -> Unit {
  let config = self.config
  if config.max_early_datagram_count == 0UL ||
    config.max_early_datagram_bytes == 0UL {
    return
  }
  let early = self.objects.early
  if early.datagram_count + 1UL > config.max_early_datagram_count {
    return
  }
  let size = wire.length().to_uint64()
  if early.datagram_bytes + size > config.max_early_datagram_bytes {
    return
  }
  if !self.can_hold_early_datagram(wire.length()) {
    return
  }
  let list = early.datagrams.get_or_init(track_alias, fn() { [] })
  list.push(wire)
  early.datagram_count = early.datagram_count + 1UL
  early.datagram_bytes = early.datagram_bytes + size
  self.buffer_counter.add_u64(size + session_retained_entry_cost)
}

///|
fn Session::drop_early_datagrams_for_alias(
  self : Session,
  track_alias : TrackAlias,
) -> Unit {
  match self.objects.early.remove_datagrams(track_alias) {
    Some(list) =>
      for wire in list {
        self.buffer_counter.subtract_u64(
          wire.length().to_uint64() + session_retained_entry_cost,
        )
      }
    None => ()
  }
}

///|
fn Session::drop_unclaimed_early_datagrams(self : Session) -> Unit {
  let aliases : Array[TrackAlias] = []
  for (track_alias, _) in self.objects.early.datagrams {
    if self.requests.track_alias_request(track_alias) is None {
      aliases.push(track_alias)
    }
  }
  for track_alias in aliases {
    self.drop_early_datagrams_for_alias(track_alias)
  }
}

///|
fn Session::drain_early_datagrams_for_alias(
  self : Session,
  track_alias : TrackAlias,
) -> Array[SessionAction] {
  let list = match self.objects.early.remove_datagrams(track_alias) {
    Some(value) => value
    None => return []
  }
  for wire in list {
    self.buffer_counter.subtract_u64(
      wire.length().to_uint64() + session_retained_entry_cost,
    )
  }
  let actions : Array[SessionAction] = []
  for wire in list {
    match self.requests.track_alias_request(track_alias) {
      Some(request_id) =>
        match self.requests.track_request(request_id) {
          Some(request) if request.can_receive_object_data() =>
            match @protocol.decode_datagram(wire) {
              Complete(Object(value), consumed) if consumed == wire.length() => {
                let priority = match value.publisher_priority {
                  Some(p) => p
                  None => request_default_priority(request)
                }
                match
                  self.validate_received_object(
                    request.track,
                    value.group_id,
                    value.object_id,
                    None,
                    priority,
                    value.status,
                    value.properties,
                    value.payload,
                    object_delivery_mode_datagram(),
                  ) {
                  Valid =>
                    self.emit_notice(
                      Datagram(
                        ObjectDatagramReceivedNotice(
                          request_id,
                          request.track,
                          value,
                        ),
                      ),
                    )
                  Malformed(reason) => {
                    actions.append(
                      self.handle_malformed_track(
                        request.track,
                        reason,
                        Some(request_id),
                        false,
                      ),
                    )
                    return actions
                  }
                  AlreadyMalformed => {
                    actions.append(self.enforce_malformed_track(request.track))
                    return actions
                  }
                }
              }
              Invalid(error) if error.field == ObjectPropertiesField => {
                let reason = malformed_reason_for_object_property_cause(
                  error.cause(),
                )
                actions.append(
                  self.handle_malformed_track(
                    request.track,
                    reason,
                    Some(request_id),
                    false,
                  ),
                )
                return actions
              }
              _ => ()
            }
          _ => ()
        }
      None => ()
    }
  }
  actions
}

///|
fn Session::stop_early_streams_in(
  self : Session,
  candidates : Array[StreamId],
  request_id : RequestId,
  stop_code : UInt64?,
) -> Array[SessionAction] {
  let actions : Array[SessionAction] = []
  for stream in candidates {
    match self.objects.incoming(stream) {
      Some(state) if state.early => {
        let peer_finished = state.peer_finished
        self.release_incoming_object_stream(stream)
        if peer_finished {
          self.router.clear_stream_kind(stream)
        } else {
          self.objects.ignore_stream(stream, request_id, false)
          match stop_code {
            Some(code) => actions.push(StopReceiving(stream, code))
            None => ()
          }
        }
      }
      _ => ()
    }
  }
  actions
}

///|
fn Session::stop_early_object_streams_for_alias(
  self : Session,
  track_alias : TrackAlias,
  request_id : RequestId,
  stop_code : UInt64?,
) -> Array[SessionAction] {
  let candidates : Array[StreamId] = []
  for stream in self.objects.early.early_streams {
    match self.objects.incoming(stream) {
      Some(state) if state.early && state.early_alias == Some(track_alias) =>
        candidates.push(stream)
      _ => ()
    }
  }
  self.stop_early_streams_in(candidates, request_id, stop_code)
}

///|
fn Session::stop_unclaimed_early_object_streams(
  self : Session,
  request_id : RequestId,
  stop_code : UInt64?,
) -> Array[SessionAction] {
  let candidates : Array[StreamId] = []
  for stream in self.objects.early.early_streams {
    match self.objects.incoming(stream) {
      Some(state) if state.early =>
        match state.early_alias {
          Some(track_alias) if self.requests.track_alias_request(track_alias)
            is None => candidates.push(stream)
          _ => ()
        }
      _ => ()
    }
  }
  self.stop_early_streams_in(candidates, request_id, stop_code)
}

///|
fn Session::drain_early_object_streams_for_alias(
  self : Session,
  track_alias : TrackAlias,
) -> Array[SessionAction] {
  let actions : Array[SessionAction] = []
  let candidates : Array[StreamId] = []
  for stream in self.objects.early.early_streams {
    match self.objects.incoming(stream) {
      Some(state) if state.early && state.early_alias == Some(track_alias) =>
        candidates.push(stream)
      _ => ()
    }
  }
  for stream in candidates {
    if self.lifecycle.is_closed() {
      break
    }
    match self.objects.incoming(stream) {
      Some(state) if state.early && state.early_alias == Some(track_alias) => {
        let notice_start = self.notices.length()
        match self.process_incoming_object_stream(stream, state) {
          Ok(more) => actions.append(more)
          Err(error) => {
            self.rollback_notices(notice_start)
            match self.resolve_error_actions(StreamData(stream, b""), error) {
              Some(handled) => actions.append(handled)
              None => {
                // A peer's early Object data produced a local-misuse
                // disposition. The acceptance itself succeeded, so resolve it
                // into a session close instead of failing the caller and
                // leaving partially routed state behind.
                let code = @protocol.session_error_protocol_violation
                actions.append(
                  self.end_session(Local(code, b""), Some(code), b""),
                )
                return actions
              }
            }
          }
        }
        if self.lifecycle.is_closed() {
          break
        }
        match self.objects.incoming(stream) {
          Some(state) if state.route is Some(_) && state.peer_finished => {
            let notice_start = self.notices.length()
            match self.finish_routed_object_stream(stream, state) {
              Ok(more) => actions.append(more)
              Err(error) => {
                self.rollback_notices(notice_start)
                match
                  self.resolve_error_actions(StreamData(stream, b""), error) {
                  Some(handled) => actions.append(handled)
                  None => {
                    let code = @protocol.session_error_protocol_violation
                    actions.append(
                      self.end_session(Local(code, b""), Some(code), b""),
                    )
                    return actions
                  }
                }
              }
            }
          }
          _ => ()
        }
      }
      _ => ()
    }
  }
  actions
}

///|
fn Session::cleanup_early_data_for_request(
  self : Session,
  request_id : RequestId,
  request : ClientRequest,
  stop_code : UInt64?,
) -> Array[SessionAction] {
  match request.track_alias {
    Some(track_alias) =>
      if self.requests.track_alias_request(track_alias) == Some(request_id) {
        self.drop_early_datagrams_for_alias(track_alias)
        self.stop_early_object_streams_for_alias(
          track_alias, request_id, stop_code,
        )
      } else {
        []
      }
    None =>
      if request.kind == Subscribing {
        self.drop_unclaimed_early_datagrams()
        self.stop_unclaimed_early_object_streams(request_id, stop_code)
      } else {
        []
      }
  }
}
