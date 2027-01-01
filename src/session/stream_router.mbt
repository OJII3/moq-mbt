///|
priv struct StreamRouter {
  request_stream_routes : Map[StreamId, RequestStreamOwner]
  closed_request_stream_routes : Array[StreamId]
  discarded_request_stream_routes : Array[StreamId]
  inbound_buffers : Map[StreamId, ByteQueue]
  inbound_stream_kinds : Map[StreamId, InboundStreamKind]
  inbound_unclassified_buffers : Map[StreamId, ByteQueue]
  peer_request_ids : Map[RequestId, StreamId]
  peer_update_ids : Map[RequestId, StreamId]
  peer_update_id_history : Array[RequestId]
  request_goaway_messages : Map[StreamId, @protocol.GoAwayMessage]
  request_goaway_deadlines : Map[StreamId, UInt64]
  sent_request_goaway_streams : Map[StreamId, Bool]
  sent_request_goaway_deadlines : Map[StreamId, UInt64]
}

///|
fn StreamRouter::new() -> StreamRouter {
  {
    request_stream_routes: {},
    closed_request_stream_routes: [],
    discarded_request_stream_routes: [],
    inbound_buffers: {},
    inbound_stream_kinds: {},
    inbound_unclassified_buffers: {},
    peer_request_ids: {},
    peer_update_ids: {},
    peer_update_id_history: [],
    request_goaway_messages: {},
    request_goaway_deadlines: {},
    sent_request_goaway_streams: {},
    sent_request_goaway_deadlines: {},
  }
}

///|
fn StreamRouter::clear(self : StreamRouter) -> Unit {
  self.request_stream_routes.clear()
  self.closed_request_stream_routes.clear()
  self.discarded_request_stream_routes.clear()
  self.inbound_buffers.clear()
  self.inbound_stream_kinds.clear()
  self.inbound_unclassified_buffers.clear()
  self.peer_request_ids.clear()
  self.peer_update_ids.clear()
  self.peer_update_id_history.clear()
  self.request_goaway_messages.clear()
  self.request_goaway_deadlines.clear()
  self.sent_request_goaway_streams.clear()
  self.sent_request_goaway_deadlines.clear()
}

///|
fn StreamRouter::owner(
  self : StreamRouter,
  stream : StreamId,
) -> RequestStreamOwner? {
  self.request_stream_routes.get(stream)
}

///|
fn StreamRouter::set_owner(
  self : StreamRouter,
  stream : StreamId,
  owner : RequestStreamOwner,
) -> Unit {
  self.request_stream_routes[stream] = owner
}

///|
fn StreamRouter::remove_owner(self : StreamRouter, stream : StreamId) -> Unit {
  self.request_stream_routes.remove(stream)
}

///|
fn StreamRouter::has_route(self : StreamRouter, stream : StreamId) -> Bool {
  self.request_stream_routes.get(stream) is Some(_)
}

///|
fn StreamRouter::stream_kind(
  self : StreamRouter,
  stream : StreamId,
) -> InboundStreamKind? {
  self.inbound_stream_kinds.get(stream)
}

///|
fn StreamRouter::set_stream_kind(
  self : StreamRouter,
  stream : StreamId,
  kind : InboundStreamKind,
) -> Unit {
  self.inbound_stream_kinds[stream] = kind
}

///|
fn StreamRouter::clear_stream_kind(
  self : StreamRouter,
  stream : StreamId,
) -> Unit {
  self.inbound_stream_kinds.remove(stream)
}

///|
fn StreamRouter::inbound_buffer(
  self : StreamRouter,
  stream : StreamId,
) -> ByteQueue? {
  self.inbound_buffers.get(stream)
}

///|
fn StreamRouter::set_inbound_buffer(
  self : StreamRouter,
  stream : StreamId,
  buffer : ByteQueue,
) -> Unit {
  self.inbound_buffers[stream] = buffer
}

///|
fn StreamRouter::release_inbound_buffer(
  self : StreamRouter,
  stream : StreamId,
) -> Unit {
  match self.inbound_buffers.get(stream) {
    Some(buffer) => buffer.clear()
    None => ()
  }
  self.inbound_buffers.remove(stream)
}

///|
fn StreamRouter::has_inbound_buffer(
  self : StreamRouter,
  stream : StreamId,
) -> Bool {
  match self.inbound_buffers.get(stream) {
    Some(buffer) => !buffer.is_empty()
    None => false
  }
}

///|
fn StreamRouter::unclassified_buffer(
  self : StreamRouter,
  stream : StreamId,
) -> ByteQueue? {
  self.inbound_unclassified_buffers.get(stream)
}

///|
fn StreamRouter::set_unclassified_buffer(
  self : StreamRouter,
  stream : StreamId,
  buffer : ByteQueue,
) -> Unit {
  self.inbound_unclassified_buffers[stream] = buffer
}

///|
fn StreamRouter::remove_unclassified_buffer(
  self : StreamRouter,
  stream : StreamId,
) -> Unit {
  self.inbound_unclassified_buffers.remove(stream)
}

///|
fn StreamRouter::release_unclassified_buffer(
  self : StreamRouter,
  stream : StreamId,
) -> Unit {
  match self.inbound_unclassified_buffers.get(stream) {
    Some(buffer) => buffer.clear()
    None => ()
  }
  self.inbound_unclassified_buffers.remove(stream)
}

///|
fn StreamRouter::has_unclassified_buffer(
  self : StreamRouter,
  stream : StreamId,
) -> Bool {
  self.inbound_unclassified_buffers.get(stream) is Some(_)
}

///|
fn StreamRouter::peer_request_stream(
  self : StreamRouter,
  request_id : RequestId,
) -> StreamId? {
  self.peer_request_ids.get(request_id)
}

///|
fn StreamRouter::map_peer_request(
  self : StreamRouter,
  request_id : RequestId,
  stream : StreamId,
) -> Unit {
  self.peer_request_ids[request_id] = stream
}

///|
fn StreamRouter::peer_request_id_seen(
  self : StreamRouter,
  request_id : RequestId,
) -> Bool {
  self.peer_request_ids.get(request_id) is Some(_) ||
  self.peer_update_ids.get(request_id) is Some(_) ||
  self.peer_update_id_history.contains(request_id)
}

///|
fn StreamRouter::register_peer_update(
  self : StreamRouter,
  update_id : RequestId,
  stream : StreamId,
) -> Unit {
  self.peer_update_ids[update_id] = stream
}

///|
fn StreamRouter::release_peer_update(
  self : StreamRouter,
  update_id : RequestId,
  history_limit : UInt64,
) -> Unit {
  if self.peer_update_ids.get(update_id) is Some(_) {
    self.peer_update_ids.remove(update_id)
    self.peer_update_id_history.push(update_id)
    if history_limit > 0UL {
      while self.peer_update_id_history.length().to_uint64() > history_limit {
        ignore(self.peer_update_id_history.remove(0))
      }
    }
  }
}

///|
fn StreamRouter::release_peer_update_ids_for_stream(
  self : StreamRouter,
  stream : StreamId,
  history_limit : UInt64,
) -> Unit {
  let ids = self.peer_update_ids
    .iter()
    .filter_map(fn(entry) {
      let (update_id, mapped_stream) = entry
      if mapped_stream == stream {
        Some(update_id)
      } else {
        None
      }
    })
    .to_array()
  for update_id in ids {
    self.release_peer_update(update_id, history_limit)
  }
}

///|
fn StreamRouter::release_peer_request_ids_for_stream(
  self : StreamRouter,
  stream : StreamId,
) -> Unit {
  let ids = self.peer_request_ids
    .iter()
    .filter_map(fn(entry) {
      let (request_id, mapped_stream) = entry
      if mapped_stream == stream {
        Some(request_id)
      } else {
        None
      }
    })
    .to_array()
  for request_id in ids {
    self.peer_request_ids.remove(request_id)
  }
}

///|
fn StreamRouter::mark_request_goaway(
  self : StreamRouter,
  stream : StreamId,
  message : @protocol.GoAwayMessage,
  deadline : UInt64?,
) -> Unit {
  self.request_goaway_messages[stream] = message
  match deadline {
    Some(value) => self.request_goaway_deadlines[stream] = value
    None => ()
  }
}

///|
fn StreamRouter::has_request_goaway(
  self : StreamRouter,
  stream : StreamId,
) -> Bool {
  self.request_goaway_messages.get(stream) is Some(_)
}

///|
/// Arm deadlines for received request-stream GOAWAY messages that arrived
/// before the session clock was initialized. The GOAWAY message carries the
/// timeout, so no peer input has to fail with a local clock precondition.
fn StreamRouter::arm_request_goaway_deadlines(
  self : StreamRouter,
  now_ms : UInt64,
) -> Unit {
  for (stream, message) in self.request_goaway_messages {
    if message.timeout_ms > 0UL &&
      !self.request_goaway_deadlines.contains(stream) {
      self.request_goaway_deadlines[stream] = @primitives.deadline_after(
        now_ms,
        message.timeout_ms,
      )
    }
  }
}

///|
fn StreamRouter::request_goaway_message(
  self : StreamRouter,
  stream : StreamId,
) -> @protocol.GoAwayMessage? {
  self.request_goaway_messages.get(stream)
}

///|
fn StreamRouter::mark_sent_request_goaway(
  self : StreamRouter,
  stream : StreamId,
  deadline : UInt64?,
) -> Unit {
  self.sent_request_goaway_streams[stream] = true
  match deadline {
    Some(value) => self.sent_request_goaway_deadlines[stream] = value
    None => ()
  }
}

///|
fn StreamRouter::has_sent_request_goaway(
  self : StreamRouter,
  stream : StreamId,
) -> Bool {
  self.sent_request_goaway_streams.get(stream) is Some(_)
}

///|
fn StreamRouter::clear_request_goaway(
  self : StreamRouter,
  stream : StreamId,
) -> Unit {
  self.request_goaway_messages.remove(stream)
  self.request_goaway_deadlines.remove(stream)
  self.sent_request_goaway_streams.remove(stream)
  self.sent_request_goaway_deadlines.remove(stream)
}

///|
fn StreamRouter::clear_request_goaway_deadline(
  self : StreamRouter,
  stream : StreamId,
) -> Unit {
  self.request_goaway_deadlines.remove(stream)
  self.sent_request_goaway_deadlines.remove(stream)
}

///|
fn StreamRouter::take_expired_request_goaways(
  self : StreamRouter,
  now_ms : UInt64,
) -> Array[StreamId] {
  let expired : Array[StreamId] = []
  for (stream, deadline) in self.request_goaway_deadlines {
    if now_ms >= deadline {
      expired.push(stream)
    }
  }
  for stream in expired {
    self.request_goaway_deadlines.remove(stream)
  }
  expired
}

///|
fn StreamRouter::take_expired_sent_request_goaways(
  self : StreamRouter,
  now_ms : UInt64,
) -> Array[StreamId] {
  let expired : Array[StreamId] = []
  for (stream, deadline) in self.sent_request_goaway_deadlines {
    if now_ms >= deadline {
      expired.push(stream)
    }
  }
  for stream in expired {
    self.sent_request_goaway_deadlines.remove(stream)
  }
  expired
}

///|
fn StreamRouter::earliest_request_goaway_deadline(
  self : StreamRouter,
  earliest : UInt64?,
) -> UInt64? {
  let mut result = earliest
  for (_, deadline) in self.request_goaway_deadlines {
    result = @primitives.min_deadline(result, Some(deadline))
  }
  for (_, deadline) in self.sent_request_goaway_deadlines {
    result = @primitives.min_deadline(result, Some(deadline))
  }
  result
}

///|
fn StreamRouter::is_closed_route(
  self : StreamRouter,
  stream : StreamId,
) -> Bool {
  self.closed_request_stream_routes.contains(stream)
}

///|
fn StreamRouter::mark_closed_route(
  self : StreamRouter,
  stream : StreamId,
) -> Unit {
  self.closed_request_stream_routes.push(stream)
}

///|
fn StreamRouter::evict_closed_routes(
  self : StreamRouter,
  limit : UInt64,
) -> Array[StreamId] {
  let evicted : Array[StreamId] = []
  if limit == 0UL {
    return evicted
  }
  while self.closed_request_stream_routes.length().to_uint64() > limit {
    let oldest = self.closed_request_stream_routes.remove(0)
    self.remove_owner(oldest)
    self.release_peer_request_ids_for_stream(oldest)
    self.clear_request_goaway(oldest)
    self.inbound_stream_kinds[oldest] = Discarded
    self.discarded_request_stream_routes.push(oldest)
    evicted.push(oldest)
  }
  while self.discarded_request_stream_routes.length().to_uint64() > limit {
    let expired = self.discarded_request_stream_routes.remove(0)
    if self.inbound_stream_kinds.get(expired) is Some(Discarded) {
      self.inbound_stream_kinds.remove(expired)
    }
  }
  evicted
}

///|
fn StreamRouter::clear_discarded_stream(
  self : StreamRouter,
  stream : StreamId,
) -> Unit {
  self.inbound_stream_kinds.remove(stream)
  self.release_inbound_buffer(stream)
  self.release_unclassified_buffer(stream)
  match self.discarded_request_stream_routes.search(stream) {
    Some(index) => ignore(self.discarded_request_stream_routes.remove(index))
    None => ()
  }
}

///|
fn StreamRouter::metadata_entry_count(self : StreamRouter) -> UInt64 {
  self.closed_request_stream_routes.length().to_uint64() +
  self.discarded_request_stream_routes.length().to_uint64() +
  self.peer_update_id_history.length().to_uint64()
}
