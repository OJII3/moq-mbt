///|
priv struct PendingObjectStream {
  subscription_stream : StreamId
  header : @protocol.SubgroupHeader
  mut cancelled_error_code : UInt64?
  mut finish_requested : Bool
  mut finish_time_ms : UInt64?
}

///|
priv struct OutgoingObjectStream {
  subscription_stream : StreamId
  header : @protocol.SubgroupHeader
  token : ObjectStreamToken
  mut previous_object_id : UInt64?
  mut resolved_subgroup_id : UInt64?
  mut finishing : Bool
  mut abort_sent : Bool
  mut pending_send_count : UInt64
  mut delivery_deadline_ms : UInt64?
  mut partial_object : PartialObject?
}

///|
priv struct IncomingObjectRoute {
  request_id : RequestId
  header : @protocol.SubgroupHeader
  decoder : @protocol.SubgroupDecoder
}

///|
priv struct IncomingObjectStream {
  buffer : ByteQueue
  mut pending_frame_length : Int32?
  mut pending_header_validation_length : Int32?
  mut route : IncomingObjectRoute?
}

///|
fn IncomingObjectStream::new(counter : BufferCounter) -> IncomingObjectStream {
  {
    buffer: ByteQueue::tracked(counter),
    pending_frame_length: None,
    pending_header_validation_length: None,
    route: None,
  }
}

///|
priv struct IgnoredObjectStream {
  request_id : RequestId
  counted_active : Bool
}

///|
/// Owns every object-stream map and token counter: pending groups waiting for
/// `StreamOpened`, outgoing streams bound to a token, incoming streams with
/// their retained buffers, ignored streams, and the count of outgoing streams
/// with a delivery deadline.
///
/// Token allocation, the pending-to-outgoing handoff, and the deadline count
/// all change together, so they are only updated through these methods.
priv struct ObjectStreamRegistry {
  incoming_object_streams : Map[StreamId, IncomingObjectStream]
  ignored_object_streams : Map[StreamId, IgnoredObjectStream]
  pending_object_streams : Map[ObjectStreamToken, PendingObjectStream]
  outgoing_object_streams : Map[StreamId, OutgoingObjectStream]
  group_streams : Map[ObjectStreamToken, StreamId]
  datagram_token_tracks : Map[DatagramToken, @protocol.TrackName]
  datagram_token_order : Array[DatagramToken]
  mut next_object_token : UInt64
  mut next_datagram_token : UInt64
  mut timed_outgoing_streams : Int32
}

///|
fn ObjectStreamRegistry::new() -> ObjectStreamRegistry {
  {
    incoming_object_streams: {},
    ignored_object_streams: {},
    pending_object_streams: {},
    outgoing_object_streams: {},
    group_streams: {},
    datagram_token_tracks: {},
    datagram_token_order: [],
    next_object_token: 0UL,
    next_datagram_token: 0UL,
    timed_outgoing_streams: 0,
  }
}

///|
fn ObjectStreamRegistry::clear(self : ObjectStreamRegistry) -> Unit {
  self.incoming_object_streams.clear()
  self.ignored_object_streams.clear()
  self.pending_object_streams.clear()
  self.outgoing_object_streams.clear()
  self.group_streams.clear()
  self.datagram_token_tracks.clear()
  self.datagram_token_order.clear()
  self.timed_outgoing_streams = 0
}

///|
/// Allocate the next Object stream token and register a pending group for it.
fn ObjectStreamRegistry::open_pending(
  self : ObjectStreamRegistry,
  subscription_stream : StreamId,
  header : @protocol.SubgroupHeader,
) -> ObjectStreamToken {
  let token = ObjectStreamToken(self.next_object_token)
  self.next_object_token = token.to_uint64() + 1UL
  self.pending_object_streams[token] = {
    subscription_stream,
    header,
    cancelled_error_code: None,
    finish_requested: false,
    finish_time_ms: None,
  }
  token
}

///|
fn ObjectStreamRegistry::allocate_datagram_token(
  self : ObjectStreamRegistry,
) -> DatagramToken {
  let token = DatagramToken(self.next_datagram_token)
  self.next_datagram_token = token.to_uint64() + 1UL
  token
}

///|
/// Record the track a Datagram token was sent for. Recording a known token
/// keeps its existing position in the eviction order. A zero `limit` keeps
/// every record; otherwise the oldest recorded token is evicted until the
/// number of entries fits the limit.
fn ObjectStreamRegistry::record_datagram_track(
  self : ObjectStreamRegistry,
  token : DatagramToken,
  track : @protocol.TrackName,
  limit : UInt64,
) -> Unit {
  if self.datagram_token_tracks.get(token) is None {
    self.datagram_token_order.push(token)
  }
  self.datagram_token_tracks[token] = track
  if limit > 0UL {
    while self.datagram_token_order.length().to_uint64() > limit {
      let oldest = self.datagram_token_order.remove(0)
      ignore(self.datagram_token_tracks.remove(oldest))
    }
  }
}

///|
fn ObjectStreamRegistry::datagram_track(
  self : ObjectStreamRegistry,
  token : DatagramToken,
) -> @protocol.TrackName? {
  self.datagram_token_tracks.get(token)
}

///|
fn ObjectStreamRegistry::stream_for_token(
  self : ObjectStreamRegistry,
  token : ObjectStreamToken,
) -> StreamId? {
  self.group_streams.get(token)
}

///|
fn ObjectStreamRegistry::pending(
  self : ObjectStreamRegistry,
  token : ObjectStreamToken,
) -> PendingObjectStream? {
  self.pending_object_streams.get(token)
}

///|
fn ObjectStreamRegistry::remove_pending(
  self : ObjectStreamRegistry,
  token : ObjectStreamToken,
) -> PendingObjectStream? {
  match self.pending_object_streams.get(token) {
    Some(pending) => {
      self.pending_object_streams.remove(token)
      Some(pending)
    }
    None => None
  }
}

///|
fn ObjectStreamRegistry::has_pending_for(
  self : ObjectStreamRegistry,
  subscription_stream : StreamId,
) -> Bool {
  for (_, pending) in self.pending_object_streams {
    if pending.subscription_stream == subscription_stream {
      return true
    }
  }
  false
}

///|
/// Cancel every pending group of a subscription that is not cancelled already.
fn ObjectStreamRegistry::cancel_pending_for_subscription(
  self : ObjectStreamRegistry,
  subscription_stream : StreamId,
  error_code : UInt64,
) -> Unit {
  self.pending_object_streams.each(fn(_, pending) {
    if pending.subscription_stream == subscription_stream {
      pending.cancelled_error_code = Some(error_code)
    }
  })
}

///|
/// Mark pending groups whose Subgroup delivery deadline has passed as
/// cancelled. `deadline_for` maps a subscription stream and finish time to the
/// absolute deadline in the session clock domain.
fn ObjectStreamRegistry::expire_pending_finishes(
  self : ObjectStreamRegistry,
  now_ms : UInt64,
  deadline_for : (StreamId, UInt64) -> UInt64?,
  error_code : UInt64,
) -> Unit {
  for (_, pending) in self.pending_object_streams {
    if pending.cancelled_error_code is None {
      match pending.finish_time_ms {
        Some(time) =>
          if deadline_for(pending.subscription_stream, time) is Some(deadline) &&
            @moq_core.deadline_reached(now_ms, deadline) {
            pending.cancelled_error_code = Some(error_code)
          }
        None => ()
      }
    }
  }
}

///|
fn ObjectStreamRegistry::earliest_pending_deadline(
  self : ObjectStreamRegistry,
  earliest : UInt64?,
  deadline_for : (StreamId, UInt64) -> UInt64?,
) -> UInt64? {
  let mut result = earliest
  for (_, pending) in self.pending_object_streams {
    if pending.cancelled_error_code is None {
      match pending.finish_time_ms {
        Some(time) =>
          match deadline_for(pending.subscription_stream, time) {
            Some(deadline) =>
              result = @moq_core.min_deadline(result, Some(deadline))
            None => ()
          }
        None => ()
      }
    }
  }
  result
}

///|
fn ObjectStreamRegistry::outgoing(
  self : ObjectStreamRegistry,
  stream : StreamId,
) -> OutgoingObjectStream? {
  self.outgoing_object_streams.get(stream)
}

///|
/// Bind an opened Object stream to its token and count it as timed when it
/// already carries a delivery deadline.
fn ObjectStreamRegistry::register_outgoing(
  self : ObjectStreamRegistry,
  stream : StreamId,
  outgoing : OutgoingObjectStream,
) -> Unit {
  if outgoing.delivery_deadline_ms is Some(_) {
    self.timed_outgoing_streams = self.timed_outgoing_streams + 1
  }
  self.outgoing_object_streams[stream] = outgoing
  self.group_streams[outgoing.token] = stream
}

///|
/// Remove an outgoing stream and its token binding, returning the removed
/// record so the session can update the owning subscription counters.
fn ObjectStreamRegistry::close_outgoing(
  self : ObjectStreamRegistry,
  stream : StreamId,
) -> OutgoingObjectStream? {
  match self.outgoing_object_streams.get(stream) {
    Some(outgoing) => {
      if outgoing.delivery_deadline_ms is Some(_) {
        self.timed_outgoing_streams = self.timed_outgoing_streams - 1
      }
      self.outgoing_object_streams.remove(stream)
      self.group_streams.remove(outgoing.token)
      Some(outgoing)
    }
    None => None
  }
}

///|
/// Set the delivery deadline of an outgoing stream, counting the stream as
/// timed exactly once when it first gains a deadline.
fn ObjectStreamRegistry::note_outgoing_deadline(
  self : ObjectStreamRegistry,
  outgoing : OutgoingObjectStream,
  deadline : UInt64?,
) -> Unit {
  if outgoing.delivery_deadline_ms is None && deadline is Some(_) {
    self.timed_outgoing_streams = self.timed_outgoing_streams + 1
  } else if outgoing.delivery_deadline_ms is Some(_) && deadline is None {
    self.timed_outgoing_streams = self.timed_outgoing_streams - 1
  }
  outgoing.delivery_deadline_ms = deadline
}

///|
fn ObjectStreamRegistry::outgoing_streams_for(
  self : ObjectStreamRegistry,
  subscription_stream : StreamId,
) -> Array[StreamId] {
  self.outgoing_object_streams
  .iter()
  .filter_map(fn(entry) {
    let (stream, outgoing) = entry
    if outgoing.subscription_stream == subscription_stream {
      Some(stream)
    } else {
      None
    }
  })
  .to_array()
}

///|
fn ObjectStreamRegistry::has_outgoing_for(
  self : ObjectStreamRegistry,
  subscription_stream : StreamId,
) -> Bool {
  for (_, outgoing) in self.outgoing_object_streams {
    if outgoing.subscription_stream == subscription_stream {
      return true
    }
  }
  false
}

///|
/// Return every outgoing stream whose delivery deadline has passed.
fn ObjectStreamRegistry::expire_outgoing_streams(
  self : ObjectStreamRegistry,
  now_ms : UInt64,
) -> Array[StreamId] {
  let streams : Array[StreamId] = []
  if self.timed_outgoing_streams > 0 {
    for (stream, outgoing) in self.outgoing_object_streams {
      if outgoing.delivery_deadline_ms is Some(deadline) &&
        @moq_core.deadline_reached(now_ms, deadline) {
        streams.push(stream)
      }
    }
  }
  streams
}

///|
fn ObjectStreamRegistry::earliest_outgoing_deadline(
  self : ObjectStreamRegistry,
  earliest : UInt64?,
) -> UInt64? {
  let mut result = earliest
  if self.timed_outgoing_streams > 0 {
    for (_, outgoing) in self.outgoing_object_streams {
      match outgoing.delivery_deadline_ms {
        Some(deadline) =>
          result = @moq_core.min_deadline(result, Some(deadline))
        None => ()
      }
    }
  }
  result
}

///|
fn ObjectStreamRegistry::incoming(
  self : ObjectStreamRegistry,
  stream : StreamId,
) -> IncomingObjectStream? {
  self.incoming_object_streams.get(stream)
}

///|
fn ObjectStreamRegistry::incoming_or_init(
  self : ObjectStreamRegistry,
  stream : StreamId,
  counter : BufferCounter,
) -> IncomingObjectStream {
  self.incoming_object_streams.get_or_init(stream, fn() {
    IncomingObjectStream::new(counter)
  })
}

///|
/// Clear the retained bytes before dropping the tracked queue so the session
/// buffer counter never keeps bytes for an unreachable stream.
fn ObjectStreamRegistry::release_incoming(
  self : ObjectStreamRegistry,
  stream : StreamId,
) -> Unit {
  match self.incoming_object_streams.get(stream) {
    Some(state) => state.buffer.clear()
    None => ()
  }
  self.incoming_object_streams.remove(stream)
}

///|
fn ObjectStreamRegistry::has_incoming_for(
  self : ObjectStreamRegistry,
  request_id : RequestId,
) -> Bool {
  for (_, incoming) in self.incoming_object_streams {
    if incoming.route is Some(route) && route.request_id == request_id {
      return true
    }
  }
  false
}

///|
fn ObjectStreamRegistry::incoming_streams_for(
  self : ObjectStreamRegistry,
  request_id : RequestId,
) -> Array[StreamId] {
  self.incoming_object_streams
  .iter()
  .filter_map(fn(entry) {
    let (stream, state) = entry
    if state.route is Some(route) && route.request_id == request_id {
      Some(stream)
    } else {
      None
    }
  })
  .to_array()
}

///|
fn ObjectStreamRegistry::is_ignored(
  self : ObjectStreamRegistry,
  stream : StreamId,
) -> Bool {
  self.ignored_object_streams.get(stream) is Some(_)
}

///|
fn ObjectStreamRegistry::ignore_stream(
  self : ObjectStreamRegistry,
  stream : StreamId,
  request_id : RequestId,
  counted_active : Bool,
) -> Unit {
  self.ignored_object_streams[stream] = { request_id, counted_active, }
}

///|
fn ObjectStreamRegistry::remove_ignored(
  self : ObjectStreamRegistry,
  stream : StreamId,
) -> IgnoredObjectStream? {
  match self.ignored_object_streams.get(stream) {
    Some(ignored) => {
      self.ignored_object_streams.remove(stream)
      Some(ignored)
    }
    None => None
  }
}

///|
/// Whether any object stream still holds session-drain work.
fn ObjectStreamRegistry::has_active_work(self : ObjectStreamRegistry) -> Bool {
  !self.incoming_object_streams.is_empty() ||
  !self.ignored_object_streams.is_empty() ||
  !self.pending_object_streams.is_empty() ||
  !self.outgoing_object_streams.is_empty()
}
