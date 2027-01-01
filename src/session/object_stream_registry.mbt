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
  mut partial_object : PartialObject?
}

///|
priv struct IncomingObjectRoute {
  request_id : RequestId
  header : @protocol.SubgroupHeader
  decoder : @protocol.SubgroupDecoder
  mut last_object_id : UInt64?
}

///|
/// Incoming Object stream payload. The receive buffer is owned by the single
/// `StreamTable` entry for the stream, not by this record.
priv struct IncomingObjectStream {
  mut pending_frame_length : Int32?
  mut pending_header_validation_length : Int32?
  mut route : IncomingObjectRoute?
  mut early : Bool
  mut early_alias : TrackAlias?
  mut peer_finished : Bool
}

///|
fn IncomingObjectStream::new() -> IncomingObjectStream {
  {
    pending_frame_length: None,
    pending_header_validation_length: None,
    route: None,
    early: false,
    early_alias: None,
    peer_finished: false,
  }
}

///|
priv struct IgnoredObjectStream {
  request_id : RequestId
  counted_active : Bool
}

///|
/// Writer-facing state for one Object group, owned by the session and keyed by
/// the group's Object stream token. `ObjectGroupWriter` is only a token plus a
/// session handle and reads or mutates this record, so there is no mirrored
/// writer state to keep in sync.
priv struct ObjectGroupState {
  subscription_stream : StreamId
  group_id : UInt64
  has_properties : Bool
  mut next_object_id : UInt64
  mut finished : Bool
  mut aborted : Bool
}

///|
/// Token-keyed Object state: pending unopened Object streams, Object stream
/// tokens, writer group states, datagram tokens, and early datagrams. Stream
/// keyed Object state lives in `StreamTable`.
priv struct ObjectStreamRegistry {
  pending_object_streams : Map[ObjectStreamToken, PendingObjectStream]
  group_streams : Map[ObjectStreamToken, StreamId]
  group_states : Map[ObjectStreamToken, ObjectGroupState]
  datagram_token_tracks : Map[DatagramToken, @protocol.TrackName]
  datagram_token_order : Array[DatagramToken]
  early : EarlyDataState
  mut next_object_token : UInt64
  mut next_datagram_token : UInt64
}

///|
fn ObjectStreamRegistry::new() -> ObjectStreamRegistry {
  {
    pending_object_streams: {},
    group_streams: {},
    group_states: {},
    datagram_token_tracks: {},
    datagram_token_order: [],
    early: EarlyDataState::new(),
    next_object_token: 0UL,
    next_datagram_token: 0UL,
  }
}

///|
fn ObjectStreamRegistry::clear(self : ObjectStreamRegistry) -> Unit {
  self.pending_object_streams.clear()
  self.group_streams.clear()
  self.group_states.clear()
  self.datagram_token_tracks.clear()
  self.datagram_token_order.clear()
  self.early.clear()
}

///|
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
fn ObjectStreamRegistry::bind_group_stream(
  self : ObjectStreamRegistry,
  token : ObjectStreamToken,
  stream : StreamId,
) -> Unit {
  self.group_streams[token] = stream
}

///|
fn ObjectStreamRegistry::release_group_stream(
  self : ObjectStreamRegistry,
  token : ObjectStreamToken,
) -> Unit {
  self.group_streams.remove(token)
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
fn ObjectStreamRegistry::cancel_pending_for_subscription(
  self : ObjectStreamRegistry,
  subscription_stream : StreamId,
  error_code : UInt64,
) -> Array[ObjectStreamToken] {
  let tokens : Array[ObjectStreamToken] = []
  self.pending_object_streams.each(fn(token, pending) {
    if pending.subscription_stream == subscription_stream {
      pending.cancelled_error_code = Some(error_code)
      tokens.push(token)
    }
  })
  tokens
}

///|
fn ObjectStreamRegistry::has_pending_work(self : ObjectStreamRegistry) -> Bool {
  !self.pending_object_streams.is_empty()
}
