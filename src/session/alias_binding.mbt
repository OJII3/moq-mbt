///|
fn Session::alias_request_ids(
  self : Session,
  track_alias : TrackAlias,
) -> Array[RequestId] {
  let ids : Array[RequestId] = []
  for (request_id, request) in self.track_requests.requests {
    if request.kind == Subscribing && request.track_alias == Some(track_alias) {
      ids.push(request_id)
    }
  }
  ids
}

///|
/// Draft 22 allows multiple concurrent subscriptions to the same Track to share
/// a Track Alias. Only a different Track conflicts with an alias in use.
fn Session::can_bind_track_alias(
  self : Session,
  request_id : RequestId,
  track_alias : TrackAlias,
  track : @protocol.TrackName,
) -> Bool {
  for (other_id, other) in self.track_requests.requests {
    if other_id != request_id &&
      other.kind == Subscribing &&
      other.track_alias == Some(track_alias) &&
      other.track != track {
      return false
    }
  }
  match self.track_requests.aliases.get(track_alias) {
    Some(owner) if owner != request_id =>
      match self.track_requests.requests.get(owner) {
        Some(other) => other.track == track
        None => false
      }
    _ => true
  }
}

///|
fn Session::bind_track_alias(
  self : Session,
  request_id : RequestId,
  track_alias : TrackAlias,
) -> Unit {
  if self.track_requests.aliases.get(track_alias) is None {
    self.track_requests.aliases[track_alias] = request_id
  }
}

///|
fn Session::release_track_alias_for_request(
  self : Session,
  request_id : RequestId,
  track_alias : TrackAlias,
) -> Unit {
  match self.track_requests.aliases.get(track_alias) {
    Some(owner) if owner == request_id => {
      self.track_requests.aliases.remove(track_alias)
      let mut reassigned = false
      for (other_id, other) in self.track_requests.requests {
        if !reassigned &&
          other_id != request_id &&
          other.kind == Subscribing &&
          other.track_alias == Some(track_alias) {
          self.track_requests.aliases[track_alias] = other_id
          reassigned = true
        }
      }
    }
    _ => ()
  }
}

///|
fn Session::select_alias_stream_request(
  self : Session,
  track_alias : TrackAlias,
) -> RequestId? {
  let mut chosen : RequestId? = None
  let mut chosen_observed = 0xffffffffffffffffUL
  let mut first_uncancelled : RequestId? = None
  for (request_id, request) in self.track_requests.requests {
    if request.kind != Subscribing ||
      request.track_alias != Some(track_alias) ||
      request.lifetime.cancelled {
      continue
    }
    if first_uncancelled is None {
      first_uncancelled = Some(request_id)
    }
    if !request.can_receive_object_data() ||
      !request.object_drain.can_observe_stream() {
      continue
    }
    if chosen is None || request.object_drain.observed_streams < chosen_observed {
      chosen = Some(request_id)
      chosen_observed = request.object_drain.observed_streams
    }
  }
  match chosen {
    Some(value) => Some(value)
    None => first_uncancelled
  }
}

///|
fn Session::select_alias_datagram_request(
  self : Session,
  track_alias : TrackAlias,
) -> RequestId? {
  let mut chosen : RequestId? = None
  for (request_id, request) in self.track_requests.requests {
    if request.kind == Subscribing &&
      request.track_alias == Some(track_alias) &&
      !request.lifetime.cancelled &&
      request.can_receive_object_data() {
      chosen = Some(request_id)
      break
    }
  }
  chosen
}
