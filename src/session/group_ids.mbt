///|
/// Returns an initial Group ID derived from an epoch timestamp in milliseconds,
/// reserving 1024 Group IDs per millisecond. A publisher that may restart
/// against a relay that still remembers earlier track locations can use this
/// (or a persisted `Session::next_group_id` cursor) as `initial_group_id`.
/// This assumes the epoch clock does not move backwards and that a track
/// allocates at most 1024 Group IDs per millisecond. Inputs beyond
/// `UInt64::MAX / 1024` saturate to `UInt64::MAX`, leaving no allocatable
/// Group ID.
pub fn initial_group_id_from_epoch_ms(epoch_ms : UInt64) -> UInt64 {
  if epoch_ms > 0xffffffffffffffffUL / 1024UL {
    0xffffffffffffffffUL
  } else {
    epoch_ms * 1024UL
  }
}

///|
fn TrackRequestsState::group_id_cursor(
  self : TrackRequestsState,
  track : @protocol.TrackName,
) -> UInt64? {
  let mut index = 0
  while index < self.group_id_cursors.length() {
    let cursor = self.group_id_cursors[index]
    if cursor.track == track {
      return Some(cursor.next)
    }
    index = index + 1
  }
  None
}

///|
fn TrackRequestsState::set_group_id_cursor(
  self : TrackRequestsState,
  track : @protocol.TrackName,
  next : UInt64,
) -> Unit {
  let mut index = 0
  while index < self.group_id_cursors.length() {
    if self.group_id_cursors[index].track == track {
      self.group_id_cursors[index].next = next
      return
    }
    index = index + 1
  }
  self.group_id_cursors.push({ track, next, })
}

///|
fn TrackRequestsState::raise_group_id_cursor(
  self : TrackRequestsState,
  track : @protocol.TrackName,
  next : UInt64,
) -> Unit {
  match self.group_id_cursor(track) {
    Some(current) => if next > current { self.set_group_id_cursor(track, next) }
    None => self.set_group_id_cursor(track, next)
  }
}

///|
fn Session::observe_group_id(
  self : Session,
  request_id : RequestId,
  group_id : UInt64,
) -> Unit {
  match self.requests.track_request(request_id) {
    Some(request) if request.locally_initiated && request.kind == Publishing =>
      if group_id == 0xffffffffffffffffUL {
        self.requests.track_requests.raise_group_id_cursor(
          request.track,
          group_id,
        )
      } else {
        self.requests.track_requests.raise_group_id_cursor(
          request.track,
          group_id + 1UL,
        )
      }
    _ => ()
  }
}

///|
fn Session::allocate_group_id_for_request(
  self : Session,
  request_id : RequestId,
) -> Result[UInt64, SessionError] {
  let track = match self.requests.track_request(request_id) {
    Some(request) if request.locally_initiated &&
      request.kind == Publishing &&
      !request.is_terminal() => request.track
    Some(_) => return Err(UnexpectedMessage)
    None => return Err(UnknownRequest)
  }
  self.allocate_group_id_for_track_requests(track)
}

///|
fn Session::allocate_group_id_for_subscription_stream(
  self : Session,
  subscription_stream : StreamId,
) -> Result[UInt64?, SessionError] {
  let publisher = match
    self.active_subscription_publisher(subscription_stream) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  match self.requests.track_request(publisher.publisher_request_id) {
    Some(request) if request.locally_initiated &&
      request.kind == Publishing &&
      !request.is_terminal() =>
      match self.allocate_group_id_for_request(publisher.publisher_request_id) {
        Ok(value) => Ok(Some(value))
        Err(error) => Err(error)
      }
    Some(_) => Ok(None)
    None => Err(UnknownRequest)
  }
}

///|
fn Session::local_publishing_request_ids(
  self : Session,
  track : @protocol.TrackName,
) -> Array[RequestId] {
  let ids : Array[RequestId] = []
  for (request_id, request) in self.requests.track_requests.requests {
    if request.locally_initiated &&
      request.kind == Publishing &&
      !request.is_terminal() &&
      request.track == track {
      ids.push(request_id)
    }
  }
  ids
}

///|
fn Session::allocate_group_id_for_track_requests(
  self : Session,
  track : @protocol.TrackName,
) -> Result[UInt64, SessionError] {
  if self.local_publishing_request_ids(track).is_empty() {
    return Err(UnknownRequest)
  }
  let next = match self.requests.track_requests.group_id_cursor(track) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  if next == 0xffffffffffffffffUL {
    return Err(GroupIdExhausted)
  }
  self.requests.track_requests.set_group_id_cursor(track, next + 1UL)
  Ok(next)
}

///|
/// The session's Group ID cursor for `track`, or `None` when the session has no
/// local publication history for `track`. The cursor survives the end of a
/// publication and is kept until the session closes, so callers can persist it
/// across a reconnect and pass it as `initial_group_id` to the next
/// `publish_track` or `register_published_track`. `Some(UInt64::MAX)` means no
/// Group ID remains.
pub fn Session::next_group_id(
  self : Session,
  track : @protocol.TrackName,
) -> UInt64? {
  self.requests.track_requests.group_id_cursor(track)
}

///|
/// Allocates the next Group ID for `track`. At least one active local
/// publication of `track` must exist. The returned Group ID is greater than
/// every Group ID previously opened, sent, or allocated for the track in this
/// session.
pub fn Session::allocate_group_id(
  self : Session,
  track : @protocol.TrackName,
) -> Result[UInt64, SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  self.allocate_group_id_for_track_requests(track)
}
