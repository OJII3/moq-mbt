///|
/// Covers PUBLISH, SUBSCRIBE, and FETCH requests.
pub fn Session::track_for_request(
  self : Session,
  request_id : RequestId,
) -> @protocol.TrackName? {
  match self.requests.track_request(request_id) {
    Some(request) => Some(request.track)
    None =>
      match self.requests.fetch_record(request_id) {
        Some(fetch) => Some(fetch.track)
        None => None
      }
  }
}

///|
/// Covers accepted subscriptions from peer SUBSCRIBE and local PUBLISH
/// requests.
pub fn Session::subscription_track(
  self : Session,
  subscription_stream : StreamId,
) -> @protocol.TrackName? {
  let owner = match self.subscription_stream_publisher(subscription_stream) {
    Some(value) => value
    None => return None
  }
  if owner.local_publish() {
    self.track_for_request(owner.publisher_request_id)
  } else {
    match self.requests.track_request(owner.publisher_request_id) {
      Some(request) => Some(request.track)
      None => None
    }
  }
}

///|
/// Whether a local PUBLISH or SUBSCRIBE request exists and has not been
/// accepted or terminated yet. A pending SUBSCRIBE has no Track Alias, so
/// applications can use this to distinguish a pending subscription from a
/// terminal one.
pub fn Session::track_request_pending(
  self : Session,
  request_id : RequestId,
) -> Bool {
  match self.requests.track_request(request_id) {
    Some(request) => !request.is_accepted() && !request.is_terminal()
    None => false
  }
}

///|
/// Returns the Track Alias of a local PUBLISH or SUBSCRIBE request.
pub fn Session::track_alias_for_request(
  self : Session,
  request_id : RequestId,
) -> TrackAlias? {
  match self.requests.track_request(request_id) {
    Some(request) => request.track_alias
    None => None
  }
}

///|
/// The largest encoded Object Datagram the transport currently accepts, or 0
/// when Datagram sending is unavailable. The size includes MoQ framing, not
/// only the application payload.
pub fn Session::max_datagram_length(self : Session) -> Int32 {
  self.capabilities.max_datagram_length
}
