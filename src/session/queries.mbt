///|
/// Resolve the track a request was made for. Covers PUBLISH, SUBSCRIBE, and
/// FETCH requests so applications do not need to keep their own reverse map.
pub fn Session::track_for_request(
  self : Session,
  request_id : RequestId,
) -> @protocol.TrackName? {
  match self.track_requests.requests.get(request_id) {
    Some(request) => Some(request.track)
    None =>
      match self.fetch.fetches.get(request_id) {
        Some(fetch) => Some(fetch.track)
        None => None
      }
  }
}

///|
/// Resolve the publisher-side track of an accepted subscription stream. Both
/// peer SUBSCRIBE requests and local PUBLISH requests are covered.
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
    match self.track_requests.requests.get(owner.publisher_request_id) {
      Some(request) => Some(request.track)
      None => None
    }
  }
}

///|
/// The Track Alias assigned to a local PUBLISH or SUBSCRIBE request.
pub fn Session::track_alias_for_request(
  self : Session,
  request_id : RequestId,
) -> TrackAlias? {
  match self.track_requests.requests.get(request_id) {
    Some(request) => request.track_alias
    None => None
  }
}

///|
/// The largest encoded Object Datagram the transport currently accepts, or 0
/// when Datagram sending is unavailable. The size includes MoQ framing, not
/// only the application payload.
pub fn Session::max_datagram_length(self : Session) -> Int32 {
  self.max_datagram_length
}
