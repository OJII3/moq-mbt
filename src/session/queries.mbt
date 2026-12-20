///|
/// Resolve the track a request was made for. Covers PUBLISH, SUBSCRIBE, and
/// FETCH requests so applications do not need to keep their own reverse map.
pub fn Session::track_for_request(
  self : Session,
  request_id : RequestId,
) -> @protocol.TrackName? {
  let request_id = request_id.to_uint64()
  match self.requests.get(request_id) {
    Some(request) => Some(request.track)
    None =>
      match self.fetches.get(request_id) {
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
  let subscription_stream = subscription_stream.to_int64()
  match self.request_stream_routes.get(subscription_stream) {
    Some(InboundSubscription(_)) => {
      let publisher_request_id = self.inbound_subscriptions
        .get(subscription_stream)
        .unwrap().publisher_request_id
      match self.requests.get(publisher_request_id) {
        Some(request) => Some(request.track)
        None => None
      }
    }
    Some(TrackResponse(request_id)) =>
      self.track_for_request(RequestId(request_id))
    Some(PublicationResponse(request_id)) =>
      self.track_for_request(RequestId(request_id))
    _ => None
  }
}

///|
/// The Track Alias assigned to a local PUBLISH or SUBSCRIBE request.
pub fn Session::track_alias_for_request(
  self : Session,
  request_id : RequestId,
) -> TrackAlias? {
  match self.requests.get(request_id.to_uint64()) {
    Some(request) =>
      match request.track_alias {
        Some(value) => Some(TrackAlias(value))
        None => None
      }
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
