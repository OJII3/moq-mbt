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
/// The negotiated parameters of an accepted track subscription request. For a
/// locally initiated SUBSCRIBE this is the SUBSCRIBE_OK response parameter
/// list after acceptance; for an accepted peer PUBLISH it is the PUBLISH
/// parameter list. Returns `None` when the request is unknown or not accepted.
pub fn Session::subscription_parameters(
  self : Session,
  request_id : RequestId,
) -> Array[@protocol.MessageParameter]? {
  match self.requests.track_request(request_id) {
    Some(request) if request.is_accepted() && request.kind == Subscribing =>
      Some(request.parameters.copy())
    _ => None
  }
}

///|
/// The Track Properties of an accepted track subscription request. For a
/// locally initiated SUBSCRIBE this is the SUBSCRIBE_OK response properties;
/// for an accepted peer PUBLISH it is the PUBLISH properties. Returns `None`
/// when the request is unknown or not accepted.
pub fn Session::subscription_properties(
  self : Session,
  request_id : RequestId,
) -> Bytes? {
  match self.requests.track_request(request_id) {
    Some(request) if request.is_accepted() && request.kind == Subscribing =>
      Some(request.properties)
    _ => None
  }
}

///|
/// The FILL_TIMEOUT (Draft 22 §9.20.5) carried by a peer-initiated fill fetch,
/// or `None` when the fill fetch has no FILL_TIMEOUT parameter. The value is
/// the timeout in milliseconds; zero means the sender must not wait.
pub fn Session::fill_fetch_timeout_ms(
  self : Session,
  request_id : RequestId,
) -> UInt64? {
  match self.requests.fetch_record(request_id) {
    Some(fetch) if fetch.fill && !fetch.locally_initiated => {
      for parameter in fetch.parameters {
        if parameter is FillTimeout(value) {
          return Some(value)
        }
      }
      None
    }
    _ => None
  }
}

///|
/// The largest encoded Object Datagram the transport currently accepts, or 0
/// when Datagram sending is unavailable. The size includes MoQ framing, not
/// only the application payload.
pub fn Session::max_datagram_length(self : Session) -> Int32 {
  self.capabilities.max_datagram_length
}

///|
/// Re-issue material for a locally initiated request that received a
/// request-stream GOAWAY (Draft 22 §9.2). `uri` is the New Session URI (empty
/// reuses the current connection) and `timeout_ms` is the sender's migration
/// hint. `track` is `None` for namespace requests. Session does not dial new
/// URIs; the application reconnects to `uri`, re-issues the request with this
/// material, and closes the old request stream. The old stream is reset with
/// GOING_AWAY at the GOAWAY deadline if the application does not cancel it
/// first.
#derive(Debug, Eq)
pub(all) struct RequestMigration {
  request_id : RequestId
  stream : StreamId
  uri : Bytes
  timeout_ms : UInt64
  track : @protocol.TrackName?
  parameters : Array[@protocol.MessageParameter]
}

///|
fn Session::local_request_migration_source(
  self : Session,
  request_id : RequestId,
) -> (StreamId, @protocol.TrackName?, Array[@protocol.MessageParameter])? {
  match self.requests.track_request(request_id) {
    Some(request) =>
      if request.is_terminal() {
        return None
      } else {
        match request.core.stream {
          Some(stream) =>
            return Some((stream, Some(request.track), request.parameters))
          None => return None
        }
      }
    None => ()
  }
  match self.requests.fetch_record(request_id) {
    Some(fetch) =>
      if fetch.core.is_terminal() {
        return None
      } else {
        match fetch.core.stream {
          Some(stream) =>
            return Some((stream, Some(fetch.track), fetch.parameters))
          None => return None
        }
      }
    None => ()
  }
  match self.requests.namespace_request(request_id) {
    Some(request) =>
      if request.core.is_terminal() {
        return None
      } else {
        match request.core.stream {
          Some(stream) => return Some((stream, None, request.parameters))
          None => return None
        }
      }
    None => ()
  }
  match self.requests.namespace_subscription(request_id) {
    Some(request) =>
      if request.core.is_terminal() {
        return None
      } else {
        match request.core.stream {
          Some(stream) => return Some((stream, None, request.parameters))
          None => return None
        }
      }
    None => ()
  }
  match self.requests.subscribe_tracks_request(request_id) {
    Some(request) =>
      if request.core.is_terminal() {
        return None
      } else {
        match request.core.stream {
          Some(stream) => return Some((stream, None, request.parameters))
          None => return None
        }
      }
    None => ()
  }
  match self.requests.track_status_request(request_id) {
    Some(request) =>
      if request.core.is_terminal() {
        return None
      } else {
        match request.core.stream {
          Some(stream) =>
            return Some((stream, Some(request.track), request.parameters))
          None => return None
        }
      }
    None => ()
  }
  None
}

///|
/// The request-stream GOAWAY that asked a local request to migrate, or `None`
/// when the request has not received one.
pub fn Session::request_migration(
  self : Session,
  request_id : RequestId,
) -> RequestMigration? {
  guard self.local_request_migration_source(request_id)
    is Some((stream, track, parameters)) else {
    return None
  }
  guard self.goaways.request_goaway_message(stream) is Some(message) else {
    return None
  }
  Some({
    request_id,
    stream,
    uri: message.uri,
    timeout_ms: message.timeout_ms,
    track,
    parameters: parameters.copy(),
  })
}
