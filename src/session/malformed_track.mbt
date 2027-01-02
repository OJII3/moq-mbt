///|
/// Cancels every subscription, publication, and locally initiated FETCH for a
/// malformed Track from this peer with MALFORMED_TRACK (0x12). Local Publishing
/// requests and other tracks are untouched.
fn Session::cancel_malformed_track_requests(
  self : Session,
  track : @protocol.TrackName,
) -> Array[SessionAction] {
  let code = @protocol.stream_reset_malformed_track
  let actions : Array[SessionAction] = []
  let request_ids : Array[RequestId] = []
  for (request_id, request) in self.requests.all_track_requests() {
    if request.kind == Subscribing &&
      request.track == track &&
      !request.core.lifetime.cancelled &&
      !request.is_fully_terminal() {
      request_ids.push(request_id)
    }
  }
  request_ids.sort_by(fn(a, b) {
    let left = a.to_uint64()
    let right = b.to_uint64()
    if left < right {
      -1
    } else if left > right {
      1
    } else {
      0
    }
  })
  for request_id in request_ids {
    match self.requests.track_request(request_id) {
      Some(request) =>
        match self.cancel_track_request_with_code(request_id, request, code) {
          Ok(more) => actions.append(more)
          // Best-effort cleanup: track-request teardown currently has no
          // fallible namespace broadcast, and early-data cleanup callers
          // return actions without a Result to propagate into.
          Err(_) => ()
        }
      None => ()
    }
  }
  let fetch_ids : Array[RequestId] = []
  for (fetch_id, fetch) in self.requests.all_fetches() {
    if fetch.track == track &&
      fetch.locally_initiated &&
      !fetch.fill &&
      !fetch.core.state.is_terminal() &&
      !fetch.core.lifetime.cancelled {
      fetch_ids.push(fetch_id)
    }
  }
  fetch_ids.sort_by(fn(a, b) {
    let left = a.to_uint64()
    let right = b.to_uint64()
    if left < right {
      -1
    } else if left > right {
      1
    } else {
      0
    }
  })
  for fetch_id in fetch_ids {
    match self.cancel_fetch_with_code(fetch_id, code) {
      Ok(more) => actions.append(more)
      // Best-effort cleanup: see cancel_track_request_with_code above.
      Err(_) => ()
    }
  }
  actions
}

///|
/// Enforces the malformed state of a Track without emitting another notice:
/// cancels any still-active subscription or locally initiated FETCH for the
/// track and drops the validation state once no receiving request remains.
fn Session::enforce_malformed_track(
  self : Session,
  track : @protocol.TrackName,
) -> Array[SessionAction] {
  if self.lifecycle.is_closed() {
    return []
  }
  let actions = self.cancel_malformed_track_requests(track)
  self.prune_track_validation(track)
  actions
}

///|
/// Handles a malformed Track (Draft 22 §12.1): marks the track malformed, emits
/// one malformed-track notice for the triggering request/fetch, cancels every
/// subscription, publication, and locally initiated fetch for that track from
/// this peer with MALFORMED_TRACK (0x12), and leaves the session active. Local
/// Publishing requests and other tracks are untouched.
fn Session::handle_malformed_track(
  self : Session,
  track : @protocol.TrackName,
  reason : MalformedTrackReason,
  notice_request : RequestId?,
  notice_is_fetch : Bool,
) -> Array[SessionAction] {
  if self.lifecycle.is_closed() {
    return []
  }
  let state = self.track_validation_state(track)
  if !state.malformed {
    state.malformed = true
    match notice_request {
      Some(request_id) =>
        if notice_is_fetch {
          self.emit_notice(
            Track(MalformedFetchTrackNotice(request_id, track, reason)),
          )
        } else {
          self.emit_notice(
            Track(MalformedSubscriptionTrackNotice(request_id, track, reason)),
          )
        }
      None => ()
    }
  }
  let actions = self.cancel_malformed_track_requests(track)
  self.prune_track_validation(track)
  actions
}
