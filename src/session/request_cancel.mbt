///|
/// Cancelling a local namespace subscription closes its request direction with
/// FIN and sends STOP_SENDING (Draft 22 §4.2, §6.4.2.3). A FIN on a
/// SUBSCRIBE_NAMESPACE stream ends discovery as though each active namespace
/// received NAMESPACE_DONE. Track subscriptions may use FIN only to finish
/// their update direction (Draft 22 §6.4.2.2). Repeating cancellation after
/// termination is a no-op.
/// @effects-api
fn Session::cancel_request(
  self : Session,
  request_id : RequestId,
) -> Result[Array[SessionAction], SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match self.requests.fetch_record(request_id) {
    Some(fetch) if fetch.locally_initiated && !fetch.fill =>
      return self.cancel_fetch(request_id)
    _ => ()
  }
  match self.requests.track_request(request_id) {
    Some(request) => return self.cancel_track_request(request_id, request)
    None => ()
  }
  match self.requests.namespace_request(request_id) {
    Some(request) => return self.cancel_namespace_request(request)
    None => ()
  }
  if self.requests.namespace_subscription(request_id) is Some(_) {
    return self.cancel_namespace_subscription(request_id)
  }
  match self.requests.track_status_request(request_id) {
    Some(request) => return self.cancel_track_status_request(request)
    None => ()
  }
  match self.requests.subscribe_tracks_request(request_id) {
    Some(request) => return self.cancel_subscribe_tracks_request(request)
    None => ()
  }
  match self.requests.peer_request_stream(request_id) {
    Some(stream) => {
      let actions = match self.streams.owner(stream) {
        Some(owner) if owner.family() == InboundNamespaceSubscriptionFamily =>
          self.end_inbound_namespace_subscription(stream, Cancel(1UL))
        _ =>
          match self.end_request_stream(stream, Cancel(1UL)) {
            Ok(actions) => actions
            Err(error) => return Err(error)
          }
      }
      Ok(self.finish_actions(actions))
    }
    None => Err(UnknownRequest)
  }
}

///|
fn Session::cancel_track_request(
  self : Session,
  request_id : RequestId,
  request : ClientRequest,
) -> Result[Array[SessionAction], SessionError] {
  self.cancel_track_request_with_code(request_id, request, 1UL)
}

///|
/// Cancels a track request using the given stream reset code (1 for an
/// application cancel, or MALFORMED_TRACK when the Track is malformed).
fn Session::cancel_track_request_with_code(
  self : Session,
  request_id : RequestId,
  request : ClientRequest,
  code : UInt64,
) -> Result[Array[SessionAction], SessionError] {
  if request.kind == Subscribing && request.locally_initiated {
    if !self.has_other_local_subscription_for_track(request_id, request.track) {
      self.forget_desired_subscription(request.track)
    }
  }
  let publisher_pending_publish_done = match request.core.stream {
    Some(stream) => self.has_pending_publish_done(stream)
    None => false
  }
  let fill_actions = self.remove_fill_fetches(request_id, code)
  if request.core.lifetime.cancelled ||
    (request.is_fully_terminal() && !publisher_pending_publish_done) {
    if fill_actions.is_empty() {
      return Ok([])
    }
    return Ok(self.finish_actions(fill_actions))
  }
  match request.core.stream {
    Some(stream) =>
      match self.end_request_stream(stream, Cancel(code)) {
        Ok(actions) => Ok(self.finish_actions(fill_actions + actions))
        Err(error) => Err(error)
      }
    None => {
      request.mark_terminal()
      request.core.lifetime = request.core.lifetime.advance(Cancel(code), false)
      request.core.response_buffer.clear()
      request.pending_local_update = None
      let early_actions = self.cleanup_early_data_for_request(
        request_id,
        request,
        Some(code),
      )
      Ok(self.finish_actions(fill_actions + early_actions))
    }
  }
}

///|
fn Session::has_other_local_subscription_for_track(
  self : Session,
  excluded : RequestId,
  track : @protocol.TrackName,
) -> Bool {
  for (request_id, candidate) in self.requests.all_track_requests() {
    if request_id != excluded &&
      candidate.kind == Subscribing &&
      candidate.locally_initiated &&
      !candidate.is_terminal() &&
      candidate.track == track {
      return true
    }
  }
  false
}

///|
fn Session::cancel_namespace_request(
  self : Session,
  request : NamespaceRequest,
) -> Result[Array[SessionAction], SessionError] {
  if request.core.lifetime.cancelled || request.core.state.is_terminal() {
    return Ok([])
  }
  match request.core.stream {
    Some(stream) =>
      match self.end_request_stream(stream, Cancel(1UL)) {
        Ok(actions) => Ok(self.finish_actions(actions))
        Err(error) => Err(error)
      }
    None => {
      request.core.state = Terminal
      request.core.lifetime = request.core.lifetime.advance(Cancel(1UL), false)
      Ok(self.finish_actions([]))
    }
  }
}

///|
fn Session::cancel_track_status_request(
  self : Session,
  request : TrackStatusRequest,
) -> Result[Array[SessionAction], SessionError] {
  match request.core.stream {
    Some(stream) =>
      match self.end_request_stream(stream, Cancel(1UL)) {
        Ok(actions) => Ok(self.finish_actions(actions))
        Err(error) => Err(error)
      }
    None => {
      request.core.state = Terminal
      request.core.lifetime = request.core.lifetime.advance(Cancel(1UL), false)
      Ok(self.finish_actions([]))
    }
  }
}

///|
fn Session::cancel_subscribe_tracks_request(
  self : Session,
  request : SubscribeTracksRequest,
) -> Result[Array[SessionAction], SessionError] {
  match request.core.stream {
    Some(stream) =>
      match self.end_request_stream(stream, Cancel(1UL)) {
        Ok(actions) => Ok(self.finish_actions(actions))
        Err(error) => Err(error)
      }
    None => {
      request.core.state = Terminal
      request.core.lifetime = request.core.lifetime.advance(Cancel(1UL), false)
      Ok(self.finish_actions([]))
    }
  }
}

///|
fn Session::end_request_stream(
  self : Session,
  stream : StreamId,
  event : @lifecycle.RequestLifetimeEvent,
) -> Result[Array[SessionAction], SessionError] {
  let actions = match self.streams.owner(stream) {
    Some(owner) =>
      match owner.family() {
        TrackStatusRequestFamily => {
          self.clear_request_goaway_deadlines(stream)
          self.end_track_status_local_request(stream, owner.request_id(), event)
        }
        InboundTrackStatusFamily => {
          self.clear_request_goaway_deadlines(stream)
          self.end_inbound_track_status_request(stream, event)
        }
        SubscribeTracksRequestFamily => {
          self.clear_request_goaway_deadlines(stream)
          self.end_subscribe_tracks_local_request(
            stream,
            owner.request_id(),
            event,
          )
        }
        InboundSubscribeTracksFamily => {
          self.clear_request_goaway_deadlines(stream)
          self.end_inbound_subscribe_tracks_request(stream, event)
        }
        FetchFamily => {
          self.clear_request_goaway_deadlines(stream)
          self.end_fetch_request_stream(stream, owner.request_id(), event)
        }
        InboundSubscriptionFamily => {
          self.clear_request_goaway_deadlines(stream)
          self.end_inbound_subscription(stream, event)
        }
        InboundNamespaceSubscriptionFamily => {
          self.clear_namespace_goaway_deadline_unless_peer_reset(stream, event)
          self.end_inbound_namespace_subscription(stream, event)
        }
        NamespaceSubscriptionFamily => {
          self.clear_namespace_goaway_deadline_unless_peer_reset(stream, event)
          self.end_namespace_subscription(stream, owner.request_id(), event)
        }
        NamespaceRequestFamily => {
          self.clear_namespace_goaway_deadline_unless_peer_reset(stream, event)
          match self.end_namespace_request(stream, owner.request_id(), event) {
            Ok(actions) => actions
            Err(error) => return Err(error)
          }
        }
        TrackRequestFamily => {
          self.clear_request_goaway_deadlines(stream)
          self.end_track_request_stream(stream, owner.request_id(), event)
        }
        PublishedSubscriptionFamily => {
          self.clear_request_goaway_deadlines(stream)
          []
        }
      }
    None => {
      self.clear_request_goaway_deadlines(stream)
      []
    }
  }
  self.release_outbound_auth_tokens_on_stream(stream)
  self.refresh_request_stream_route(stream)
  Ok(actions)
}

///|
fn Session::clear_namespace_goaway_deadline_unless_peer_reset(
  self : Session,
  stream : StreamId,
  event : @lifecycle.RequestLifetimeEvent,
) -> Unit {
  match event {
    PeerReset(_) => ()
    _ => self.clear_request_goaway_deadlines(stream)
  }
}

///|
fn Session::end_fetch_request_stream(
  self : Session,
  stream : StreamId,
  request_id : RequestId,
  event : @lifecycle.RequestLifetimeEvent,
) -> Array[SessionAction] {
  let fetch = match self.requests.fetch_record(request_id) {
    Some(value) => value
    None => return []
  }
  let update = match
    self.transition_request_stream_route_lifetime(stream, event, true) {
    Some(value) => value
    None => return []
  }
  let effects = update.actions
  if !effects.abort_send && !effects.stop_receiving && !effects.notify_end {
    return []
  }
  let code = fetch.core.lifetime.cancel_error_code.unwrap_or(1UL)
  let actions = lifetime_transition_actions(stream, update)
  let notice = if fetch.locally_initiated {
    Fetch(LocalFetchCancelledNotice(request_id, code))
  } else {
    Fetch(
      PeerFetchCancelledNotice(InboundRequest::new(request_id, stream), code),
    )
  }
  self.terminate_fetch(
    fetch,
    actions,
    Some(notice),
    if fetch.locally_initiated {
      StopFetchData(code)
    } else {
      AbortFetchData(code)
    },
  )
}

///|
fn Session::end_track_request_stream(
  self : Session,
  stream : StreamId,
  request_id : RequestId,
  event : @lifecycle.RequestLifetimeEvent,
) -> Array[SessionAction] {
  let request = match self.requests.track_request(request_id) {
    Some(value) => value
    None => return []
  }
  let publisher_pending_publish_done = self.has_pending_publish_done(stream)
  if request.is_fully_terminal() &&
    !publisher_pending_publish_done &&
    !request.core.lifetime.cancelled {
    guard self.advance_request_stream_route_lifetime(stream, event, true)
      is Some(_) else {
      return []
    }
    self.refresh_request_stream_route(stream)
    return self.remove_fill_fetches(request_id, 1UL)
  }
  let update = match
    self.transition_request_stream_route_lifetime(stream, event, true) {
    Some(value) => value
    None => return []
  }
  let effects = update.actions
  if !effects.abort_send && !effects.stop_receiving && !effects.notify_end {
    return []
  }
  let error_code = request.core.lifetime.cancel_error_code.unwrap_or(1UL)
  request.mark_terminal()
  if request.kind != Subscribing ||
    request.is_accepted() ||
    request.core.lifetime.peer_send_closed {
    request.core.response_buffer.clear()
  }
  request.pending_local_update = None
  request.object_drain.cancel()
  self.deadlines.clear_key(PublishDoneDrain(request_id))

  let actions = lifetime_transition_actions(stream, update)
  actions.append(self.cancel_outgoing_object_streams(stream, error_code))
  actions.append(self.remove_fill_fetches(request_id, error_code))
  if request.kind == Subscribing {
    actions.append(self.cancel_incoming_object_streams(request_id, error_code))
    actions.append(
      self.cleanup_early_data_for_request(request_id, request, Some(error_code)),
    )
  }
  if request.kind == Publishing {
    let child_streams = self.requests
      .all_inbound_subscriptions()
      .iter()
      .filter_map(fn(entry) {
        let (child_stream, inbound) = entry
        if inbound.publisher_request_id == Some(request_id) &&
          (
            !inbound.core.state.is_terminal() ||
            self.has_pending_publish_done(child_stream)
          ) {
          Some(child_stream)
        } else {
          None
        }
      })
      .to_array()
    for child_stream in child_streams {
      let child_is_inbound = match self.streams.owner(child_stream) {
        Some(owner) => owner.family() == InboundSubscriptionFamily
        None => false
      }
      if child_is_inbound {
        for
          action in self.end_inbound_subscription(
            child_stream,
            Cancel(error_code),
          ) {
          actions.push(action)
        }
      } else {
        self.clear_request_goaway_deadlines(child_stream)
      }
    }
  }
  if effects.notify_end {
    let peer_publication = match self.streams.owner(stream) {
      Some(owner) => owner.is_peer_publication()
      None => false
    }
    if request.locally_initiated {
      self.emit_notice(
        Subscribe(
          LocalSubscriptionEndedNotice(request_id, stream, request.track),
        ),
      )
    } else if peer_publication {
      self.emit_notice(
        Publish(
          PeerPublicationEndedNotice(InboundRequest::new(request_id, stream)),
        ),
      )
    } else {
      self.emit_notice(
        Subscribe(
          PeerSubscriptionEndedNotice(
            InboundRequest::new(request_id, stream),
            request.track,
          ),
        ),
      )
    }
  }
  actions
}

///|
fn Session::cancel_outgoing_object_streams(
  self : Session,
  subscription_stream : StreamId,
  error_code : UInt64,
) -> Array[SessionAction] {
  match self.requests.published_subscription(subscription_stream) {
    Some(subscription) => {
      let pending_ids = subscription.pending_updates.map(fn(pending) {
        pending.request_id
      })
      subscription.pending_updates = []
      self.release_peer_update_ids(pending_ids)
      subscription.pending_failure = None
      self.remove_pending_joining_location(
        subscription.publisher_request_id,
        subscription_stream,
      )
    }
    None => ()
  }
  let (streams, actions) = self.abort_subscription_object_streams(
    subscription_stream, error_code,
  )
  for stream in streams {
    self.close_outgoing_object_stream(stream)
  }
  self.remove_request_record(PublishedSubscriptionRecord(subscription_stream))
  actions
}

///|
fn Session::has_pending_publish_done(
  self : Session,
  subscription_stream : StreamId,
) -> Bool {
  match self.requests.published_subscription(subscription_stream) {
    Some(subscription) => subscription.pending_failure is Some(_)
    None => false
  }
}

///|
fn Session::cancel_incoming_object_streams(
  self : Session,
  request_id : RequestId,
  error_code : UInt64,
) -> Array[SessionAction] {
  let object_streams = self.streams.incoming_streams_for(request_id)
  let actions : Array[SessionAction] = []
  for object_stream in object_streams {
    self.release_incoming_object_stream(object_stream)
    self.streams.ignore_stream(object_stream, request_id, true)
    actions.push(StopReceiving(object_stream, error_code))
  }
  actions
}
