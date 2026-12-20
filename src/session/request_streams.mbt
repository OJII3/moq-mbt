///|
/// The protocol owner of a bidirectional request stream. The route is the
/// single stream→request index; each variant points at the family payload map
/// that owns the request state.
priv enum RequestStreamOwner {
  TrackResponse(RequestId)
  PublicationResponse(RequestId)
  InboundSubscription(RequestId)
  FetchResponse(RequestId)
  NamespacePublicationResponse(RequestId)
  PeerNamespacePublication(RequestId)
  NamespaceSubscriptionResponse(RequestId)
  InboundNamespaceSubscription(RequestId)
  TrackStatusResponse(RequestId)
  InboundTrackStatus(RequestId)
  SubscribeTracksResponse(RequestId)
  InboundSubscribeTracks(RequestId)
}

///|
fn RequestStreamOwner::request_id(self : RequestStreamOwner) -> RequestId {
  match self {
    TrackResponse(request_id) => request_id
    PublicationResponse(request_id) => request_id
    InboundSubscription(request_id) => request_id
    FetchResponse(request_id) => request_id
    NamespacePublicationResponse(request_id) => request_id
    PeerNamespacePublication(request_id) => request_id
    NamespaceSubscriptionResponse(request_id) => request_id
    InboundNamespaceSubscription(request_id) => request_id
    TrackStatusResponse(request_id) => request_id
    InboundTrackStatus(request_id) => request_id
    SubscribeTracksResponse(request_id) => request_id
    InboundSubscribeTracks(request_id) => request_id
  }
}

///|
/// Whether a protocol error on this request stream is handled by cancelling the
/// request instead of only stopping the stream. FETCH and namespace
/// subscriptions keep their existing stream-local error path.
fn RequestStreamOwner::requires_cancel(self : RequestStreamOwner) -> Bool {
  match self {
    TrackResponse(_) => true
    PublicationResponse(_) => true
    InboundSubscription(_) => true
    FetchResponse(_) => false
    NamespacePublicationResponse(_) => true
    PeerNamespacePublication(_) => true
    NamespaceSubscriptionResponse(_) => false
    InboundNamespaceSubscription(_) => false
    TrackStatusResponse(_) => true
    InboundTrackStatus(_) => true
    SubscribeTracksResponse(_) => true
    InboundSubscribeTracks(_) => true
  }
}

///|
fn Session::set_request_stream_owner(
  self : Session,
  stream : StreamId,
  owner : RequestStreamOwner,
) -> Unit {
  self.request_stream_routes[stream] = owner
  self.refresh_request_stream_route(stream)
}

///|
/// Read the request-stream lifetime from the family map that owns `owner`.
fn Session::request_stream_route_lifetime(
  self : Session,
  stream : StreamId,
  owner : RequestStreamOwner,
) -> @lifecycle.RequestLifetime? {
  match owner {
    TrackResponse(request_id) | PublicationResponse(request_id) =>
      match self.requests.get(request_id) {
        Some(request) => Some(request.lifetime)
        None => None
      }
    InboundSubscription(_) =>
      match self.inbound_subscriptions.get(stream) {
        Some(inbound) => Some(inbound.lifetime)
        None => None
      }
    FetchResponse(request_id) =>
      match self.fetches.get(request_id) {
        Some(fetch) => Some(fetch.lifetime)
        None => None
      }
    NamespacePublicationResponse(request_id)
    | PeerNamespacePublication(request_id) =>
      match self.namespace_requests.get(request_id) {
        Some(request) => Some(request.lifetime)
        None => None
      }
    NamespaceSubscriptionResponse(request_id) =>
      match self.namespace_subscriptions.get(request_id) {
        Some(request) => Some(request.lifetime)
        None => None
      }
    InboundNamespaceSubscription(_) =>
      match self.inbound_namespace_subscriptions.get(stream) {
        Some(inbound) => Some(inbound.lifetime)
        None => None
      }
    TrackStatusResponse(request_id) =>
      match self.track_status_requests.get(request_id) {
        Some(request) => Some(request.lifetime)
        None => None
      }
    InboundTrackStatus(_) =>
      match self.inbound_track_status.get(stream) {
        Some(inbound) => Some(inbound.lifetime)
        None => None
      }
    SubscribeTracksResponse(request_id) =>
      match self.subscribe_tracks_requests.get(request_id) {
        Some(request) => Some(request.lifetime)
        None => None
      }
    InboundSubscribeTracks(_) =>
      match self.inbound_subscribe_tracks.get(stream) {
        Some(inbound) => Some(inbound.lifetime)
        None => None
      }
  }
}

///|
/// Mark a route eligible for tombstone retention once both request-stream
/// directions are closed. Active or half-closed routes stay protected.
fn Session::refresh_request_stream_route(
  self : Session,
  stream : StreamId,
) -> Unit {
  guard self.request_stream_routes.get(stream) is Some(owner) else { return }
  if self.closed_request_stream_routes.contains(stream) {
    return
  }
  guard self.request_stream_route_lifetime(stream, owner) is Some(lifetime) else {
    return
  }
  if !lifetime.local_send_closed || !lifetime.peer_send_closed {
    return
  }
  self.closed_request_stream_routes.push(stream)
  self.evict_closed_request_stream_routes()
}

///|
/// Evict the oldest closed request-stream routes beyond the configured bound.
/// The evicted stream keeps a lightweight discarded marker so late data is
/// ignored rather than parsed as a new peer request.
fn Session::evict_closed_request_stream_routes(self : Session) -> Unit {
  let limit = self.config.max_closed_request_stream_routes
  if limit == 0UL {
    return
  }
  while self.closed_request_stream_routes.length().to_uint64() > limit {
    let oldest = self.closed_request_stream_routes.remove(0)
    self.request_stream_routes.remove(oldest)
    self.inbound_buffers.remove(oldest)
    self.inbound_stream_kinds[oldest] = Discarded
  }
}

///|
fn Session::request_stream_exists(self : Session, stream : StreamId) -> Bool {
  self.request_stream_routes.get(stream) is Some(_)
}

///|
fn Session::request_stream_requires_cancel(
  self : Session,
  stream : StreamId,
) -> Bool {
  match self.request_stream_routes.get(stream) {
    Some(owner) => owner.requires_cancel()
    None => false
  }
}

///|
fn Session::has_active_request_family_work(self : Session) -> Bool {
  for (_, request) in self.requests {
    if request.has_active_work() {
      return true
    }
  }
  for (_, inbound) in self.inbound_subscriptions {
    if !inbound.state.is_terminal() {
      return true
    }
  }
  for (_, fetch) in self.fetches {
    if !fetch.state.is_terminal() {
      return true
    }
  }
  for (_, request) in self.track_status_requests {
    if !request.state.is_terminal() {
      return true
    }
  }
  for (_, inbound) in self.inbound_track_status {
    if !inbound.state.is_terminal() {
      return true
    }
  }
  for (_, request) in self.subscribe_tracks_requests {
    if !request.state.is_terminal() {
      return true
    }
  }
  for (_, inbound) in self.inbound_subscribe_tracks {
    if !inbound.state.is_terminal() {
      return true
    }
  }
  for (_, request) in self.namespace_requests {
    if !request.state.is_terminal() {
      return true
    }
  }
  for (_, request) in self.namespace_subscriptions {
    if !request.lifetime.cancelled && !request.lifetime.peer_send_closed {
      return true
    }
  }
  for (_, inbound) in self.inbound_namespace_subscriptions {
    if !inbound.state.is_terminal() {
      return true
    }
  }
  false
}

///|
fn Session::request_stream_id(self : Session, stream : StreamId) -> RequestId {
  match self.request_stream_routes.get(stream) {
    Some(owner) => owner.request_id()
    None => RequestId(0UL)
  }
}

///|
fn Session::finish_request_stream(
  self : Session,
  stream : StreamId,
) -> Result[Array[SessionAction], SessionError]? {
  let result = match self.request_stream_routes.get(stream) {
    Some(TrackStatusResponse(request_id)) =>
      Some(self.finish_track_status_local_stream(stream, request_id))
    Some(InboundTrackStatus(_)) =>
      Some(self.finish_inbound_track_status_stream(stream))
    Some(SubscribeTracksResponse(request_id)) =>
      Some(self.finish_subscribe_tracks_local_stream(stream, request_id))
    Some(InboundSubscribeTracks(_)) =>
      Some(self.finish_inbound_subscribe_tracks_stream(stream))
    Some(NamespaceSubscriptionResponse(request_id)) =>
      Some(self.finish_local_namespace_subscription_stream(stream, request_id))
    Some(InboundNamespaceSubscription(_)) =>
      Some(Ok(self.end_inbound_namespace_subscription(stream, PeerFin)))
    Some(NamespacePublicationResponse(request_id)) =>
      Some(self.finish_namespace_request_stream(stream, request_id))
    Some(PeerNamespacePublication(request_id)) =>
      Some(self.finish_namespace_request_stream(stream, request_id))
    Some(TrackResponse(request_id)) =>
      Some(self.finish_track_request_stream(stream, request_id))
    Some(PublicationResponse(request_id)) =>
      Some(self.finish_track_request_stream(stream, request_id))
    Some(InboundSubscription(_)) =>
      Some(self.finish_inbound_subscription_stream(stream))
    Some(FetchResponse(_)) =>
      // stream_finished handles FETCH request streams before consulting the
      // shared finish path.
      None
    None => None
  }
  match result {
    Some(Ok(_)) => self.refresh_request_stream_route(stream)
    _ => ()
  }
  result
}

///|
fn Session::reset_request_stream(
  self : Session,
  stream : StreamId,
  error_code : UInt64,
) -> Result[Array[SessionAction], SessionError]? {
  let result = match self.request_stream_routes.get(stream) {
    Some(NamespaceSubscriptionResponse(_)) =>
      Some(Ok(self.end_namespace_subscription(stream, PeerReset(error_code))))
    Some(InboundNamespaceSubscription(_)) =>
      Some(
        Ok(
          self.end_inbound_namespace_subscription(stream, PeerReset(error_code)),
        ),
      )
    Some(NamespacePublicationResponse(_)) =>
      Some(Ok(self.end_namespace_request(stream, PeerReset(error_code))))
    Some(PeerNamespacePublication(_)) =>
      Some(Ok(self.end_namespace_request(stream, PeerReset(error_code))))
    Some(_) => Some(Ok(self.end_request_stream(stream, PeerReset(error_code))))
    None => None
  }
  match result {
    Some(Ok(_)) => self.refresh_request_stream_route(stream)
    _ => ()
  }
  result
}

///|
fn Session::finish_track_request_stream(
  self : Session,
  stream : StreamId,
  request_id : RequestId,
) -> Result[Array[SessionAction], SessionError] {
  let request = self.requests.get(request_id).unwrap()
  request.lifetime = request.lifetime.advance(PeerFin, true)
  request.response_buffer.clear()
  self.inbound_buffers.remove(stream)
  Ok([])
}

///|
fn Session::finish_inbound_subscription_stream(
  self : Session,
  stream : StreamId,
) -> Result[Array[SessionAction], SessionError] {
  let inbound = self.inbound_subscriptions.get(stream).unwrap()
  inbound.lifetime = inbound.lifetime.advance(PeerFin, true)
  self.inbound_buffers.remove(stream)
  Ok([])
}

///|
fn Session::note_request_local_fin(self : Session, stream : StreamId) -> Unit {
  match self.request_stream_routes.get(stream) {
    Some(TrackResponse(request_id)) =>
      self.note_track_request_local_fin(request_id)
    Some(PublicationResponse(request_id)) =>
      self.note_track_request_local_fin(request_id)
    Some(InboundSubscription(_)) => {
      let inbound = self.inbound_subscriptions.get(stream).unwrap()
      inbound.lifetime = inbound.lifetime.advance(LocalFin, true)
    }
    Some(FetchResponse(request_id)) => {
      let fetch = self.fetches.get(request_id).unwrap()
      fetch.lifetime = fetch.lifetime.advance(LocalFin, true)
    }
    Some(NamespacePublicationResponse(request_id)) =>
      self.note_namespace_request_local_fin(request_id)
    Some(PeerNamespacePublication(request_id)) =>
      self.note_namespace_request_local_fin(request_id)
    Some(NamespaceSubscriptionResponse(request_id)) => {
      let request = self.namespace_subscriptions.get(request_id).unwrap()
      request.lifetime = request.lifetime.advance(LocalFin, true)
    }
    Some(InboundNamespaceSubscription(_)) => {
      let inbound = self.inbound_namespace_subscriptions.get(stream).unwrap()
      inbound.lifetime = inbound.lifetime.advance(LocalFin, true)
    }
    Some(TrackStatusResponse(request_id)) => {
      let request = self.track_status_requests.get(request_id).unwrap()
      request.lifetime = request.lifetime.advance(LocalFin, true)
    }
    Some(InboundTrackStatus(_)) => {
      let inbound = self.inbound_track_status.get(stream).unwrap()
      inbound.lifetime = inbound.lifetime.advance(LocalFin, true)
    }
    Some(SubscribeTracksResponse(request_id)) => {
      let request = self.subscribe_tracks_requests.get(request_id).unwrap()
      request.lifetime = request.lifetime.advance(LocalFin, true)
    }
    Some(InboundSubscribeTracks(_)) => {
      let inbound = self.inbound_subscribe_tracks.get(stream).unwrap()
      inbound.lifetime = inbound.lifetime.advance(LocalFin, true)
    }
    None => ()
  }
  self.refresh_request_stream_route(stream)
}

///|
fn Session::note_track_request_local_fin(
  self : Session,
  request_id : RequestId,
) -> Unit {
  let request = self.requests.get(request_id).unwrap()
  request.lifetime = request.lifetime.advance(LocalFin, true)
}

///|
fn Session::note_namespace_request_local_fin(
  self : Session,
  request_id : RequestId,
) -> Unit {
  let request = self.namespace_requests.get(request_id).unwrap()
  request.lifetime = request.lifetime.advance(LocalFin, true)
}

///|
fn Session::request_route_local_send_closed(
  self : Session,
  stream : StreamId,
  owner : RequestStreamOwner,
) -> Bool {
  match owner {
    TrackResponse(request_id) =>
      self.requests.get(request_id).unwrap().lifetime.local_send_closed
    PublicationResponse(request_id) =>
      self.requests.get(request_id).unwrap().lifetime.local_send_closed
    InboundSubscription(_) =>
      self.inbound_subscriptions.get(stream).unwrap().lifetime.local_send_closed
    FetchResponse(request_id) =>
      self.fetches.get(request_id).unwrap().lifetime.local_send_closed
    NamespacePublicationResponse(request_id) =>
      self.namespace_requests.get(request_id).unwrap().lifetime.local_send_closed
    PeerNamespacePublication(request_id) =>
      self.namespace_requests.get(request_id).unwrap().lifetime.local_send_closed
    NamespaceSubscriptionResponse(request_id) =>
      self.namespace_subscriptions.get(request_id).unwrap().lifetime.local_send_closed
    InboundNamespaceSubscription(_) =>
      self.inbound_namespace_subscriptions.get(stream).unwrap().lifetime.local_send_closed
    TrackStatusResponse(request_id) =>
      self.track_status_requests.get(request_id).unwrap().lifetime.local_send_closed
    InboundTrackStatus(_) =>
      self.inbound_track_status.get(stream).unwrap().lifetime.local_send_closed
    SubscribeTracksResponse(request_id) =>
      self.subscribe_tracks_requests.get(request_id).unwrap().lifetime.local_send_closed
    InboundSubscribeTracks(_) =>
      self.inbound_subscribe_tracks.get(stream).unwrap().lifetime.local_send_closed
  }
}

///|
fn Session::request_route_cancelled(
  self : Session,
  stream : StreamId,
  owner : RequestStreamOwner,
) -> Bool {
  match owner {
    TrackResponse(request_id) =>
      self.requests.get(request_id).unwrap().lifetime.cancelled
    PublicationResponse(request_id) =>
      self.requests.get(request_id).unwrap().lifetime.cancelled
    InboundSubscription(_) =>
      self.inbound_subscriptions.get(stream).unwrap().lifetime.cancelled
    FetchResponse(request_id) =>
      self.fetches.get(request_id).unwrap().lifetime.cancelled
    NamespacePublicationResponse(request_id) =>
      self.namespace_requests.get(request_id).unwrap().lifetime.cancelled
    PeerNamespacePublication(request_id) =>
      self.namespace_requests.get(request_id).unwrap().lifetime.cancelled
    NamespaceSubscriptionResponse(request_id) =>
      self.namespace_subscriptions.get(request_id).unwrap().lifetime.cancelled
    InboundNamespaceSubscription(_) =>
      self.inbound_namespace_subscriptions.get(stream).unwrap().lifetime.cancelled
    TrackStatusResponse(request_id) =>
      self.track_status_requests.get(request_id).unwrap().lifetime.cancelled
    InboundTrackStatus(_) =>
      self.inbound_track_status.get(stream).unwrap().lifetime.cancelled
    SubscribeTracksResponse(request_id) =>
      self.subscribe_tracks_requests.get(request_id).unwrap().lifetime.cancelled
    InboundSubscribeTracks(_) =>
      self.inbound_subscribe_tracks.get(stream).unwrap().lifetime.cancelled
  }
}

///|
/// Close the local direction of a completed request stream exactly once.
fn Session::request_local_fin_actions(
  self : Session,
  stream : StreamId,
) -> Array[SessionAction] {
  guard self.request_stream_routes.get(stream) is Some(owner) else { return [] }
  if self.request_route_local_send_closed(stream, owner) {
    return []
  }
  self.note_request_local_fin(stream)
  [SendFin(stream, b"")]
}

///|
/// Build the transport actions for one lifetime transition. All families use
/// the same ABORT/STOP mapping after updating their own lifetime field.
fn lifetime_transition_actions(
  stream : StreamId,
  update : @lifecycle.RequestLifetimeUpdate,
) -> Array[SessionAction] {
  let actions : Array[SessionAction] = []
  if update.actions.abort_send {
    actions.push(AbortSend(stream, update.state.cancel_error_code.unwrap()))
  }
  if update.actions.stop_receiving {
    actions.push(StopReceiving(stream, update.state.cancel_error_code.unwrap()))
  }
  actions
}
