///|
/// The protocol owner of a bidirectional request stream. The route is the
/// single stream→request index; each variant points at the family payload map
/// that owns the request state.
priv enum RequestStreamOwner {
  TrackResponse(UInt64)
  PublicationResponse(UInt64)
  InboundSubscription(UInt64)
  FetchResponse(UInt64)
  NamespacePublicationResponse(UInt64)
  PeerNamespacePublication(UInt64)
  NamespaceSubscriptionResponse(UInt64)
  InboundNamespaceSubscription(UInt64)
  TrackStatusResponse(UInt64)
  InboundTrackStatus(UInt64)
  SubscribeTracksResponse(UInt64)
  InboundSubscribeTracks(UInt64)
}

///|
fn RequestStreamOwner::request_id(self : RequestStreamOwner) -> UInt64 {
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
fn ClientSession::set_request_stream_owner(
  self : ClientSession,
  stream : Int64,
  owner : RequestStreamOwner,
) -> Unit {
  self.request_stream_routes[stream] = owner
}

///|
fn ClientSession::request_stream_exists(
  self : ClientSession,
  stream : Int64,
) -> Bool {
  self.request_stream_routes.get(stream) is Some(_)
}

///|
fn ClientSession::request_stream_requires_cancel(
  self : ClientSession,
  stream : Int64,
) -> Bool {
  match self.request_stream_routes.get(stream) {
    Some(owner) => owner.requires_cancel()
    None => false
  }
}

///|
fn ClientSession::has_active_request_family_work(self : ClientSession) -> Bool {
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
fn ClientSession::request_stream_id(
  self : ClientSession,
  stream : Int64,
) -> UInt64 {
  match self.request_stream_routes.get(stream) {
    Some(owner) => owner.request_id()
    None => 0UL
  }
}

///|
fn ClientSession::finish_request_stream(
  self : ClientSession,
  stream : Int64,
) -> Result[Array[SessionAction], ClientSessionError]? {
  match self.request_stream_routes.get(stream) {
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
}

///|
fn ClientSession::reset_request_stream(
  self : ClientSession,
  stream : Int64,
  error_code : UInt64,
) -> Result[Array[SessionAction], ClientSessionError]? {
  match self.request_stream_routes.get(stream) {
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
}

///|
fn ClientSession::finish_track_request_stream(
  self : ClientSession,
  stream : Int64,
  request_id : UInt64,
) -> Result[Array[SessionAction], ClientSessionError] {
  let request = self.requests.get(request_id).unwrap()
  request.lifetime = request.lifetime.advance(PeerFin, true)
  request.response_buffer = b""
  self.inbound_buffers.remove(stream)
  Ok([])
}

///|
fn ClientSession::finish_inbound_subscription_stream(
  self : ClientSession,
  stream : Int64,
) -> Result[Array[SessionAction], ClientSessionError] {
  let inbound = self.inbound_subscriptions.get(stream).unwrap()
  inbound.lifetime = inbound.lifetime.advance(PeerFin, true)
  self.inbound_buffers.remove(stream)
  Ok([])
}

///|
fn ClientSession::note_request_local_fin(
  self : ClientSession,
  stream : Int64,
) -> Unit {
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
}

///|
fn ClientSession::note_track_request_local_fin(
  self : ClientSession,
  request_id : UInt64,
) -> Unit {
  let request = self.requests.get(request_id).unwrap()
  request.lifetime = request.lifetime.advance(LocalFin, true)
}

///|
fn ClientSession::note_namespace_request_local_fin(
  self : ClientSession,
  request_id : UInt64,
) -> Unit {
  let request = self.namespace_requests.get(request_id).unwrap()
  request.lifetime = request.lifetime.advance(LocalFin, true)
}

///|
fn ClientSession::request_route_local_send_closed(
  self : ClientSession,
  stream : Int64,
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
fn ClientSession::request_route_cancelled(
  self : ClientSession,
  stream : Int64,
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
fn ClientSession::request_local_fin_actions(
  self : ClientSession,
  stream : Int64,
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
  stream : Int64,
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
