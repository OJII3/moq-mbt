///|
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
/// The family table for request-stream owners: every owner variant maps to
/// exactly one family, and `key` turns that family plus the route stream into
/// the shared `RequestKey`.
fn RequestStreamOwner::family(self : RequestStreamOwner) -> RequestFamily {
  match self {
    TrackResponse(_) | PublicationResponse(_) => TrackRequestFamily
    InboundSubscription(_) => InboundSubscriptionFamily
    FetchResponse(_) => FetchFamily
    NamespacePublicationResponse(_) | PeerNamespacePublication(_) =>
      NamespaceRequestFamily
    NamespaceSubscriptionResponse(_) => NamespaceSubscriptionFamily
    InboundNamespaceSubscription(_) => InboundNamespaceSubscriptionFamily
    TrackStatusResponse(_) => TrackStatusRequestFamily
    InboundTrackStatus(_) => InboundTrackStatusFamily
    SubscribeTracksResponse(_) => SubscribeTracksRequestFamily
    InboundSubscribeTracks(_) => InboundSubscribeTracksFamily
  }
}

///|
fn RequestStreamOwner::key(
  self : RequestStreamOwner,
  stream : StreamId,
) -> RequestKey {
  RequestKey::from_family(self.family(), self.request_id(), stream)
}

///|
/// Whether the owner is the local response side of a request stream.
fn RequestStreamOwner::is_local_response(self : RequestStreamOwner) -> Bool {
  match self {
    TrackResponse(_)
    | PublicationResponse(_)
    | FetchResponse(_)
    | NamespacePublicationResponse(_)
    | NamespaceSubscriptionResponse(_)
    | TrackStatusResponse(_)
    | SubscribeTracksResponse(_) => true
    InboundSubscription(_)
    | PeerNamespacePublication(_)
    | InboundNamespaceSubscription(_)
    | InboundTrackStatus(_)
    | InboundSubscribeTracks(_) => false
  }
}

///|
/// Whether the owner is a peer-initiated PUBLISH whose response side is local.
fn RequestStreamOwner::is_peer_publication(self : RequestStreamOwner) -> Bool {
  match self {
    PublicationResponse(_) => true
    _ => false
  }
}

///|
/// Whether the owner is a peer-initiated request stream whose frames are
/// decoded as peer request messages.
fn RequestStreamOwner::is_inbound_request(self : RequestStreamOwner) -> Bool {
  match self {
    InboundSubscription(_)
    | PeerNamespacePublication(_)
    | InboundNamespaceSubscription(_)
    | InboundTrackStatus(_)
    | InboundSubscribeTracks(_) => true
    _ => false
  }
}

///|
fn RequestStreamOwner::is_peer_namespace_publication(
  self : RequestStreamOwner,
) -> Bool {
  match self {
    PeerNamespacePublication(_) => true
    _ => false
  }
}

///|
#derive(Eq)
priv enum InboundRouteFamily {
  PeerPublicationRoute
  NamespaceRequestRoute
  InboundSubscriptionRoute
  InboundNamespaceSubscriptionRoute
  InboundSubscribeTracksRoute
  InboundTrackStatusRoute
}

///|
priv enum RequestStreamErrorDisposition {
  CloseSession
  CancelRequest
  StopStreamOnly
}

///|
fn RequestStreamOwner::inbound_route_family(
  self : RequestStreamOwner,
) -> InboundRouteFamily? {
  if self.family() == TrackRequestFamily && self.is_peer_publication() {
    Some(PeerPublicationRoute)
  } else {
    self.family().meta().inbound_route_family
  }
}

///|
fn RequestStreamOwner::accepts_peer_goaway(self : RequestStreamOwner) -> Bool {
  self.family().meta().accepts_peer_goaway
}

///|
fn Session::request_stream_error_disposition(
  self : Session,
  stream : StreamId,
) -> RequestStreamErrorDisposition {
  match self.router.owner(stream) {
    None => StopStreamOnly
    Some(owner) =>
      match owner.family() {
        NamespaceSubscriptionFamily | InboundNamespaceSubscriptionFamily =>
          CloseSession
        FetchFamily => StopStreamOnly
        NamespaceRequestFamily =>
          match self.requests.namespace_request(owner.request_id()) {
            Some(request) if request.locally_initiated => CloseSession
            Some(_) => CancelRequest
            None =>
              if owner.is_peer_namespace_publication() {
                CancelRequest
              } else {
                StopStreamOnly
              }
          }
        _ => CancelRequest
      }
  }
}

///|
fn Session::validate_inbound_request_route(
  self : Session,
  request : InboundRequest,
  family : InboundRouteFamily,
) -> Result[Unit, SessionError] {
  let route_id = match self.router.owner(request.stream) {
    Some(owner) if owner.inbound_route_family() == Some(family) =>
      owner.request_id()
    _ => return Err(UnknownStream)
  }
  if route_id != request.request_id {
    return Err(UnknownRequest)
  }
  Ok(())
}

///|
fn Session::validate_inbound_request_update_route(
  self : Session,
  update : InboundRequestUpdate,
  family : InboundRouteFamily,
) -> Result[Unit, SessionError] {
  let route_id = match self.router.owner(update.stream) {
    Some(owner) if owner.inbound_route_family() == Some(family) =>
      owner.request_id()
    _ => return Err(UnknownStream)
  }
  if route_id != update.request_id {
    return Err(UnknownRequest)
  }
  Ok(())
}

///|
fn Session::inbound_request_stream_for_family(
  self : Session,
  request_id : RequestId,
  family : InboundRouteFamily,
) -> Result[StreamId, SessionError] {
  let stream = match self.router.peer_request_stream(request_id) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  match self.router.owner(stream) {
    Some(owner) if owner.inbound_route_family() == Some(family) => Ok(stream)
    _ => Err(UnknownRequest)
  }
}

///|
fn Session::set_request_stream_owner(
  self : Session,
  stream : StreamId,
  owner : RequestStreamOwner,
) -> Unit {
  self.router.set_owner(stream, owner)
  self.refresh_request_stream_route(stream)
}

///|
fn Session::update_request_stream_route_lifetime(
  self : Session,
  stream : StreamId,
  owner : RequestStreamOwner,
  update : (@lifecycle.RequestLifetime) -> @lifecycle.RequestLifetime,
) -> @lifecycle.RequestLifetime? {
  guard self.request_core(owner.key(stream)) is Some(core) else { return None }
  let lifetime = update(core.lifetime)
  core.lifetime = lifetime
  Some(lifetime)
}

///|
fn Session::request_stream_route_lifetime(
  self : Session,
  stream : StreamId,
  owner : RequestStreamOwner,
) -> @lifecycle.RequestLifetime? {
  self.update_request_stream_route_lifetime(stream, owner, fn(lifetime) {
    lifetime
  })
}

///|
fn Session::update_request_stream_route_lifetime_for_stream(
  self : Session,
  stream : StreamId,
  update : (@lifecycle.RequestLifetime) -> @lifecycle.RequestLifetime,
) -> @lifecycle.RequestLifetime? {
  guard self.router.owner(stream) is Some(owner) else { return None }
  let result = self.update_request_stream_route_lifetime(stream, owner, update)
  if result is Some(_) {

  }
  result
}

///|
fn Session::advance_request_stream_route_lifetime(
  self : Session,
  stream : StreamId,
  event : @lifecycle.RequestLifetimeEvent,
  stream_open : Bool,
) -> @lifecycle.RequestLifetime? {
  self.update_request_stream_route_lifetime_for_stream(stream, fn(lifetime) {
    lifetime.advance(event, stream_open)
  })
}

///|
fn Session::transition_request_stream_route_lifetime(
  self : Session,
  stream : StreamId,
  event : @lifecycle.RequestLifetimeEvent,
  stream_open : Bool,
) -> @lifecycle.RequestLifetimeUpdate? {
  guard self.router.owner(stream) is Some(owner) else { return None }
  guard self.request_stream_route_lifetime(stream, owner) is Some(lifetime) else {
    return None
  }
  let update = lifetime.transition(event, stream_open)
  ignore(
    self.update_request_stream_route_lifetime(stream, owner, fn(_) {
      update.state
    }),
  )
  Some(update)
}

///|
fn Session::refresh_request_stream_route(
  self : Session,
  stream : StreamId,
) -> Unit {
  guard self.router.owner(stream) is Some(owner) else { return }
  if self.router.is_closed_route(stream) {
    return
  }
  guard self.request_stream_route_lifetime(stream, owner) is Some(lifetime) else {
    return
  }
  if !lifetime.local_send_closed || !lifetime.peer_send_closed {
    return
  }
  self.router.mark_closed_route(stream)
  self.evict_closed_request_stream_routes()
}

///|
fn Session::evict_closed_request_stream_routes(self : Session) -> Unit {
  let limit = self.config.max_closed_request_stream_routes
  for oldest in self.router.evict_closed_routes(limit) {
    self.release_inbound_buffer(oldest)
    self.release_peer_update_ids_for_stream(oldest)
  }
}

///|
fn Session::clear_discarded_stream_marker(
  self : Session,
  stream : StreamId,
) -> Unit {
  self.router.clear_discarded_stream(stream)
}

///|
fn Session::request_stream_exists(self : Session, stream : StreamId) -> Bool {
  self.router.has_route(stream)
}

///|
fn Session::request_stream_id(self : Session, stream : StreamId) -> RequestId {
  match self.router.owner(stream) {
    Some(owner) => owner.request_id()
    None => RequestId(0UL)
  }
}

///|
fn Session::finish_non_fetch_request_stream(
  self : Session,
  stream : StreamId,
) -> Result[Array[SessionAction], SessionError]? {
  guard self.router.owner(stream) is Some(owner) else { return None }
  let result = match owner.family() {
    TrackStatusRequestFamily =>
      Some(self.finish_track_status_local_stream(stream, owner.request_id()))
    InboundTrackStatusFamily =>
      Some(self.finish_inbound_track_status_stream(stream))
    SubscribeTracksRequestFamily =>
      Some(
        self.finish_subscribe_tracks_local_stream(stream, owner.request_id()),
      )
    InboundSubscribeTracksFamily =>
      Some(self.finish_inbound_subscribe_tracks_stream(stream))
    NamespaceSubscriptionFamily =>
      Some(
        self.finish_local_namespace_subscription_stream(
          stream,
          owner.request_id(),
        ),
      )
    InboundNamespaceSubscriptionFamily =>
      Some(Ok(self.end_inbound_namespace_subscription(stream, PeerFin)))
    NamespaceRequestFamily =>
      Some(self.finish_namespace_request_stream(stream, owner.request_id()))
    TrackRequestFamily =>
      Some(self.finish_track_request_stream(stream, owner.request_id()))
    InboundSubscriptionFamily =>
      Some(self.finish_inbound_subscription_stream(stream))
    FetchFamily => None
    PublishedSubscriptionFamily => None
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
  if !self.request_stream_exists(stream) {
    return None
  }
  Some(Ok(self.end_request_stream(stream, PeerReset(error_code))))
}

///|
fn Session::finish_track_request_stream(
  self : Session,
  stream : StreamId,
  request_id : RequestId,
) -> Result[Array[SessionAction], SessionError] {
  let request = match self.requests.track_request(request_id) {
    Some(value) => value
    None => return Ok([])
  }
  guard self.advance_request_stream_route_lifetime(stream, PeerFin, true)
    is Some(_) else {
    return Ok([])
  }
  request.core.response_buffer.clear()
  self.release_inbound_buffer(stream)
  let peer_publication = !request.locally_initiated
  if peer_publication && !request.is_terminal() {
    let error_code = request.core.lifetime.cancel_error_code.unwrap_or(1UL)
    request.mark_terminal()
    request.pending_local_update = None
    request.object_drain.cancel()
    let actions : Array[SessionAction] = []
    actions.append(self.cancel_incoming_object_streams(request_id, error_code))
    actions.append(self.remove_fill_fetches(request_id, error_code))
    actions.append(self.request_local_fin_actions(stream))
    self.emit_notice(
      Publish(
        PeerPublicationEndedNotice(InboundRequest::new(request_id, stream)),
      ),
    )
    Ok(self.finish_actions(actions))
  } else {
    Ok([])
  }
}

///|
fn Session::finish_inbound_subscription_stream(
  self : Session,
  stream : StreamId,
) -> Result[Array[SessionAction], SessionError] {
  guard self.advance_request_stream_route_lifetime(stream, PeerFin, true)
    is Some(_) else {
    return Ok([])
  }
  self.release_inbound_buffer(stream)
  Ok([])
}

///|
fn Session::note_request_local_fin(self : Session, stream : StreamId) -> Unit {
  guard self.router.owner(stream) is Some(owner) else { return }
  match
    self.update_request_stream_route_lifetime(stream, owner, fn(lifetime) {
      lifetime.advance(LocalFin, true)
    }) {
    Some(_) => ()
    None => return
  }
  self.refresh_request_stream_route(stream)
}

///|
fn Session::request_route_cancelled(
  self : Session,
  stream : StreamId,
  owner : RequestStreamOwner,
) -> Bool {
  match self.request_stream_route_lifetime(stream, owner) {
    Some(lifetime) => lifetime.cancelled
    None => true
  }
}

///|
fn Session::request_local_fin_actions(
  self : Session,
  stream : StreamId,
) -> Array[SessionAction] {
  guard self.router.owner(stream) is Some(owner) else { return [] }
  match self.request_stream_route_lifetime(stream, owner) {
    Some(lifetime) if lifetime.local_send_closed => return []
    Some(_) => ()
    None => return []
  }
  match
    self.update_request_stream_route_lifetime(stream, owner, fn(lifetime) {
      lifetime.advance(LocalFin, true)
    }) {
    Some(_) => ()
    None => return []
  }
  self.refresh_request_stream_route(stream)
  [SendFin(stream, b"")]
}

///|
fn lifetime_transition_actions(
  stream : StreamId,
  update : @lifecycle.RequestLifetimeUpdate,
) -> Array[SessionAction] {
  let actions : Array[SessionAction] = []
  let code = update.state.cancel_error_code.unwrap_or(1UL)
  if update.actions.abort_send {
    actions.push(AbortSend(stream, code))
  }
  if update.actions.stop_receiving {
    actions.push(StopReceiving(stream, code))
  }
  actions
}
