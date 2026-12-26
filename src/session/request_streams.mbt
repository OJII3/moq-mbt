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
/// Family of an inbound request route used to validate opaque tokens.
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
/// How a protocol error on a request stream is handled.
priv enum RequestStreamErrorDisposition {
  CloseSession
  CancelRequest
  StopStreamOnly
}

///|
fn RequestStreamOwner::inbound_route_family(
  self : RequestStreamOwner,
) -> InboundRouteFamily? {
  match self {
    PublicationResponse(_) => Some(PeerPublicationRoute)
    NamespacePublicationResponse(_) | PeerNamespacePublication(_) =>
      Some(NamespaceRequestRoute)
    InboundSubscription(_) => Some(InboundSubscriptionRoute)
    InboundNamespaceSubscription(_) => Some(InboundNamespaceSubscriptionRoute)
    InboundSubscribeTracks(_) => Some(InboundSubscribeTracksRoute)
    InboundTrackStatus(_) => Some(InboundTrackStatusRoute)
    _ => None
  }
}

///|
fn RequestStreamOwner::accepts_peer_goaway(self : RequestStreamOwner) -> Bool {
  match self {
    InboundSubscription(_)
    | NamespacePublicationResponse(_)
    | PeerNamespacePublication(_)
    | InboundNamespaceSubscription(_)
    | InboundTrackStatus(_)
    | InboundSubscribeTracks(_) => true
    _ => false
  }
}

///|
/// Protocol-error policy keyed by the route owner and, for a namespace
/// publication, whether this session initiated it.
fn Session::request_stream_error_disposition(
  self : Session,
  stream : StreamId,
) -> RequestStreamErrorDisposition {
  match self.request_routing.request_stream_routes.get(stream) {
    None => StopStreamOnly
    Some(NamespaceSubscriptionResponse(_))
    | Some(InboundNamespaceSubscription(_)) => CloseSession
    Some(NamespacePublicationResponse(request_id)) =>
      match self.namespaces.namespace_requests.get(request_id) {
        Some(request) if request.locally_initiated => CloseSession
        Some(_) => CancelRequest
        None => StopStreamOnly
      }
    Some(FetchResponse(_)) => StopStreamOnly
    Some(_) => CancelRequest
  }
}

///|
fn Session::validate_inbound_request_route(
  self : Session,
  request : InboundRequest,
  family : InboundRouteFamily,
) -> Result[Unit, SessionError] {
  let route_id = match
    self.request_routing.request_stream_routes.get(request.stream) {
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
  let route_id = match
    self.request_routing.request_stream_routes.get(update.stream) {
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
  let stream = match self.request_routing.peer_request_ids.get(request_id) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  match self.request_routing.request_stream_routes.get(stream) {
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
  self.request_routing.request_stream_routes[stream] = owner
  self.refresh_request_stream_route(stream)
}

///|
/// Read and mutate the request-stream lifetime owned by `owner` in place.
/// Returning the updated lifetime lets callers use the same transition state
/// without duplicating the family lookup.
fn Session::update_request_stream_route_lifetime(
  self : Session,
  stream : StreamId,
  owner : RequestStreamOwner,
  update : (@lifecycle.RequestLifetime) -> @lifecycle.RequestLifetime,
) -> @lifecycle.RequestLifetime? {
  match owner {
    TrackResponse(request_id) | PublicationResponse(request_id) =>
      match self.track_requests.requests.get(request_id) {
        Some(request) => {
          let lifetime = update(request.lifetime)
          request.lifetime = lifetime
          Some(lifetime)
        }
        None => None
      }
    InboundSubscription(_) =>
      match self.track_requests.inbound_subscriptions.get(stream) {
        Some(inbound) => {
          let lifetime = update(inbound.lifetime)
          inbound.lifetime = lifetime
          Some(lifetime)
        }
        None => None
      }
    FetchResponse(request_id) =>
      match self.fetch.fetches.get(request_id) {
        Some(fetch) => {
          let lifetime = update(fetch.lifetime)
          fetch.lifetime = lifetime
          Some(lifetime)
        }
        None => None
      }
    NamespacePublicationResponse(request_id)
    | PeerNamespacePublication(request_id) =>
      match self.namespaces.namespace_requests.get(request_id) {
        Some(request) => {
          let lifetime = update(request.lifetime)
          request.lifetime = lifetime
          Some(lifetime)
        }
        None => None
      }
    NamespaceSubscriptionResponse(request_id) =>
      match self.namespaces.namespace_subscriptions.get(request_id) {
        Some(request) => {
          let lifetime = update(request.lifetime)
          request.lifetime = lifetime
          Some(lifetime)
        }
        None => None
      }
    InboundNamespaceSubscription(_) =>
      match self.namespaces.inbound_namespace_subscriptions.get(stream) {
        Some(inbound) => {
          let lifetime = update(inbound.lifetime)
          inbound.lifetime = lifetime
          Some(lifetime)
        }
        None => None
      }
    TrackStatusResponse(request_id) =>
      match self.track_status.track_status_requests.get(request_id) {
        Some(request) => {
          let lifetime = update(request.lifetime)
          request.lifetime = lifetime
          Some(lifetime)
        }
        None => None
      }
    InboundTrackStatus(_) =>
      match self.track_status.inbound_track_status.get(stream) {
        Some(inbound) => {
          let lifetime = update(inbound.lifetime)
          inbound.lifetime = lifetime
          Some(lifetime)
        }
        None => None
      }
    SubscribeTracksResponse(request_id) =>
      match self.subscription_tracks.subscribe_tracks_requests.get(request_id) {
        Some(request) => {
          let lifetime = update(request.lifetime)
          request.lifetime = lifetime
          Some(lifetime)
        }
        None => None
      }
    InboundSubscribeTracks(_) =>
      match self.subscription_tracks.inbound_subscribe_tracks.get(stream) {
        Some(inbound) => {
          let lifetime = update(inbound.lifetime)
          inbound.lifetime = lifetime
          Some(lifetime)
        }
        None => None
      }
  }
}

///|
/// Read the request-stream lifetime from the family map that owns `owner`.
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
  guard self.request_routing.request_stream_routes.get(stream) is Some(owner) else {
    return None
  }
  let result = self.update_request_stream_route_lifetime(stream, owner, update)
  if result is Some(_) {
    self.retention_dirty = true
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
  guard self.request_routing.request_stream_routes.get(stream) is Some(owner) else {
    return None
  }
  guard self.request_stream_route_lifetime(stream, owner) is Some(lifetime) else {
    return None
  }
  let update = lifetime.transition(event, stream_open)
  ignore(
    self.update_request_stream_route_lifetime(stream, owner, fn(_) {
      update.state
    }),
  )
  self.retention_dirty = true
  Some(update)
}

///|
/// Mark a route eligible for tombstone retention once both request-stream
/// directions are closed. Active or half-closed routes stay protected.
fn Session::refresh_request_stream_route(
  self : Session,
  stream : StreamId,
) -> Unit {
  guard self.request_routing.request_stream_routes.get(stream) is Some(owner) else {
    return
  }
  if self.request_routing.closed_request_stream_routes.contains(stream) {
    return
  }
  guard self.request_stream_route_lifetime(stream, owner) is Some(lifetime) else {
    return
  }
  if !lifetime.local_send_closed || !lifetime.peer_send_closed {
    return
  }
  self.request_routing.closed_request_stream_routes.push(stream)
  self.evict_closed_request_stream_routes()
}

///|
/// Evict the oldest closed request-stream routes beyond the configured bound.
/// The evicted stream keeps a lightweight discarded marker so late data is
/// ignored rather than parsed as a new peer request. Discarded markers share
/// the same FIFO bound so eviction history cannot grow without limit.
fn Session::evict_closed_request_stream_routes(self : Session) -> Unit {
  let limit = self.config.max_closed_request_stream_routes
  if limit == 0UL {
    return
  }
  while self.request_routing.closed_request_stream_routes.length().to_uint64() >
        limit {
    let oldest = self.request_routing.closed_request_stream_routes.remove(0)
    self.request_routing.request_stream_routes.remove(oldest)
    self.request_routing.inbound_buffers.remove(oldest)
    self.release_peer_update_ids_for_stream(oldest)
    let peer_ids = self.request_routing.peer_request_ids
      .iter()
      .filter_map(fn(entry) {
        let (request_id, stream) = entry
        if stream == oldest {
          Some(request_id)
        } else {
          None
        }
      })
      .to_array()
    for request_id in peer_ids {
      self.request_routing.peer_request_ids.remove(request_id)
    }
    self.request_routing.request_goaway_streams.remove(oldest)
    self.request_routing.request_goaway_deadlines.remove(oldest)
    self.inbound_stream_kinds[oldest] = Discarded
    self.request_routing.discarded_request_stream_routes.push(oldest)
  }
  while self.request_routing.discarded_request_stream_routes
        .length()
        .to_uint64() >
        limit {
    let expired = self.request_routing.discarded_request_stream_routes.remove(0)
    if self.inbound_stream_kinds.get(expired) is Some(Discarded) {
      self.inbound_stream_kinds.remove(expired)
    }
  }
}

///|
/// Clear a discarded stream marker, any buffered stream state, and its
/// eviction FIFO entry when the stream reaches FIN or RESET.
fn Session::clear_discarded_stream_marker(
  self : Session,
  stream : StreamId,
) -> Unit {
  self.inbound_stream_kinds.remove(stream)
  self.request_routing.inbound_buffers.remove(stream)
  self.inbound_unclassified_buffers.remove(stream)
  match self.request_routing.discarded_request_stream_routes.search(stream) {
    Some(index) =>
      ignore(self.request_routing.discarded_request_stream_routes.remove(index))
    None => ()
  }
}

///|
fn Session::request_stream_exists(self : Session, stream : StreamId) -> Bool {
  self.request_routing.request_stream_routes.get(stream) is Some(_)
}

///|
fn Session::has_active_request_family_work(self : Session) -> Bool {
  self.track_requests.has_active_work() ||
  self.fetch.has_active_work() ||
  self.track_status.has_active_work() ||
  self.subscription_tracks.has_active_work() ||
  self.namespaces.has_active_work()
}

///|
fn Session::request_stream_id(self : Session, stream : StreamId) -> RequestId {
  match self.request_routing.request_stream_routes.get(stream) {
    Some(owner) => owner.request_id()
    None => RequestId(0UL)
  }
}

///|
fn Session::finish_request_stream(
  self : Session,
  stream : StreamId,
) -> Result[Array[SessionAction], SessionError]? {
  let result = match self.request_routing.request_stream_routes.get(stream) {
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
  let request = match self.track_requests.requests.get(request_id) {
    Some(value) => value
    None => return Ok([])
  }
  guard self.advance_request_stream_route_lifetime(stream, PeerFin, true)
    is Some(_) else {
    return Ok([])
  }
  request.response_buffer.clear()
  self.request_routing.inbound_buffers.remove(stream)
  let peer_publication = match
    self.request_routing.request_stream_routes.get(stream) {
    Some(PublicationResponse(_)) => true
    _ => false
  }
  if peer_publication && !request.is_terminal() {
    let error_code = request.lifetime.cancel_error_code.unwrap_or(1UL)
    request.mark_terminal(self)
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
  self.request_routing.inbound_buffers.remove(stream)
  Ok([])
}

///|
fn Session::note_request_local_fin(self : Session, stream : StreamId) -> Unit {
  guard self.request_routing.request_stream_routes.get(stream) is Some(owner) else {
    return
  }
  match
    self.update_request_stream_route_lifetime(stream, owner, fn(lifetime) {
      lifetime.advance(LocalFin, true)
    }) {
    Some(_) => self.retention_dirty = true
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
/// Close the local direction of a completed request stream exactly once.
fn Session::request_local_fin_actions(
  self : Session,
  stream : StreamId,
) -> Array[SessionAction] {
  guard self.request_routing.request_stream_routes.get(stream) is Some(owner) else {
    return []
  }
  match self.request_stream_route_lifetime(stream, owner) {
    Some(lifetime) if lifetime.local_send_closed => return []
    Some(_) => ()
    None => return []
  }
  match
    self.update_request_stream_route_lifetime(stream, owner, fn(lifetime) {
      lifetime.advance(LocalFin, true)
    }) {
    Some(_) => self.retention_dirty = true
    None => return []
  }
  self.refresh_request_stream_route(stream)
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
