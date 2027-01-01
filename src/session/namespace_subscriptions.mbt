///|
priv struct NamespaceSubscription {
  mut prefix : @protocol.TrackNamespace
  parameters : Array[@protocol.MessageParameter]
  core : RequestCore
  mut active_namespaces : Array[@protocol.TrackNamespace]
  mut pending_update : PendingNamespaceSubscriptionUpdate?
}

///|
priv struct InboundNamespaceSubscription {
  request_id : RequestId
  mut prefix : @protocol.TrackNamespace
  mut active_namespaces : Array[@protocol.TrackNamespace]
  mut pending_updates : Array[PendingNamespaceSubscriptionUpdate]
  core : RequestCore
}

///|
priv struct PendingNamespaceSubscriptionUpdate {
  request_id : RequestId
  prefix : @protocol.TrackNamespace
}

///|
fn namespace_has_prefix(
  ns : @protocol.TrackNamespace,
  prefix : @protocol.TrackNamespace,
) -> Bool {
  ns.fields.has_prefix(prefix.fields)
}

///|
fn namespace_prefixes_overlap(
  left : @protocol.TrackNamespace,
  right : @protocol.TrackNamespace,
) -> Bool {
  namespace_has_prefix(left, right) || namespace_has_prefix(right, left)
}

///|
fn namespace_join(
  prefix : @protocol.TrackNamespace,
  suffix : @protocol.TrackNamespace,
) -> Result[@protocol.TrackNamespace, @protocol.EncodeError] {
  @protocol.join_track_namespace(prefix, suffix)
}

///|
fn namespace_parameter_prefix(
  parameters : Array[@protocol.MessageParameter],
) -> Result[@protocol.TrackNamespace, SessionError] {
  let mut prefix : @protocol.TrackNamespace? = None
  for parameter in parameters {
    match parameter {
      TrackNamespacePrefix(value) if prefix is None => prefix = Some(value)
      AuthorizationToken(_) => ()
      _ => return Err(UnexpectedPeerMessage)
    }
  }
  match prefix {
    Some(value) => Ok(value)
    None => Err(UnexpectedPeerMessage)
  }
}

///|
fn Session::receive_peer_namespace_subscription_update(
  self : Session,
  stream : StreamId,
  update : @protocol.RequestUpdateMessage,
) -> Result[Array[SessionAction], SessionError] {
  match self.streams.owner(stream) {
    Some(owner) if owner.family() == InboundNamespaceSubscriptionFamily => ()
    _ => return Err(UnknownStream)
  }
  let inbound = match self.requests.inbound_namespace_subscription(stream) {
    Some(value) => value
    None => return Ok([])
  }
  if !self.peer_request_id_valid(update.request_id) {
    return Err(InvalidRequestId)
  }
  let update_id = RequestId(update.request_id)
  if self.peer_request_id_seen(update_id) {
    return Err(DuplicateRequestId)
  }
  match self.ensure_request_update_allowed(inbound.pending_updates.length()) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let resolved = self.resolve_inbound_auth_tokens(update.parameters)
  let mut token_reject : UInt64? = None
  let parameters = match resolved {
    Ok(value) => value
    Err(Close(error)) => return Err(error)
    Err(Reject(code)) => {
      token_reject = Some(code)
      []
    }
  }
  if !inbound.core.state.is_accepted() {
    return Err(SubscriptionNotAccepted)
  }
  if token_reject is Some(code) {
    match self.register_peer_update_id(update_id, stream) {
      Ok(_) => ()
      Err(error) => return Err(error)
    }
    let rejected = inbound.pending_updates.map(fn(pending) {
      pending.request_id
    })
    rejected.push(update_id)
    return self.reject_namespace_subscription_updates(
      stream,
      inbound,
      rejected,
      auth_token_request_error(code),
    )
  }
  let prefix = match namespace_parameter_prefix(parameters) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  match self.register_peer_update_id(update_id, stream) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  inbound.pending_updates.push({ request_id: update_id, prefix, })
  let token = InboundRequestUpdate::new(inbound.request_id, update_id, stream)
  if prefix.is_reserved() {
    let rejected = inbound.pending_updates.map(fn(pending) {
      pending.request_id
    })
    return self.reject_namespace_subscription_updates(
      stream,
      inbound,
      rejected,
      @protocol.RequestErrorMessage::does_not_exist(),
    )
  }
  if self.control.goaway_sent() {
    let error = @protocol.RequestErrorMessage::going_away()
    return self.reject_namespace_subscription_update(token, error)
  }
  self.emit_notice(
    Namespace(
      PeerNamespaceSubscriptionUpdateRequestedNotice(token, prefix, parameters),
    ),
  )
  Ok([])
}

///|
fn Session::receive_peer_namespace_subscription(
  self : Session,
  stream : StreamId,
  message : @protocol.NamespaceRequestMessage,
) -> Result[Array[SessionAction], SessionError] {
  let start = match
    self.begin_inbound_request(
      stream,
      message.request_id,
      message.parameters,
      message.track_namespace.is_reserved(),
      true,
      fn(token, error) {
        self.emit_notice(
          Namespace(PeerNamespaceSubscriptionRejectedNotice(token, error)),
        )
      },
      fn(_parameters) {
        for (_, existing) in self.requests.all_inbound_namespace_subscriptions() {
          if existing.core.state.is_accepted() &&
            namespace_prefixes_overlap(existing.prefix, message.track_namespace) {
            return Reject(@protocol.RequestErrorMessage::prefix_overlap())
          }
        }
        Proceed
      },
    ) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  let (token, parameters) = match start {
    Started(token, parameters) => (token, parameters)
    Rejected(actions) => return Ok(actions)
  }
  let request_id = token.request_id()
  self.requests.map_peer_request(request_id, stream)
  self.requests.insert_inbound_namespace_subscription(stream, {
    request_id,
    prefix: message.track_namespace,
    active_namespaces: [],
    pending_updates: [],
    core: RequestCore::new(self.buffer_counter, Some(stream)),
  })
  self.set_request_stream_owner(
    stream,
    InboundNamespaceSubscription(request_id),
  )
  self.emit_notice(
    Namespace(
      PeerNamespaceSubscriptionRequestedNotice(
        token,
        message.track_namespace,
        parameters,
      ),
    ),
  )
  Ok([])
}

///|
#warnings("-unused_default_value")
/// @effects-api
fn Session::subscribe_namespace(
  self : Session,
  prefix : @protocol.TrackNamespace,
  parameters~ : Array[@protocol.MessageParameter] = [],
) -> Result[(RequestId, Array[SessionAction]), SessionError] {
  match self.ensure_new_request_allowed() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if prefix.is_reserved() {
    return Err(ReservedNamespace)
  }
  if !self.lifecycle.handshake_complete() {
    return Err(HandshakeNotComplete)
  }
  match self.validate_outbound_parameters(parameters) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let request_id = match self.allocate_request_id() {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  self.requests.insert_namespace_subscription(request_id, {
    prefix,
    parameters,
    core: RequestCore::new(self.buffer_counter, None),
    active_namespaces: [],
    pending_update: None,
  })
  Ok(
    (
      request_id,
      self.finish_actions([OpenStream(Bidirectional, Request(request_id))]),
    ),
  )
}

///|
#warnings("-unused_default_value")
/// @effects-api
fn Session::update_namespace_subscription(
  self : Session,
  request_id : RequestId,
  prefix : @protocol.TrackNamespace,
  parameters~ : Array[@protocol.MessageParameter] = [],
) -> Result[(RequestId, Array[SessionAction]), SessionError] {
  match self.ensure_new_request_allowed() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if prefix.is_reserved() {
    return Err(ReservedNamespace)
  }
  guard self.requests.namespace_subscription(request_id) is Some(request) else {
    return Err(UnknownRequest)
  }
  if !request.core.state.is_accepted() ||
    request.core.lifetime.local_send_closed ||
    request.core.lifetime.cancelled ||
    request.core.lifetime.peer_send_closed {
    return Err(SubscriptionNotAccepted)
  }
  if request.pending_update is Some(_) {
    return Err(RequestUpdatePending)
  }
  for (other_id, other) in self.requests.all_namespace_subscriptions() {
    if other_id != request_id &&
      other.core.state.is_accepted() &&
      !other.core.lifetime.cancelled &&
      !other.core.lifetime.peer_send_closed &&
      namespace_prefixes_overlap(other.prefix, prefix) {
      return Err(PrefixOverlap)
    }
  }
  guard request.core.stream is Some(stream) else {
    return Err(SubscriptionNotAccepted)
  }
  let prepared = match self.prepare_outbound_parameters(stream, parameters) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  prepared.parameters.push(TrackNamespacePrefix(prefix))
  let update_id = match self.allocate_request_id() {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  let bytes = match
    @protocol.encode_request_update(
      { request_id: update_id.to_uint64(), parameters: prepared.parameters, },
      RequestStream,
    ) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  self.commit_outbound_parameters(prepared)
  request.pending_update = Some({ request_id: update_id, prefix, })
  Ok((update_id, self.finish_actions([SendChunk(stream, bytes)])))
}

///|
/// Names already advertised through PUBLISH_NAMESPACE are included automatically.
/// @effects-api
fn Session::accept_namespace_subscription(
  self : Session,
  request : InboundRequest,
  application_namespaces : Array[@protocol.TrackNamespace],
) -> Result[Array[SessionAction], SessionError] {
  let stream = request.stream
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match
    self.validate_inbound_request_route(
      request,
      InboundNamespaceSubscriptionRoute,
    ) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let inbound = match self.requests.inbound_namespace_subscription(stream) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  if !inbound.core.state.is_pending() {
    return Err(UnexpectedMessage)
  }
  for
    (other_stream, other) in self.requests.all_inbound_namespace_subscriptions() {
    if other_stream != stream &&
      other.core.state.is_accepted() &&
      namespace_prefixes_overlap(other.prefix, inbound.prefix) {
      let error = @protocol.RequestErrorMessage::prefix_overlap()
      let response = match @protocol.encode_request_error(error) {
        Ok(value) => value
        Err(value) => return Err(Encoding(value))
      }
      inbound.core.state = Terminal
      self.note_request_local_fin(stream)
      self.emit_notice(
        Namespace(PeerNamespaceSubscriptionRejectedNotice(request, error)),
      )
      return Ok(self.finish_actions([SendFin(stream, response)]))
    }
  }
  let bytes = match
    @protocol.encode_request_ok({ parameters: [], properties: b"", }, Namespace) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  let known : Array[@protocol.TrackNamespace] = []
  for (_, publication) in self.requests.all_namespace_requests() {
    if publication.locally_initiated &&
      publication.core.state.is_accepted() &&
      namespace_has_prefix(publication.track_namespace, inbound.prefix) {
      append_unique_namespace(known, publication.track_namespace)
    }
  }
  for ns in self.requests.application_namespaces {
    if namespace_has_prefix(ns, inbound.prefix) {
      append_unique_namespace(known, ns)
    }
  }
  for ns in application_namespaces {
    if namespace_has_prefix(ns, inbound.prefix) {
      append_unique_namespace(known, ns)
    }
  }
  let planned : Array[(@protocol.TrackNamespace, Bytes)] = []
  for ns in known {
    match
      plan_namespace_available(
        inbound.prefix,
        inbound.active_namespaces,
        planned,
        self.config.max_active_namespaces,
        ns,
      ) {
      Ok(_) => ()
      Err(error) => return Err(error)
    }
  }
  inbound.core.state = Accepted
  for ns in application_namespaces {
    append_unique_namespace(self.requests.application_namespaces, ns)
  }
  self.emit_notice(Namespace(PeerNamespaceSubscriptionAcceptedNotice(request)))
  let actions : Array[SessionAction] = [SendChunk(stream, bytes)]
  self.commit_namespace_available(stream, planned, actions)
  Ok(self.finish_actions(actions))
}

///|
/// @effects-api
fn Session::accept_namespace_subscription_update(
  self : Session,
  update : InboundRequestUpdate,
  response_message : @protocol.RequestOkMessage,
) -> Result[Array[SessionAction], SessionError] {
  let stream = update.stream
  let update_id = update.update_id
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match
    self.validate_inbound_request_update_route(
      update,
      InboundNamespaceSubscriptionRoute,
    ) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let inbound = match self.requests.inbound_namespace_subscription(stream) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  if !inbound.core.state.is_accepted() ||
    inbound.pending_updates.is_empty() ||
    inbound.pending_updates[0].request_id != update_id {
    return Err(RequestUpdatePending)
  }
  let pending = inbound.pending_updates[0]
  for
    (other_stream, other) in self.requests.all_inbound_namespace_subscriptions() {
    if other_stream != stream &&
      other.core.state.is_accepted() &&
      namespace_prefixes_overlap(other.prefix, pending.prefix) {
      return self.reject_namespace_subscription_update(
        update,
        @protocol.RequestErrorMessage::prefix_overlap(),
      )
    }
  }
  let response = match
    @protocol.encode_request_ok(response_message, RequestUpdate) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  let known : Array[@protocol.TrackNamespace] = []
  for (_, publication) in self.requests.all_namespace_requests() {
    if publication.locally_initiated &&
      publication.core.state.is_accepted() &&
      namespace_has_prefix(publication.track_namespace, pending.prefix) {
      append_unique_namespace(known, publication.track_namespace)
    }
  }
  for ns in self.requests.application_namespaces {
    if namespace_has_prefix(ns, pending.prefix) {
      append_unique_namespace(known, ns)
    }
  }
  let planned : Array[(@protocol.TrackNamespace, Bytes)] = []
  let next_active : Array[@protocol.TrackNamespace] = []
  for ns in known {
    match
      plan_namespace_available(
        pending.prefix,
        next_active,
        planned,
        self.config.max_active_namespaces,
        ns,
      ) {
      Ok(_) => ()
      Err(error) => return Err(error)
    }
  }
  ignore(inbound.pending_updates.remove(0))
  self.release_peer_update_id(pending.request_id)
  inbound.prefix = pending.prefix
  self.emit_notice(
    Namespace(
      PeerNamespaceSubscriptionUpdateAcceptedNotice(update, response_message),
    ),
  )
  for ns in inbound.active_namespaces {
    self.emit_notice(
      Namespace(
        PeerNamespaceNoLongerAvailableNotice(
          InboundRequest::new(inbound.request_id, stream),
          ns,
        ),
      ),
    )
  }
  inbound.active_namespaces = []
  let actions : Array[SessionAction] = [SendChunk(stream, response)]
  self.commit_namespace_available(stream, planned, actions)
  Ok(self.finish_actions(actions))
}

///|
/// Reject a peer prefix update and terminate the namespace subscription.
/// @effects-api
fn Session::reject_namespace_subscription_update(
  self : Session,
  update : InboundRequestUpdate,
  error : @protocol.RequestErrorMessage,
) -> Result[Array[SessionAction], SessionError] {
  let stream = update.stream
  let update_id = update.update_id
  match self.ensure_open() {
    Ok(_) => ()
    Err(value) => return Err(value)
  }
  match
    self.validate_inbound_request_update_route(
      update,
      InboundNamespaceSubscriptionRoute,
    ) {
    Ok(_) => ()
    Err(value) => return Err(value)
  }
  let inbound = match self.requests.inbound_namespace_subscription(stream) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  if !inbound.core.state.is_accepted() ||
    inbound.pending_updates.is_empty() ||
    inbound.pending_updates[0].request_id != update_id {
    return Err(RequestUpdatePending)
  }
  let rejected = inbound.pending_updates.map(fn(pending) { pending.request_id })
  self.reject_namespace_subscription_updates(stream, inbound, rejected, error)
}

///|
fn Session::reject_namespace_subscription_updates(
  self : Session,
  stream : StreamId,
  inbound : InboundNamespaceSubscription,
  rejected : Array[RequestId],
  error : @protocol.RequestErrorMessage,
) -> Result[Array[SessionAction], SessionError] {
  let response = match @protocol.encode_request_error(error) {
    Ok(value) => value
    Err(value) => return Err(Encoding(value))
  }
  inbound.pending_updates = []
  inbound.core.state = Terminal
  ignore(
    self.update_request_stream_route_lifetime_for_stream(stream, fn(lifetime) {
      lifetime.terminated()
    }),
  )
  self.refresh_request_stream_route(stream)
  let actions : Array[SessionAction] = [
    SendFin(stream, response),
    StopReceiving(stream, 1UL),
  ]
  for ns in inbound.active_namespaces {
    self.emit_notice(
      Namespace(
        PeerNamespaceNoLongerAvailableNotice(
          InboundRequest::new(inbound.request_id, stream),
          ns,
        ),
      ),
    )
  }
  inbound.active_namespaces = []
  for rejected_id in rejected {
    self.emit_notice(
      Namespace(
        PeerNamespaceSubscriptionUpdateRejectedNotice(
          InboundRequestUpdate::new(inbound.request_id, rejected_id, stream),
          error,
        ),
      ),
    )
  }
  self.emit_notice(
    Namespace(
      PeerNamespaceSubscriptionEndedNotice(
        InboundRequest::new(inbound.request_id, stream),
      ),
    ),
  )
  self.release_peer_update_ids(rejected)
  Ok(self.finish_actions(actions))
}

///|
#warnings("-missing_doc")
/// @effects-api
fn Session::reject_namespace_subscription(
  self : Session,
  request : InboundRequest,
  error : @protocol.RequestErrorMessage,
) -> Result[Array[SessionAction], SessionError] {
  let stream = request.stream
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match
    self.validate_inbound_request_route(
      request,
      InboundNamespaceSubscriptionRoute,
    ) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let inbound = match self.requests.inbound_namespace_subscription(stream) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  if !inbound.core.state.is_pending() {
    return Err(UnexpectedMessage)
  }
  let bytes = match @protocol.encode_request_error(error) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  inbound.core.state = Terminal
  self.note_request_local_fin(stream)
  self.emit_notice(
    Namespace(PeerNamespaceSubscriptionRejectedNotice(request, error)),
  )
  Ok(self.finish_actions([SendFin(stream, bytes)]))
}
