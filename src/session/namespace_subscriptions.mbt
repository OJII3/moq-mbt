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
  match self.router.owner(stream) {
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
  if self.request_stream_exists(stream) {
    return Err(UnexpectedPeerMessage)
  }
  if !self.peer_request_id_valid(message.request_id) {
    return Err(InvalidRequestId)
  }
  let request_id = RequestId(message.request_id)
  if self.peer_request_id_seen(request_id) {
    return Err(DuplicateRequestId)
  }
  self.router.map_peer_request(request_id, stream)
  let token = InboundRequest::new(request_id, stream)
  let parameters = match self.resolve_inbound_auth_tokens(message.parameters) {
    Ok(value) => value
    Err(Close(error)) => return Err(error)
    Err(Reject(code)) => {
      let error = auth_token_request_error(code)
      let bytes = match @protocol.encode_request_error(error) {
        Ok(value) => value
        Err(error) => return Err(Encoding(error))
      }
      self.emit_notice(
        Namespace(PeerNamespaceSubscriptionRejectedNotice(token, error)),
      )
      return Ok([SendFin(stream, bytes)])
    }
  }
  if message.track_namespace.is_reserved() ||
    @protocol.parameters_reference_reserved_namespace(parameters) {
    let error = @protocol.RequestErrorMessage::does_not_exist()
    let bytes = match @protocol.encode_request_error(error) {
      Ok(value) => value
      Err(error) => return Err(Encoding(error))
    }
    self.emit_notice(
      Namespace(PeerNamespaceSubscriptionRejectedNotice(token, error)),
    )
    return Ok([SendFin(stream, bytes)])
  }
  let mut overlaps = false
  for (_, existing) in self.requests.namespaces.inbound_namespace_subscriptions {
    if existing.core.state.is_accepted() &&
      namespace_prefixes_overlap(existing.prefix, message.track_namespace) {
      overlaps = true
    }
  }
  if self.control.goaway_sent() || self.control.goaway_received() || overlaps {
    let error = if overlaps {
      @protocol.RequestErrorMessage::prefix_overlap()
    } else {
      @protocol.RequestErrorMessage::going_away()
    }
    let bytes = match @protocol.encode_request_error(error) {
      Ok(value) => value
      Err(value) => return Err(Encoding(value))
    }
    self.emit_notice(
      Namespace(PeerNamespaceSubscriptionRejectedNotice(token, error)),
    )
    return Ok([SendFin(stream, bytes)])
  }
  self.requests.namespaces.inbound_namespace_subscriptions[stream] = {
    request_id,
    prefix: message.track_namespace,
    active_namespaces: [],
    pending_updates: [],
    core: RequestCore::new(self.buffer_counter, Some(stream)),
  }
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
  let request_id = self.allocate_request_id()
  self.requests.namespaces.namespace_subscriptions[request_id] = {
    prefix,
    parameters,
    core: RequestCore::new(self.buffer_counter, None),
    active_namespaces: [],
    pending_update: None,
  }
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
  for (other_id, other) in self.requests.namespaces.namespace_subscriptions {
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
  let update_id = self.allocate_request_id()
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
    (other_stream, other) in self.requests.namespaces.inbound_namespace_subscriptions {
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
  for (_, publication) in self.requests.namespaces.namespace_requests {
    if publication.locally_initiated &&
      publication.core.state.is_accepted() &&
      namespace_has_prefix(publication.track_namespace, inbound.prefix) {
      append_unique_namespace(known, publication.track_namespace)
    }
  }
  for ns in self.requests.namespaces.application_namespaces {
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
    append_unique_namespace(self.requests.namespaces.application_namespaces, ns)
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
    (other_stream, other) in self.requests.namespaces.inbound_namespace_subscriptions {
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
  for (_, publication) in self.requests.namespaces.namespace_requests {
    if publication.locally_initiated &&
      publication.core.state.is_accepted() &&
      namespace_has_prefix(publication.track_namespace, pending.prefix) {
      append_unique_namespace(known, publication.track_namespace)
    }
  }
  for ns in self.requests.namespaces.application_namespaces {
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

///|
/// @effects-api
fn Session::publish_application_namespace(
  self : Session,
  ns : @protocol.TrackNamespace,
) -> Result[Array[SessionAction], SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if ns.is_reserved() {
    return Err(ReservedNamespace)
  }
  match self.broadcast_namespace_available(ns) {
    Ok(actions) => {
      append_unique_namespace(
        self.requests.namespaces.application_namespaces,
        ns,
      )
      Ok(self.finish_actions(actions))
    }
    Err(error) => Err(error)
  }
}

///|
/// @effects-api
fn Session::withdraw_application_namespace(
  self : Session,
  ns : @protocol.TrackNamespace,
) -> Result[Array[SessionAction], SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match self.plan_broadcast_namespace_done(ns) {
    Ok(plans) => {
      remove_namespace(self.requests.namespaces.application_namespaces, ns)
      let actions : Array[SessionAction] = []
      self.commit_broadcast_namespace_done(ns, plans, actions)
      Ok(self.finish_actions(actions))
    }
    Err(error) => Err(error)
  }
}

///|
fn append_unique_namespace(
  namespaces : Array[@protocol.TrackNamespace],
  ns : @protocol.TrackNamespace,
) -> Unit {
  if !namespaces.contains(ns) {
    namespaces.push(ns)
  }
}

///|
fn remove_namespace(
  namespaces : Array[@protocol.TrackNamespace],
  ns : @protocol.TrackNamespace,
) -> Unit {
  if namespaces.search(ns) is Some(value) {
    ignore(namespaces.remove(value))
  }
}

///|
fn plan_namespace_available(
  prefix : @protocol.TrackNamespace,
  active : Array[@protocol.TrackNamespace],
  planned : Array[(@protocol.TrackNamespace, Bytes)],
  limit : UInt64,
  ns : @protocol.TrackNamespace,
) -> Result[Unit, SessionError] {
  if !namespace_has_prefix(ns, prefix) {
    return Ok(())
  }
  if active.contains(ns) {
    return Ok(())
  }
  for (existing, _) in planned {
    if existing == ns {
      return Ok(())
    }
  }
  if limit > 0UL && (active.length() + planned.length()).to_uint64() >= limit {
    return Err(BufferLimitExceeded)
  }
  let suffix = @protocol.TrackNamespace::{
    fields: ns.fields[prefix.fields.length():].to_owned(),
  }
  match @protocol.encode_namespace({ track_namespace: suffix, }) {
    Ok(bytes) => {
      planned.push((ns, bytes))
      Ok(())
    }
    Err(error) => Err(Encoding(error))
  }
}

///|
fn Session::commit_namespace_available(
  self : Session,
  stream : StreamId,
  planned : Array[(@protocol.TrackNamespace, Bytes)],
  actions : Array[SessionAction],
) -> Unit {
  let inbound = match self.requests.inbound_namespace_subscription(stream) {
    Some(value) => value
    None => return
  }
  let request_id = inbound.request_id
  for (ns, bytes) in planned {
    inbound.active_namespaces.push(ns)
    self.emit_notice(
      Namespace(
        PeerNamespaceDiscoveredNotice(
          InboundRequest::new(request_id, stream),
          ns,
        ),
      ),
    )
    actions.push(SendChunk(stream, bytes))
  }
}

///|
fn Session::plan_broadcast_namespace_available(
  self : Session,
  ns : @protocol.TrackNamespace,
) -> Result[
  Array[(StreamId, Array[(@protocol.TrackNamespace, Bytes)])],
  SessionError,
] {
  let plans : Array[(StreamId, Array[(@protocol.TrackNamespace, Bytes)])] = []
  for
    (stream, inbound) in self.requests.namespaces.inbound_namespace_subscriptions {
    if !inbound.core.state.is_accepted() {
      continue
    }
    let planned : Array[(@protocol.TrackNamespace, Bytes)] = []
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
    if !planned.is_empty() {
      plans.push((stream, planned))
    }
  }
  Ok(plans)
}

///|
fn Session::commit_broadcast_namespace_available(
  self : Session,
  plans : Array[(StreamId, Array[(@protocol.TrackNamespace, Bytes)])],
  actions : Array[SessionAction],
) -> Unit {
  for (stream, planned) in plans {
    self.commit_namespace_available(stream, planned, actions)
  }
}

///|
fn Session::broadcast_namespace_available(
  self : Session,
  ns : @protocol.TrackNamespace,
) -> Result[Array[SessionAction], SessionError] {
  let plans = match self.plan_broadcast_namespace_available(ns) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  let actions : Array[SessionAction] = []
  self.commit_broadcast_namespace_available(plans, actions)
  Ok(actions)
}

///|
fn Session::plan_broadcast_namespace_done(
  self : Session,
  ns : @protocol.TrackNamespace,
) -> Result[Array[(StreamId, Bytes)], SessionError] {
  let plans : Array[(StreamId, Bytes)] = []
  for
    (stream, inbound) in self.requests.namespaces.inbound_namespace_subscriptions {
    if !inbound.active_namespaces.contains(ns) {
      continue
    }
    let suffix = @protocol.TrackNamespace::{
      fields: ns.fields[inbound.prefix.fields.length():].to_owned(),
    }
    match @protocol.encode_namespace_done({ track_namespace: suffix, }) {
      Ok(bytes) => plans.push((stream, bytes))
      Err(error) => return Err(Encoding(error))
    }
  }
  Ok(plans)
}

///|
fn Session::commit_broadcast_namespace_done(
  self : Session,
  ns : @protocol.TrackNamespace,
  plans : Array[(StreamId, Bytes)],
  actions : Array[SessionAction],
) -> Unit {
  for (stream, bytes) in plans {
    let inbound = match self.requests.inbound_namespace_subscription(stream) {
      Some(value) => value
      None => continue
    }
    match inbound.active_namespaces.search(ns) {
      Some(index) => ignore(inbound.active_namespaces.remove(index))
      None => ()
    }
    let request_id = inbound.request_id
    self.emit_notice(
      Namespace(
        PeerNamespaceNoLongerAvailableNotice(
          InboundRequest::new(request_id, stream),
          ns,
        ),
      ),
    )
    actions.push(SendChunk(stream, bytes))
  }
}

///|
fn Session::broadcast_namespace_done(
  self : Session,
  ns : @protocol.TrackNamespace,
) -> Result[Array[SessionAction], SessionError] {
  let plans = match self.plan_broadcast_namespace_done(ns) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  let actions : Array[SessionAction] = []
  self.commit_broadcast_namespace_done(ns, plans, actions)
  Ok(actions)
}

///|
fn Session::receive_namespace_subscription_response(
  self : Session,
  request_id : RequestId,
  stream : StreamId,
  bytes : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  let request = match self.requests.namespace_subscription(request_id) {
    Some(value) => value
    None => return Ok([])
  }
  if request.core.lifetime.cancelled || request.core.lifetime.peer_send_closed {
    return Ok([])
  }
  if buffer_limit_exceeded(
      request.core.response_buffer.length(),
      bytes.length(),
      self.config.request_stream_buffer_limit,
    ) {
    return Err(BufferLimitExceeded)
  }
  match self.ensure_session_buffer_budget(bytes.length()) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  request.core.response_buffer.append(bytes)
  match
    self.ensure_clock_for_buffered_frames(stream, request.core.response_buffer) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let actions : Array[SessionAction] = []
  while true {
    let context = if request.core.state.is_accepted() &&
      request.pending_update is Some(_) {
      @protocol.RequestStreamFor(RequestUpdate)
    } else if request.core.state.is_accepted() {
      RequestStream
    } else {
      RequestStreamFor(Namespace)
    }
    match
      self.decode_next_session_frame(request.core.response_buffer, context) {
      Err(error) => return Err(error)
      Ok(Incomplete(_)) => return Ok(actions)
      Ok(Invalid(error)) => return Err(Decode(error))
      Ok(Complete(message, _)) => {
        if control_message_acknowledges_auth_tokens(message) {
          self.acknowledge_outbound_auth_tokens(stream)
        }
        let remainder = request.core.response_buffer.take_remainder()
        let frame_actions = match (request.core.state, message) {
          (Pending, RequestOk(_)) => {
            request.core.state = Accepted
            self.emit_notice(
              Namespace(
                LocalNamespaceSubscriptionEstablishedNotice(request_id, stream),
              ),
            )
            []
          }
          (Pending, RequestError(error)) => {
            request.core.state = Terminal
            ignore(
              self.update_request_stream_route_lifetime_for_stream(stream, fn(
                lifetime,
              ) {
                lifetime.with_local_send_closed()
              }),
            )
            self.emit_notice(
              Namespace(
                LocalNamespaceSubscriptionRejectedNotice(
                  request_id, stream, error,
                ),
              ),
            )
            [SendFin(stream, b"")]
          }
          (Accepted, RequestOk(response)) if request.pending_update
            is Some(pending) => {
            request.pending_update = None
            request.prefix = pending.prefix
            self.emit_notice(
              Namespace(
                LocalNamespaceSubscriptionUpdateAcceptedNotice(
                  request_id,
                  pending.request_id,
                  response,
                ),
              ),
            )
            for ns in request.active_namespaces {
              self.emit_notice(
                Namespace(LocalNamespaceNoLongerAvailableNotice(request_id, ns)),
              )
            }
            request.active_namespaces = []
            []
          }
          (Accepted, RequestError(error)) if request.pending_update
            is Some(pending) => {
            request.pending_update = None
            let actions = self.end_namespace_subscription(
              stream,
              request_id,
              Cancel(1UL),
            )
            self.emit_notice(
              Namespace(
                LocalNamespaceSubscriptionUpdateRejectedNotice(
                  request_id,
                  pending.request_id,
                  error,
                ),
              ),
            )
            actions
          }
          (Accepted, Namespace(suffix)) => {
            let ns = match
              namespace_join(request.prefix, suffix.track_namespace) {
              Ok(value) => value
              Err(_) => return Err(UnexpectedPeerMessage)
            }
            if ns.is_reserved() {
              []
            } else if request.active_namespaces.contains(ns) {
              []
            } else {
              if self.config.max_active_namespaces > 0UL &&
                request.active_namespaces.length().to_uint64() >=
                self.config.max_active_namespaces {
                return Err(BufferLimitExceeded)
              }
              request.active_namespaces.push(ns)
              self.emit_notice(
                Namespace(LocalNamespaceDiscoveredNotice(request_id, ns)),
              )
              []
            }
          }
          (Accepted, NamespaceDone(suffix)) => {
            let ns = match
              namespace_join(request.prefix, suffix.track_namespace) {
              Ok(value) => value
              Err(_) => return Err(UnexpectedPeerMessage)
            }
            if ns.is_reserved() {
              []
            } else {
              guard request.active_namespaces.search(ns) is Some(index) else {
                return Err(UnexpectedPeerMessage)
              }
              ignore(request.active_namespaces.remove(index))
              self.emit_notice(
                Namespace(LocalNamespaceNoLongerAvailableNotice(request_id, ns)),
              )
              []
            }
          }
          (_, GoAway(goaway)) =>
            match self.receive_request_goaway(stream, goaway) {
              Ok(actions) => actions
              Err(error) => return Err(error)
            }
          _ => return Err(UnexpectedPeerMessage)
        }
        actions.append(frame_actions)
        if self.lifecycle.is_closed() {
          return Ok(actions)
        }
        if remainder.is_empty() {
          return Ok(actions)
        }
        if request.core.lifetime.cancelled ||
          request.core.lifetime.peer_send_closed {
          return Ok(actions)
        }
        if buffer_limit_exceeded(
            0,
            remainder.length(),
            self.config.request_stream_buffer_limit,
          ) {
          return Err(BufferLimitExceeded)
        }
        request.core.response_buffer.replace_with(remainder)
      }
    }
  }
  return Ok(actions)
}

///|
fn Session::end_namespace_subscription(
  self : Session,
  stream : StreamId,
  request_id : RequestId,
  event : @moq_lifecycle.RequestLifetimeEvent,
) -> Array[SessionAction] {
  let request = match self.requests.namespace_subscription(request_id) {
    Some(value) => value
    None => return []
  }
  let update = match
    self.transition_request_stream_route_lifetime(stream, event, true) {
    Some(value) => value
    None => return []
  }
  self.refresh_request_stream_route(stream)
  let effects = update.actions
  let fin_end = match event {
    PeerFin if !request.core.lifetime.end_notified => {
      ignore(
        self.update_request_stream_route_lifetime_for_stream(stream, fn(
          lifetime,
        ) {
          lifetime.with_end_notified()
        }),
      )
      true
    }
    _ => false
  }
  if !effects.abort_send &&
    !effects.stop_receiving &&
    !effects.notify_end &&
    !fin_end {
    return []
  }
  request.core.response_buffer.clear()
  request.pending_update = None
  request.core.state = Terminal
  let actions : Array[SessionAction] = []
  let code = request.core.lifetime.cancel_error_code.unwrap_or(0UL)
  if effects.abort_send {
    actions.push(AbortSend(stream, code))
  }
  if effects.stop_receiving {
    actions.push(StopReceiving(stream, code))
  }
  if fin_end && !request.core.lifetime.local_send_closed {
    ignore(
      self.update_request_stream_route_lifetime_for_stream(stream, fn(
        lifetime,
      ) {
        lifetime.with_local_send_closed()
      }),
    )
    self.refresh_request_stream_route(stream)
    actions.push(SendFin(stream, b""))
  }
  if effects.notify_end || fin_end {
    for ns in request.active_namespaces {
      self.emit_notice(
        Namespace(LocalNamespaceNoLongerAvailableNotice(request_id, ns)),
      )
    }
    request.active_namespaces = []
    self.emit_notice(
      Namespace(LocalNamespaceSubscriptionEndedNotice(request_id, stream)),
    )
  }
  actions
}

///|
fn Session::cancel_namespace_subscription(
  self : Session,
  request_id : RequestId,
) -> Result[Array[SessionAction], SessionError] {
  let request = match self.requests.namespace_subscription(request_id) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  if request.core.lifetime.cancelled {
    return Ok([])
  }
  request.core.lifetime = request.core.lifetime.terminated()
  request.core.state = Terminal
  request.core.response_buffer.clear()
  request.pending_update = None
  let actions : Array[SessionAction] = []
  match request.core.stream {
    Some(stream) => {
      self.release_outbound_auth_tokens_on_stream(stream)
      actions.push(SendFin(stream, b""))
      actions.push(StopReceiving(stream, 1UL))
      self.refresh_request_stream_route(stream)
      for ns in request.active_namespaces {
        self.emit_notice(
          Namespace(LocalNamespaceNoLongerAvailableNotice(request_id, ns)),
        )
      }
      request.active_namespaces = []
      self.emit_notice(
        Namespace(LocalNamespaceSubscriptionEndedNotice(request_id, stream)),
      )
    }
    None => ()
  }
  Ok(self.finish_actions(actions))
}

///|
fn Session::end_inbound_namespace_subscription(
  self : Session,
  stream : StreamId,
  event : @moq_lifecycle.RequestLifetimeEvent,
) -> Array[SessionAction] {
  let inbound = match self.requests.inbound_namespace_subscription(stream) {
    Some(value) => value
    None => return []
  }
  let update = match
    self.transition_request_stream_route_lifetime(stream, event, true) {
    Some(value) => value
    None => return []
  }
  self.refresh_request_stream_route(stream)
  let effects = update.actions
  let fin_end = match event {
    PeerFin if !inbound.core.lifetime.end_notified => {
      ignore(
        self.update_request_stream_route_lifetime_for_stream(stream, fn(
          lifetime,
        ) {
          lifetime.with_end_notified()
        }),
      )
      true
    }
    _ => false
  }
  if !effects.abort_send &&
    !effects.stop_receiving &&
    !effects.notify_end &&
    !fin_end {
    return []
  }
  inbound.core.state = Terminal
  let pending_ids = inbound.pending_updates.map(fn(pending) {
    pending.request_id
  })
  inbound.pending_updates = []
  self.release_peer_update_ids(pending_ids)
  let actions : Array[SessionAction] = []
  let code = inbound.core.lifetime.cancel_error_code.unwrap_or(0UL)
  if effects.abort_send {
    actions.push(AbortSend(stream, code))
  }
  if effects.stop_receiving {
    actions.push(StopReceiving(stream, code))
  }
  if fin_end && !inbound.core.lifetime.local_send_closed {
    ignore(
      self.update_request_stream_route_lifetime_for_stream(stream, fn(
        lifetime,
      ) {
        lifetime.with_local_send_closed()
      }),
    )
    self.refresh_request_stream_route(stream)
    actions.push(SendFin(stream, b""))
  }
  if effects.notify_end || fin_end {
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
    self.emit_notice(
      Namespace(
        PeerNamespaceSubscriptionEndedNotice(
          InboundRequest::new(inbound.request_id, stream),
        ),
      ),
    )
  }
  actions
}

///|
fn Session::finish_local_namespace_subscription_stream(
  self : Session,
  stream : StreamId,
  request_id : RequestId,
) -> Result[Array[SessionAction], SessionError] {
  let request = match self.requests.namespace_subscription(request_id) {
    Some(value) => value
    None => return Ok([])
  }
  if request.core.state.is_terminal() {
    guard self.advance_request_stream_route_lifetime(stream, PeerFin, true)
      is Some(_) else {
      return Ok([])
    }
    return Ok([])
  }
  if !request.core.state.is_accepted() {
    return Err(UnexpectedPeerMessage)
  }
  Ok(self.end_namespace_subscription(stream, request_id, PeerFin))
}
