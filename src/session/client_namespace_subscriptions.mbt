///|
priv struct NamespaceSubscription {
  mut prefix : @protocol.TrackNamespace
  mut stream : Int64?
  mut response_buffer : Bytes
  mut state : RequestPhase
  mut active_namespaces : Array[@protocol.TrackNamespace]
  mut pending_update : PendingNamespaceSubscriptionUpdate?
  mut lifetime : @lifecycle.RequestLifetime
}

///|
priv struct InboundNamespaceSubscription {
  request_id : UInt64
  mut prefix : @protocol.TrackNamespace
  mut active_namespaces : Array[@protocol.TrackNamespace]
  mut pending_updates : Array[PendingNamespaceSubscriptionUpdate]
  mut state : RequestPhase
  mut lifetime : @lifecycle.RequestLifetime
}

///|
priv struct PendingNamespaceSubscriptionUpdate {
  request_id : UInt64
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
) -> Result[@protocol.TrackNamespace, @protocol.CodecError] {
  @protocol.join_track_namespace(prefix, suffix)
}

///|
fn namespace_parameter_prefix(
  parameters : Array[@protocol.MessageParameter],
) -> Result[@protocol.TrackNamespace, ClientSessionError] {
  let mut prefix : @protocol.TrackNamespace? = None
  for parameter in parameters {
    if parameter.kind != 0x34UL {
      return Err(UnexpectedMessage)
    }
    match parameter.value {
      NamespacePrefix(value) if prefix is None => prefix = Some(value)
      _ => return Err(UnexpectedMessage)
    }
  }
  match prefix {
    Some(value) => Ok(value)
    None => Err(UnexpectedMessage)
  }
}

///|
fn ClientSession::receive_peer_namespace_subscription_update(
  self : ClientSession,
  stream : Int64,
  update : @protocol.RequestUpdateMessage,
) -> Result[Array[SessionAction], ClientSessionError] {
  guard self.request_stream_routes.get(stream)
    is Some(InboundNamespaceSubscription(_)) else {
    return Err(UnknownStream)
  }
  let inbound = self.inbound_namespace_subscriptions.get(stream).unwrap()
  if (update.request_id & 1UL) != 1UL {
    return Err(InvalidRequestId)
  }
  if self.peer_request_ids.get(update.request_id) is Some(_) {
    return Err(DuplicateRequestId)
  }
  if !inbound.state.is_accepted() {
    return Err(SubscriptionNotAccepted)
  }
  let prefix = match namespace_parameter_prefix(update.parameters) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  self.peer_request_ids[update.request_id] = stream
  inbound.pending_updates.push({ request_id: update.request_id, prefix, })
  let token = InboundRequestUpdate::new(
    RequestId(inbound.request_id),
    RequestId(update.request_id),
    StreamId(stream),
  )
  if self.control_goaway_sent {
    let error = @protocol.RequestErrorMessage::{
      code: request_error_going_away,
      retry_interval: 0UL,
      reason: b"",
      redirect: b"",
    }
    return self.reject_namespace_subscription_update(token, error)
  }
  self.emit_notice(PeerNamespaceSubscriptionUpdateRequested(token, prefix))
  Ok([])
}

///|
fn ClientSession::receive_peer_namespace_subscription(
  self : ClientSession,
  stream : Int64,
  message : @protocol.NamespaceRequestMessage,
) -> Result[Array[SessionAction], ClientSessionError] {
  if self.request_stream_exists(stream) {
    return Err(UnexpectedMessage)
  }
  if (message.request_id & 1UL) != 1UL {
    return Err(InvalidRequestId)
  }
  if self.peer_request_ids.get(message.request_id) is Some(_) {
    return Err(DuplicateRequestId)
  }
  self.peer_request_ids[message.request_id] = stream
  let token = InboundRequest::new(
    RequestId(message.request_id),
    StreamId(stream),
  )
  let mut overlaps = false
  for (_, existing) in self.inbound_namespace_subscriptions {
    if existing.state.is_accepted() &&
      namespace_prefixes_overlap(existing.prefix, message.track_namespace) {
      overlaps = true
    }
  }
  if self.control_goaway_sent || overlaps {
    let error = @protocol.RequestErrorMessage::{
      code: if overlaps {
        0x30UL
      } else {
        request_error_going_away
      },
      retry_interval: 0UL,
      reason: b"",
      redirect: b"",
    }
    let bytes = match @protocol.encode_request_error(error) {
      Ok(value) => value
      Err(value) => return Err(Encoding(value))
    }
    if overlaps {
      self.emit_notice(PeerNamespaceSubscriptionRejected(token, error))
    }
    return Ok([SendFin(stream, bytes)])
  }
  self.inbound_namespace_subscriptions[stream] = {
    request_id: message.request_id,
    prefix: message.track_namespace,
    active_namespaces: [],
    pending_updates: [],
    state: Pending,
    lifetime: @lifecycle.RequestLifetime::new(),
  }
  self.set_request_stream_owner(
    stream,
    InboundNamespaceSubscription(message.request_id),
  )
  self.emit_notice(
    PeerNamespaceSubscriptionRequested(token, message.track_namespace),
  )
  Ok([])
}

///|
/// Request ns discovery on a new bidirectional stream.
pub fn ClientSession::subscribe_namespace(
  self : ClientSession,
  prefix : @protocol.TrackNamespace,
) -> Result[(RequestId, Array[SessionAction]), ClientSessionError] {
  match self.ensure_new_request_allowed() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if !self.ready {
    return Err(HandshakeNotComplete)
  }
  let request_id = self.allocate_request_id()
  self.namespace_subscriptions[request_id] = {
    prefix,
    stream: None,
    response_buffer: b"",
    state: Pending,
    active_namespaces: [],
    pending_update: None,
    lifetime: @lifecycle.RequestLifetime::new(),
  }
  Ok(
    (
      RequestId(request_id),
      self.finish_actions([
        OpenStream(Bidirectional, Request(RequestId(request_id))),
      ]),
    ),
  )
}

///|
/// Update the prefix of an established SUBSCRIBE_NAMESPACE request.
pub fn ClientSession::update_namespace_subscription(
  self : ClientSession,
  request_id : RequestId,
  prefix : @protocol.TrackNamespace,
) -> Result[(RequestId, Array[SessionAction]), ClientSessionError] {
  let request_id = request_id.to_uint64()
  match self.ensure_new_request_allowed() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  guard self.namespace_subscriptions.get(request_id) is Some(request) else {
    return Err(UnknownRequest)
  }
  if !request.state.is_accepted() ||
    request.lifetime.local_send_closed ||
    request.lifetime.cancelled ||
    request.lifetime.peer_send_closed {
    return Err(SubscriptionNotAccepted)
  }
  if request.pending_update is Some(_) {
    return Err(RequestUpdatePending)
  }
  for (other_id, other) in self.namespace_subscriptions {
    if other_id != request_id &&
      other.state.is_accepted() &&
      !other.lifetime.cancelled &&
      !other.lifetime.peer_send_closed &&
      namespace_prefixes_overlap(other.prefix, prefix) {
      return Err(PrefixOverlap)
    }
  }
  guard request.stream is Some(stream) else {
    return Err(SubscriptionNotAccepted)
  }
  let parameters : Array[@protocol.MessageParameter] = [
    { kind: 0x34UL, value: NamespacePrefix(prefix), },
  ]
  let update_id = self.allocate_request_id()
  let bytes = match
    @protocol.encode_request_update({ request_id: update_id, parameters, }) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  request.pending_update = Some({ request_id: update_id, prefix, })
  Ok((RequestId(update_id), self.finish_actions([SendChunk(stream, bytes)])))
}

///|
/// Accept a peer ns subscription and provide application-owned names.
/// Names already advertised through PUBLISH_NAMESPACE are included automatically.
pub fn ClientSession::accept_namespace_subscription(
  self : ClientSession,
  request : InboundRequest,
  application_namespaces : Array[@protocol.TrackNamespace],
) -> Result[Array[SessionAction], ClientSessionError] {
  let stream = request.stream.to_int64()
  let request_id = request.request_id.to_uint64()
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let route_id = match self.request_stream_routes.get(stream) {
    Some(InboundNamespaceSubscription(request_id)) => request_id
    _ => return Err(UnknownStream)
  }
  if route_id != request_id {
    return Err(UnknownRequest)
  }
  let inbound = self.inbound_namespace_subscriptions.get(stream).unwrap()
  if !inbound.state.is_pending() {
    return Err(UnexpectedMessage)
  }
  for (other_stream, other) in self.inbound_namespace_subscriptions {
    if other_stream != stream &&
      other.state.is_accepted() &&
      namespace_prefixes_overlap(other.prefix, inbound.prefix) {
      let error = @protocol.RequestErrorMessage::{
        code: 0x30UL,
        retry_interval: 0UL,
        reason: b"",
        redirect: b"",
      }
      let response = match @protocol.encode_request_error(error) {
        Ok(value) => value
        Err(value) => return Err(Encoding(value))
      }
      inbound.state = Terminal
      self.note_request_local_fin(stream)
      self.emit_notice(PeerNamespaceSubscriptionRejected(request, error))
      return Ok(self.finish_actions([SendFin(stream, response)]))
    }
  }
  let bytes = match
    @protocol.encode_request_ok_for(
      { parameters: [], properties: b"", },
      Namespace,
    ) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  let notice_start = self.notices.length()
  inbound.state = Accepted
  for ns in application_namespaces {
    append_unique_namespace(self.application_namespaces, ns)
  }
  self.emit_notice(PeerNamespaceSubscriptionAccepted(request))
  let actions : Array[SessionAction] = [SendChunk(stream, bytes)]
  let known : Array[@protocol.TrackNamespace] = []
  for (_, publication) in self.namespace_requests {
    if publication.locally_initiated &&
      publication.state.is_accepted() &&
      namespace_has_prefix(publication.track_namespace, inbound.prefix) {
      append_unique_namespace(known, publication.track_namespace)
    }
  }
  for ns in self.application_namespaces {
    if namespace_has_prefix(ns, inbound.prefix) {
      append_unique_namespace(known, ns)
    }
  }
  for ns in known {
    match self.send_namespace_available(stream, ns) {
      Ok(message_actions) => actions.append(message_actions)
      Err(error) => {
        self.rollback_notices(notice_start)
        return Err(error)
      }
    }
  }
  Ok(self.finish_actions(actions))
}

///|
/// Accept the next peer prefix update on an active namespace subscription.
pub fn ClientSession::accept_namespace_subscription_update(
  self : ClientSession,
  update : InboundRequestUpdate,
  response_message : @protocol.RequestOkMessage,
) -> Result[Array[SessionAction], ClientSessionError] {
  let stream = update.stream.to_int64()
  let update_id = update.update_id.to_uint64()
  let request_id = update.request_id.to_uint64()
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let route_id = match self.request_stream_routes.get(stream) {
    Some(InboundNamespaceSubscription(request_id)) => request_id
    _ => return Err(UnknownStream)
  }
  if route_id != request_id {
    return Err(UnknownRequest)
  }
  let inbound = self.inbound_namespace_subscriptions.get(stream).unwrap()
  if !inbound.state.is_accepted() ||
    inbound.pending_updates.is_empty() ||
    inbound.pending_updates[0].request_id != update_id {
    return Err(RequestUpdatePending)
  }
  let pending = inbound.pending_updates[0]
  for (other_stream, other) in self.inbound_namespace_subscriptions {
    if other_stream != stream &&
      other.state.is_accepted() &&
      namespace_prefixes_overlap(other.prefix, pending.prefix) {
      return self.reject_namespace_subscription_update(update, {
        code: 0x30UL,
        retry_interval: 0UL,
        reason: b"",
        redirect: b"",
      })
    }
  }
  let response = match
    @protocol.encode_request_ok_for(response_message, RequestUpdate) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  let notice_start = self.notices.length()
  ignore(inbound.pending_updates.remove(0))
  inbound.prefix = pending.prefix
  self.emit_notice(
    PeerNamespaceSubscriptionUpdateAccepted(update, response_message),
  )
  for ns in inbound.active_namespaces {
    self.emit_notice(
      PeerNamespaceNoLongerAvailable(
        InboundRequest::new(RequestId(inbound.request_id), StreamId(stream)),
        ns,
      ),
    )
  }
  inbound.active_namespaces = []
  let actions : Array[SessionAction] = [SendChunk(stream, response)]
  let known : Array[@protocol.TrackNamespace] = []
  for (_, publication) in self.namespace_requests {
    if publication.locally_initiated &&
      publication.state.is_accepted() &&
      namespace_has_prefix(publication.track_namespace, inbound.prefix) {
      append_unique_namespace(known, publication.track_namespace)
    }
  }
  for ns in self.application_namespaces {
    if namespace_has_prefix(ns, inbound.prefix) {
      append_unique_namespace(known, ns)
    }
  }
  for ns in known {
    match self.send_namespace_available(stream, ns) {
      Ok(values) => actions.append(values)
      Err(error) => {
        self.rollback_notices(notice_start)
        return Err(error)
      }
    }
  }
  Ok(self.finish_actions(actions))
}

///|
/// Reject a peer prefix update and terminate the namespace subscription.
pub fn ClientSession::reject_namespace_subscription_update(
  self : ClientSession,
  update : InboundRequestUpdate,
  error : @protocol.RequestErrorMessage,
) -> Result[Array[SessionAction], ClientSessionError] {
  let stream = update.stream.to_int64()
  let update_id = update.update_id.to_uint64()
  let request_id = update.request_id.to_uint64()
  match self.ensure_open() {
    Ok(_) => ()
    Err(value) => return Err(value)
  }
  let route_id = match self.request_stream_routes.get(stream) {
    Some(InboundNamespaceSubscription(request_id)) => request_id
    _ => return Err(UnknownStream)
  }
  if route_id != request_id {
    return Err(UnknownRequest)
  }
  let inbound = self.inbound_namespace_subscriptions.get(stream).unwrap()
  if !inbound.state.is_accepted() ||
    inbound.pending_updates.is_empty() ||
    inbound.pending_updates[0].request_id != update_id {
    return Err(RequestUpdatePending)
  }
  let response = match @protocol.encode_request_error(error) {
    Ok(value) => value
    Err(value) => return Err(Encoding(value))
  }
  let rejected = inbound.pending_updates.map(fn(pending) { pending.request_id })
  inbound.pending_updates = []
  inbound.state = Terminal
  inbound.lifetime = inbound.lifetime.terminated()
  let actions : Array[SessionAction] = [
    SendFin(stream, response),
    StopReceiving(stream, 1UL),
  ]
  for ns in inbound.active_namespaces {
    self.emit_notice(
      PeerNamespaceNoLongerAvailable(
        InboundRequest::new(RequestId(inbound.request_id), StreamId(stream)),
        ns,
      ),
    )
  }
  inbound.active_namespaces = []
  for rejected_id in rejected {
    self.emit_notice(
      PeerNamespaceSubscriptionUpdateRejected(
        InboundRequestUpdate::new(
          RequestId(inbound.request_id),
          RequestId(rejected_id),
          StreamId(stream),
        ),
        error,
      ),
    )
  }
  self.emit_notice(
    PeerNamespaceSubscriptionEnded(
      InboundRequest::new(RequestId(inbound.request_id), StreamId(stream)),
    ),
  )
  Ok(self.finish_actions(actions))
}

///|
/// Reject a peer ns subscription.
pub fn ClientSession::reject_namespace_subscription(
  self : ClientSession,
  request : InboundRequest,
  error : @protocol.RequestErrorMessage,
) -> Result[Array[SessionAction], ClientSessionError] {
  let stream = request.stream.to_int64()
  let request_id = request.request_id.to_uint64()
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let route_id = match self.request_stream_routes.get(stream) {
    Some(InboundNamespaceSubscription(request_id)) => request_id
    _ => return Err(UnknownStream)
  }
  if route_id != request_id {
    return Err(UnknownRequest)
  }
  let inbound = self.inbound_namespace_subscriptions.get(stream).unwrap()
  if !inbound.state.is_pending() {
    return Err(UnexpectedMessage)
  }
  let bytes = match @protocol.encode_request_error(error) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  inbound.state = Terminal
  self.note_request_local_fin(stream)
  self.emit_notice(PeerNamespaceSubscriptionRejected(request, error))
  Ok(self.finish_actions([SendFin(stream, bytes)]))
}

///|
/// Tell active peer subscriptions that an application-owned ns is available.
pub fn ClientSession::publish_application_namespace(
  self : ClientSession,
  ns : @protocol.TrackNamespace,
) -> Result[Array[SessionAction], ClientSessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  append_unique_namespace(self.application_namespaces, ns)
  match self.broadcast_namespace_available(ns) {
    Ok(actions) => Ok(self.finish_actions(actions))
    Err(error) => Err(error)
  }
}

///|
/// Tell active peer subscriptions that an application-owned ns is withdrawn.
pub fn ClientSession::withdraw_application_namespace(
  self : ClientSession,
  ns : @protocol.TrackNamespace,
) -> Result[Array[SessionAction], ClientSessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  remove_namespace(self.application_namespaces, ns)
  match self.broadcast_namespace_done(ns) {
    Ok(actions) => Ok(self.finish_actions(actions))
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
fn ClientSession::send_namespace_available(
  self : ClientSession,
  stream : Int64,
  ns : @protocol.TrackNamespace,
) -> Result[Array[SessionAction], ClientSessionError] {
  let request_id = self.inbound_namespace_subscriptions.get(stream).unwrap().request_id
  let inbound = self.inbound_namespace_subscriptions.get(stream).unwrap()
  if !inbound.state.is_accepted() || !namespace_has_prefix(ns, inbound.prefix) {
    return Ok([])
  }
  if inbound.active_namespaces.contains(ns) {
    return Ok([])
  }
  let suffix = @protocol.TrackNamespace::{
    fields: ns.fields[inbound.prefix.fields.length():].to_owned(),
  }
  let bytes = match @protocol.encode_namespace({ track_namespace: suffix, }) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  inbound.active_namespaces.push(ns)
  self.emit_notice(
    PeerNamespaceDiscovered(
      InboundRequest::new(RequestId(request_id), StreamId(stream)),
      ns,
    ),
  )
  Ok([SendChunk(stream, bytes)])
}

///|
fn ClientSession::send_namespace_done(
  self : ClientSession,
  stream : Int64,
  ns : @protocol.TrackNamespace,
) -> Result[Array[SessionAction], ClientSessionError] {
  let inbound = self.inbound_namespace_subscriptions.get(stream).unwrap()
  guard inbound.active_namespaces.search(ns) is Some(index) else {
    return Ok([])
  }
  let suffix = @protocol.TrackNamespace::{
    fields: ns.fields[inbound.prefix.fields.length():].to_owned(),
  }
  let bytes = match
    @protocol.encode_namespace_done({ track_namespace: suffix, }) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  ignore(inbound.active_namespaces.remove(index))
  self.emit_notice(
    PeerNamespaceNoLongerAvailable(
      InboundRequest::new(RequestId(inbound.request_id), StreamId(stream)),
      ns,
    ),
  )
  Ok([SendChunk(stream, bytes)])
}

///|
fn ClientSession::broadcast_namespace_available(
  self : ClientSession,
  ns : @protocol.TrackNamespace,
) -> Result[Array[SessionAction], ClientSessionError] {
  let actions : Array[SessionAction] = []
  let notice_start = self.notices.length()
  for (stream, _) in self.inbound_namespace_subscriptions {
    match self.send_namespace_available(stream, ns) {
      Ok(values) => actions.append(values)
      Err(error) => {
        self.rollback_notices(notice_start)
        return Err(error)
      }
    }
  }
  Ok(actions)
}

///|
fn ClientSession::broadcast_namespace_done(
  self : ClientSession,
  ns : @protocol.TrackNamespace,
) -> Result[Array[SessionAction], ClientSessionError] {
  let actions : Array[SessionAction] = []
  let notice_start = self.notices.length()
  for (stream, _) in self.inbound_namespace_subscriptions {
    match self.send_namespace_done(stream, ns) {
      Ok(values) => actions.append(values)
      Err(error) => {
        self.rollback_notices(notice_start)
        return Err(error)
      }
    }
  }
  Ok(actions)
}

///|
fn ClientSession::receive_namespace_subscription_response(
  self : ClientSession,
  request_id : UInt64,
  stream : Int64,
  bytes : Bytes,
) -> Result[Array[SessionAction], ClientSessionError] {
  let request = self.namespace_subscriptions.get(request_id).unwrap()
  if request.lifetime.cancelled || request.lifetime.peer_send_closed {
    return Ok([])
  }
  if bytes.length() > 65546 - request.response_buffer.length() {
    return Err(BufferLimitExceeded)
  }
  request.response_buffer = request.response_buffer + bytes
  let context = if request.state.is_accepted() &&
    request.pending_update is Some(_) {
    @protocol.RequestStreamFor(RequestUpdate)
  } else if request.state.is_accepted() {
    RequestStream
  } else {
    RequestStreamFor(Namespace)
  }
  match
    @protocol.decode_control_with_context(request.response_buffer, context) {
    Incomplete => Ok([])
    Invalid(_) => Err(UnexpectedMessage)
    Complete(message, consumed) => {
      let trailing = request.response_buffer[consumed:].to_owned()
      request.response_buffer = b""
      let actions = match (request.state, message) {
        (Pending, RequestOk(_)) => {
          request.state = Accepted
          self.emit_notice(
            LocalNamespaceSubscriptionEstablished(
              RequestId(request_id),
              StreamId(stream),
            ),
          )
          []
        }
        (Pending, RequestError(error)) => {
          request.state = Terminal
          request.lifetime = request.lifetime.with_local_send_closed()
          self.emit_notice(
            LocalNamespaceSubscriptionRejected(
              RequestId(request_id),
              StreamId(stream),
              error,
            ),
          )
          [SendFin(stream, b"")]
        }
        (Accepted, RequestOk(response)) if request.pending_update
          is Some(pending) => {
          request.pending_update = None
          request.prefix = pending.prefix
          self.emit_notice(
            LocalNamespaceSubscriptionUpdateAccepted(
              RequestId(request_id),
              RequestId(pending.request_id),
              response,
            ),
          )
          for ns in request.active_namespaces {
            self.emit_notice(
              LocalNamespaceNoLongerAvailable(RequestId(request_id), ns),
            )
          }
          request.active_namespaces = []
          []
        }
        (Accepted, RequestError(error)) if request.pending_update
          is Some(pending) => {
          request.pending_update = None
          let actions = self.end_namespace_subscription(stream, Cancel(1UL))
          self.emit_notice(
            LocalNamespaceSubscriptionUpdateRejected(
              RequestId(request_id),
              RequestId(pending.request_id),
              error,
            ),
          )
          actions
        }
        (Accepted, Namespace(suffix)) => {
          let ns = match
            namespace_join(request.prefix, suffix.track_namespace) {
            Ok(value) => value
            Err(_) => return Err(UnexpectedMessage)
          }
          if request.active_namespaces.contains(ns) {
            // A relay can fan out the same namespace from several publishers,
            // so a repeated NAMESPACE is idempotent rather than a violation.
            []
          } else {
            request.active_namespaces.push(ns)
            self.emit_notice(
              LocalNamespaceDiscovered(RequestId(request_id), ns),
            )
            []
          }
        }
        (Accepted, NamespaceDone(suffix)) => {
          let ns = match
            namespace_join(request.prefix, suffix.track_namespace) {
            Ok(value) => value
            Err(_) => return Err(UnexpectedMessage)
          }
          guard request.active_namespaces.search(ns) is Some(index) else {
            return Err(UnexpectedMessage)
          }
          ignore(request.active_namespaces.remove(index))
          self.emit_notice(
            LocalNamespaceNoLongerAvailable(RequestId(request_id), ns),
          )
          []
        }
        (Accepted, GoAway(goaway)) =>
          self.receive_request_goaway(stream, goaway)
        _ => return Err(UnexpectedMessage)
      }
      if self.state == Closed {
        return Ok(actions)
      }
      if trailing.is_empty() {
        Ok(actions)
      } else {
        match
          self.receive_namespace_subscription_response(
            request_id, stream, trailing,
          ) {
          Ok(more) => Ok(actions + more)
          Err(error) => Err(error)
        }
      }
    }
  }
}

///|
fn ClientSession::end_namespace_subscription(
  self : ClientSession,
  stream : Int64,
  event : @lifecycle.RequestLifetimeEvent,
) -> Array[SessionAction] {
  let request_id = match self.request_stream_routes.get(stream) {
    Some(NamespaceSubscriptionResponse(request_id)) => request_id
    _ => return []
  }
  let request = self.namespace_subscriptions.get(request_id).unwrap()
  let update = request.lifetime.transition(event, true)
  request.lifetime = update.state
  let effects = update.actions
  let fin_end = match event {
    PeerFin if !request.lifetime.end_notified => {
      request.lifetime = request.lifetime.with_end_notified()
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
  request.response_buffer = b""
  request.pending_update = None
  request.state = Terminal
  let actions : Array[SessionAction] = []
  let code = request.lifetime.cancel_error_code.unwrap_or(0UL)
  if effects.abort_send {
    actions.push(AbortSend(stream, code))
  }
  if effects.stop_receiving {
    actions.push(StopReceiving(stream, code))
  }
  if fin_end && !request.lifetime.local_send_closed {
    request.lifetime = request.lifetime.with_local_send_closed()
    actions.push(SendFin(stream, b""))
  }
  if effects.notify_end || fin_end {
    for ns in request.active_namespaces {
      self.emit_notice(
        LocalNamespaceNoLongerAvailable(RequestId(request_id), ns),
      )
    }
    request.active_namespaces = []
    self.emit_notice(
      LocalNamespaceSubscriptionEnded(RequestId(request_id), StreamId(stream)),
    )
  }
  actions
}

///|
/// Cancel discovery by closing the request side with FIN. SUBSCRIBE_NAMESPACE
/// uses FIN as cancellation, unlike SUBSCRIBE_TRACKS where FIN only ends updates.
fn ClientSession::cancel_namespace_subscription(
  self : ClientSession,
  request_id : UInt64,
) -> Result[Array[SessionAction], ClientSessionError] {
  let request = self.namespace_subscriptions.get(request_id).unwrap()
  if request.lifetime.cancelled {
    return Ok([])
  }
  request.lifetime = request.lifetime.terminated()
  request.state = Terminal
  request.response_buffer = b""
  request.pending_update = None
  let actions : Array[SessionAction] = []
  match request.stream {
    Some(stream) => {
      actions.push(SendFin(stream, b""))
      actions.push(StopReceiving(stream, 1UL))
      for ns in request.active_namespaces {
        self.emit_notice(
          LocalNamespaceNoLongerAvailable(RequestId(request_id), ns),
        )
      }
      request.active_namespaces = []
      self.emit_notice(
        LocalNamespaceSubscriptionEnded(RequestId(request_id), StreamId(stream)),
      )
    }
    None => ()
  }
  Ok(self.finish_actions(actions))
}

///|
fn ClientSession::end_inbound_namespace_subscription(
  self : ClientSession,
  stream : Int64,
  event : @lifecycle.RequestLifetimeEvent,
) -> Array[SessionAction] {
  guard self.request_stream_routes.get(stream)
    is Some(InboundNamespaceSubscription(_)) else {
    return []
  }
  let inbound = self.inbound_namespace_subscriptions.get(stream).unwrap()
  let update = inbound.lifetime.transition(event, true)
  inbound.lifetime = update.state
  let effects = update.actions
  let fin_end = match event {
    PeerFin if !inbound.lifetime.end_notified => {
      inbound.lifetime = inbound.lifetime.with_end_notified()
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
  inbound.state = Terminal
  inbound.pending_updates = []
  let actions : Array[SessionAction] = []
  let code = inbound.lifetime.cancel_error_code.unwrap_or(0UL)
  if effects.abort_send {
    actions.push(AbortSend(stream, code))
  }
  if effects.stop_receiving {
    actions.push(StopReceiving(stream, code))
  }
  if fin_end && !inbound.lifetime.local_send_closed {
    inbound.lifetime = inbound.lifetime.with_local_send_closed()
    actions.push(SendFin(stream, b""))
  }
  if effects.notify_end || fin_end {
    for ns in inbound.active_namespaces {
      self.emit_notice(
        PeerNamespaceNoLongerAvailable(
          InboundRequest::new(RequestId(inbound.request_id), StreamId(stream)),
          ns,
        ),
      )
    }
    inbound.active_namespaces = []
    self.emit_notice(
      PeerNamespaceSubscriptionEnded(
        InboundRequest::new(RequestId(inbound.request_id), StreamId(stream)),
      ),
    )
  }
  actions
}

///|
fn ClientSession::finish_local_namespace_subscription_stream(
  self : ClientSession,
  stream : Int64,
  request_id : UInt64,
) -> Result[Array[SessionAction], ClientSessionError] {
  let request = self.namespace_subscriptions.get(request_id).unwrap()
  if request.state.is_terminal() {
    request.lifetime = request.lifetime.advance(PeerFin, true)
    return Ok([])
  }
  if !request.state.is_accepted() {
    return Err(UnexpectedMessage)
  }
  Ok(self.end_namespace_subscription(stream, PeerFin))
}
