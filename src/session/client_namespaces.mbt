///|
priv struct NamespaceRequest {
  track_namespace : @protocol.TrackNamespace
  mut parameters : Array[@protocol.MessageParameter]
  locally_initiated : Bool
  mut announced : Bool
  mut stream : Int64?
  mut response_buffer : Bytes
  mut state : RequestPhase
  mut ignore_late_bytes : Bool
  mut lifetime : @lifecycle.RequestLifetime
  mut pending_updates : Array[(UInt64, Array[@protocol.MessageParameter])]
  mut pending_local_update_id : UInt64?
  mut pending_local_update_parameters : Array[@protocol.MessageParameter]
}

///|
fn ClientSession::namespace_request_id_for_stream(
  self : ClientSession,
  stream : Int64,
) -> UInt64? {
  match self.request_stream_routes.get(stream) {
    Some(NamespacePublicationResponse(request_id)) => Some(request_id)
    Some(PeerNamespacePublication(request_id)) => Some(request_id)
    _ => None
  }
}

///|
fn ClientSession::receive_peer_namespace_publication(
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
  if self.control_goaway_sent {
    let error = match
      @protocol.encode_request_error({
        code: request_error_going_away,
        retry_interval: 0UL,
        reason: b"",
        redirect: b"",
      }) {
      Ok(value) => value
      Err(error) => return Err(Encoding(error))
    }
    return Ok([SendFin(stream, error)])
  }
  self.namespace_requests[message.request_id] = {
    track_namespace: message.track_namespace,
    parameters: message.parameters,
    locally_initiated: false,
    announced: true,
    stream: Some(stream),
    response_buffer: b"",
    state: Pending,
    ignore_late_bytes: false,
    lifetime: @lifecycle.RequestLifetime::new(),
    pending_updates: [],
    pending_local_update_id: None,
    pending_local_update_parameters: [],
  }
  self.set_request_stream_owner(
    stream,
    PeerNamespacePublication(message.request_id),
  )
  self.emit_notice(
    PeerNamespacePublicationRequested(
      InboundRequest::new(RequestId(message.request_id), StreamId(stream)),
      message.track_namespace,
      message.parameters,
    ),
  )
  Ok([])
}

///|
fn ClientSession::ignore_late_namespace_peer_request(
  self : ClientSession,
  stream : Int64,
) -> Bool {
  match self.request_stream_routes.get(stream) {
    Some(NamespacePublicationResponse(request_id)) => {
      let request = self.namespace_requests.get(request_id).unwrap()
      request.lifetime.cancelled ||
      request.lifetime.peer_send_closed ||
      request.state.is_terminal()
    }
    Some(PeerNamespacePublication(request_id)) => {
      let request = self.namespace_requests.get(request_id).unwrap()
      request.lifetime.cancelled ||
      request.lifetime.peer_send_closed ||
      request.state.is_terminal()
    }
    Some(InboundNamespaceSubscription(_)) => {
      let inbound = self.inbound_namespace_subscriptions.get(stream).unwrap()
      inbound.lifetime.cancelled ||
      inbound.lifetime.peer_send_closed ||
      inbound.state.is_terminal()
    }
    _ => false
  }
}

///|
fn ClientSession::open_namespace_stream(
  self : ClientSession,
  request_id : UInt64,
  stream : Int64,
) -> Result[Array[SessionAction], ClientSessionError]? {
  match self.namespace_subscriptions.get(request_id) {
    Some(request) if request.stream is None => {
      request.stream = Some(stream)
      self.set_request_stream_owner(
        stream,
        NamespaceSubscriptionResponse(request_id),
      )
      if request.lifetime.cancelled {
        return Some(Ok([AbortSend(stream, 1UL), StopReceiving(stream, 1UL)]))
      }
      let bytes = match
        @protocol.encode_subscribe_namespace({
          request_id,
          track_namespace: request.prefix,
          parameters: [],
        }) {
        Ok(value) => value
        Err(error) => return Some(Err(Encoding(error)))
      }
      Some(Ok([SendChunk(stream, bytes)]))
    }
    Some(_) => Some(Err(DuplicateStream))
    None =>
      match self.namespace_requests.get(request_id) {
        Some(request) if request.stream is None => {
          request.stream = Some(stream)
          if request.locally_initiated {
            self.set_request_stream_owner(
              stream,
              NamespacePublicationResponse(request_id),
            )
          } else {
            self.set_request_stream_owner(
              stream,
              PeerNamespacePublication(request_id),
            )
          }
          if request.state.is_terminal() {
            if request.lifetime.cancelled {
              let error_code = request.lifetime.cancel_error_code.unwrap()
              return Some(
                Ok(self.end_namespace_request(stream, Cancel(error_code))),
              )
            }
            return Some(Ok([]))
          }
          let bytes = match
            @protocol.encode_publish_namespace({
              request_id,
              track_namespace: request.track_namespace,
              parameters: request.parameters,
            }) {
            Ok(value) => value
            Err(error) => return Some(Err(Encoding(error)))
          }
          request.announced = true
          Some(Ok([SendChunk(stream, bytes)]))
        }
        Some(_) => Some(Err(DuplicateStream))
        None => None
      }
  }
}

///|
/// Advertise a local Track Namespace on a new bidirectional request stream.
pub fn ClientSession::publish_namespace(
  self : ClientSession,
  track_namespace : @protocol.TrackNamespace,
  parameters : Array[@protocol.MessageParameter],
) -> Result[(RequestId, Array[SessionAction]), ClientSessionError] {
  match self.ensure_new_request_allowed() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if !self.ready {
    return Err(HandshakeNotComplete)
  }
  let request_id = self.allocate_request_id()
  self.namespace_requests[request_id] = {
    track_namespace,
    parameters,
    locally_initiated: true,
    announced: false,
    stream: None,
    response_buffer: b"",
    state: Pending,
    ignore_late_bytes: false,
    lifetime: @lifecycle.RequestLifetime::new(),
    pending_updates: [],
    pending_local_update_id: None,
    pending_local_update_parameters: [],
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
/// Update parameters on an accepted local PUBLISH_NAMESPACE request.
pub fn ClientSession::update_published_namespace(
  self : ClientSession,
  request_id : RequestId,
  parameters : Array[@protocol.MessageParameter],
) -> Result[(RequestId, Array[SessionAction]), ClientSessionError] {
  let request_id = request_id.to_uint64()
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let request = match self.namespace_requests.get(request_id) {
    Some(value) if value.locally_initiated && value.state.is_accepted() => value
    Some(_) => return Err(UnexpectedMessage)
    None => return Err(UnknownRequest)
  }
  if request.pending_local_update_id is Some(_) {
    return Err(RequestUpdatePending)
  }
  for parameter in parameters {
    if parameter.kind != 0x03UL {
      return Err(UnexpectedMessage)
    }
  }
  guard request.stream is Some(stream) else { return Err(UnknownRequest) }
  let update_id = self.allocate_request_id()
  let bytes = match
    @protocol.encode_request_update_for(
      { request_id: update_id, parameters, },
      RequestStreamFor(Namespace),
    ) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  request.pending_local_update_id = Some(update_id)
  request.pending_local_update_parameters = parameters
  Ok((RequestId(update_id), self.finish_actions([SendChunk(stream, bytes)])))
}

///|
/// Accept a peer PUBLISH_NAMESPACE after application authorization.
pub fn ClientSession::accept_namespace_publication(
  self : ClientSession,
  request : InboundRequest,
) -> Result[Array[SessionAction], ClientSessionError] {
  let stream = request.stream.to_int64()
  let request_id = request.request_id.to_uint64()
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let route_id = match self.namespace_request_id_for_stream(stream) {
    Some(request_id) => request_id
    None => return Err(UnknownStream)
  }
  if route_id != request_id {
    return Err(UnknownRequest)
  }
  let stored = self.namespace_requests.get(request_id).unwrap()
  if stored.locally_initiated || !stored.state.is_pending() {
    return Err(UnexpectedMessage)
  }
  let bytes = match
    @protocol.encode_request_ok_for(
      { parameters: [], properties: b"", },
      Namespace,
    ) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  stored.state = Accepted
  self.emit_notice(PeerNamespacePublicationAccepted(request))
  Ok(self.finish_actions([SendChunk(stream, bytes)]))
}

///|
/// Reject a peer PUBLISH_NAMESPACE with REQUEST_ERROR and FIN.
pub fn ClientSession::reject_namespace_publication(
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
  let route_id = match self.namespace_request_id_for_stream(stream) {
    Some(request_id) => request_id
    None => return Err(UnknownStream)
  }
  if route_id != request_id {
    return Err(UnknownRequest)
  }
  let stored = self.namespace_requests.get(request_id).unwrap()
  if stored.locally_initiated || !stored.state.is_pending() {
    return Err(UnexpectedMessage)
  }
  let bytes = match @protocol.encode_request_error(error) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  stored.state = Terminal
  stored.ignore_late_bytes = true
  self.note_request_local_fin(stream)
  self.emit_notice(PeerNamespacePublicationRejected(request, error))
  Ok(self.finish_actions([SendFin(stream, bytes)]))
}

///|
/// Accept the next peer REQUEST_UPDATE for a namespace publication.
pub fn ClientSession::accept_namespace_update(
  self : ClientSession,
  update : InboundRequestUpdate,
  response : @protocol.RequestOkMessage,
) -> Result[Array[SessionAction], ClientSessionError] {
  let stream = update.stream.to_int64()
  let update_id = update.update_id.to_uint64()
  let request_id = update.request_id.to_uint64()
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let route_id = match self.namespace_request_id_for_stream(stream) {
    Some(request_id) => request_id
    None => return Err(UnknownStream)
  }
  if route_id != request_id {
    return Err(UnknownRequest)
  }
  let stored = self.namespace_requests.get(request_id).unwrap()
  if stored.locally_initiated ||
    !stored.state.is_accepted() ||
    stored.pending_updates.is_empty() ||
    stored.pending_updates[0].0 != update_id {
    return Err(UnexpectedMessage)
  }
  let update_parameters = stored.pending_updates[0].1
  for parameter in update_parameters {
    if parameter.kind != 0x03UL {
      return Err(UnexpectedMessage)
    }
  }
  let bytes = match @protocol.encode_request_ok_for(response, RequestUpdate) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  ignore(stored.pending_updates.remove(0))
  stored.parameters = merge_namespace_parameters(
    stored.parameters,
    update_parameters,
  )
  self.emit_notice(PeerNamespaceUpdateAccepted(update, response))
  Ok(self.finish_actions([SendChunk(stream, bytes)]))
}

///|
/// Reject the next peer REQUEST_UPDATE and end the namespace request.
pub fn ClientSession::reject_namespace_update(
  self : ClientSession,
  update : InboundRequestUpdate,
  error : @protocol.RequestErrorMessage,
) -> Result[Array[SessionAction], ClientSessionError] {
  let stream = update.stream.to_int64()
  let update_id = update.update_id.to_uint64()
  let request_id = update.request_id.to_uint64()
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let route_id = match self.namespace_request_id_for_stream(stream) {
    Some(request_id) => request_id
    None => return Err(UnknownStream)
  }
  if route_id != request_id {
    return Err(UnknownRequest)
  }
  let stored = self.namespace_requests.get(request_id).unwrap()
  if stored.locally_initiated ||
    !stored.state.is_accepted() ||
    stored.pending_updates.is_empty() ||
    stored.pending_updates[0].0 != update_id {
    return Err(UnexpectedMessage)
  }
  let bytes = match @protocol.encode_request_error(error) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  let rejected_updates = stored.pending_updates.map(fn(pending) { pending.0 })
  stored.pending_updates = []
  stored.state = Terminal
  stored.ignore_late_bytes = true
  self.note_request_local_fin(stream)
  for rejected_id in rejected_updates {
    self.emit_notice(
      PeerNamespaceUpdateRejected(
        InboundRequestUpdate::new(
          RequestId(request_id),
          RequestId(rejected_id),
          StreamId(stream),
        ),
        error,
      ),
    )
  }
  let actions = self.end_namespace_request(stream, Cancel(1UL))
  Ok(self.finish_actions([SendFin(stream, bytes)] + actions))
}

///|
fn ClientSession::receive_namespace_response(
  self : ClientSession,
  request_id : UInt64,
  stream : Int64,
  bytes : Bytes,
) -> Result[Array[SessionAction], ClientSessionError] {
  let request = self.namespace_requests.get(request_id).unwrap()
  if request.lifetime.cancelled || request.lifetime.peer_send_closed {
    return Ok([])
  }
  if request.state.is_terminal() {
    if request.ignore_late_bytes {
      return Ok([])
    }
    return Err(UnexpectedMessage)
  }
  if bytes.length() > 65546 - request.response_buffer.length() {
    return Err(BufferLimitExceeded)
  }
  request.response_buffer = request.response_buffer + bytes
  let context = if request.state.is_pending() {
    @protocol.RequestStreamFor(Namespace)
  } else if request.pending_local_update_id is Some(_) {
    RequestStreamFor(RequestUpdate)
  } else {
    RequestStream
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
            LocalNamespacePublicationAccepted(
              RequestId(request_id),
              StreamId(stream),
            ),
          )
          match self.broadcast_namespace_available(request.track_namespace) {
            Ok(extra) => extra
            Err(error) => return Err(error)
          }
        }
        (Pending, RequestError(error)) => {
          request.state = Terminal
          request.pending_updates = []
          let fin_actions = self.request_local_fin_actions(stream)
          self.emit_notice(
            LocalNamespacePublicationRejected(
              RequestId(request_id),
              StreamId(stream),
              error,
            ),
          )
          fin_actions
        }
        (Accepted, RequestOk(response)) if request.pending_local_update_id
          is Some(update_id) => {
          request.pending_local_update_id = None
          request.parameters = merge_namespace_parameters(
            request.parameters,
            request.pending_local_update_parameters,
          )
          request.pending_local_update_parameters = []
          self.emit_notice(
            LocalNamespaceUpdateAccepted(
              RequestId(request_id),
              RequestId(update_id),
              response,
            ),
          )
          []
        }
        (Accepted, RequestError(error)) if request.pending_local_update_id
          is Some(update_id) => {
          request.pending_local_update_id = None
          request.state = Terminal
          request.ignore_late_bytes = true
          let actions = self.end_request_stream(stream, Cancel(1UL))
          self.emit_notice(
            LocalNamespaceUpdateRejected(
              RequestId(request_id),
              RequestId(update_id),
              error,
            ),
          )
          actions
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
        match self.receive_namespace_response(request_id, stream, trailing) {
          Ok(more) => Ok(actions + more)
          Err(error) => Err(error)
        }
      }
    }
  }
}

///|
fn ClientSession::receive_peer_namespace_update(
  self : ClientSession,
  stream : Int64,
  update : @protocol.RequestUpdateMessage,
) -> Result[Array[SessionAction], ClientSessionError] {
  let request_id = match self.namespace_request_id_for_stream(stream) {
    Some(request_id) => request_id
    None => return Err(UnknownStream)
  }
  let request = self.namespace_requests.get(request_id).unwrap()
  if (update.request_id & 1UL) != 1UL {
    return Err(InvalidRequestId)
  }
  if self.peer_request_ids.get(update.request_id) is Some(_) {
    return Err(DuplicateRequestId)
  }
  if request.locally_initiated {
    return Err(UnexpectedMessage)
  }
  self.peer_request_ids[update.request_id] = stream
  if self.control_goaway_sent {
    let error = @protocol.RequestErrorMessage::{
      code: request_error_going_away,
      retry_interval: 0UL,
      reason: b"",
      redirect: b"",
    }
    let bytes = match @protocol.encode_request_error(error) {
      Ok(value) => value
      Err(value) => return Err(Encoding(value))
    }
    request.pending_updates = []
    request.state = Terminal
    request.lifetime = request.lifetime.advance(LocalFin, true)
    self.emit_notice(
      PeerNamespaceUpdateRejected(
        InboundRequestUpdate::new(
          RequestId(request_id),
          RequestId(update.request_id),
          StreamId(stream),
        ),
        error,
      ),
    )
    let actions = self.end_namespace_request(
      stream,
      Cancel(request_reset_going_away),
    )
    return Ok(self.finish_actions([SendFin(stream, bytes)] + actions))
  }
  request.pending_updates.push((update.request_id, update.parameters))
  self.emit_notice(
    PeerNamespaceUpdateRequested(
      InboundRequestUpdate::new(
        RequestId(request_id),
        RequestId(update.request_id),
        StreamId(stream),
      ),
      update.parameters,
    ),
  )
  Ok([])
}

///|
fn merge_namespace_parameters(
  current : Array[@protocol.MessageParameter],
  updates : Array[@protocol.MessageParameter],
) -> Array[@protocol.MessageParameter] {
  let merged : Array[@protocol.MessageParameter] = []
  for parameter in current {
    if parameter.kind != 0x03UL {
      merged.push(parameter)
    }
  }
  for parameter in updates {
    if parameter.kind == 0x03UL {
      merged.push(parameter)
    }
  }
  merged
}

///|
fn ClientSession::end_namespace_request(
  self : ClientSession,
  stream : Int64,
  event : @lifecycle.RequestLifetimeEvent,
) -> Array[SessionAction] {
  let request_id = match self.namespace_request_id_for_stream(stream) {
    Some(request_id) => request_id
    None => return []
  }
  let request = self.namespace_requests.get(request_id).unwrap()
  let was_active = request.locally_initiated && request.state.is_accepted()
  let update = request.lifetime.transition(event, true)
  request.lifetime = update.state
  let effects = update.actions
  if !effects.abort_send && !effects.stop_receiving && !effects.notify_end {
    return []
  }
  request.state = Terminal
  request.ignore_late_bytes = true
  request.response_buffer = b""
  request.pending_updates = []
  request.pending_local_update_id = None
  request.pending_local_update_parameters = []
  self.inbound_buffers.remove(stream)
  self.request_goaway_deadlines.remove(stream)
  let actions : Array[SessionAction] = []
  if was_active {
    match self.broadcast_namespace_done(request.track_namespace) {
      Ok(values) => actions.append(values)
      Err(_) => ()
    }
  }
  actions.append(lifetime_transition_actions(stream, update))
  if effects.notify_end {
    if request.announced {
      let local_cancel = match event {
        Cancel(_) => true
        _ => false
      }
      let publisher_withdrew = request.locally_initiated == local_cancel
      if request.locally_initiated {
        if publisher_withdrew {
          self.emit_notice(
            LocalNamespaceWithdrawn(RequestId(request_id), StreamId(stream)),
          )
        } else {
          self.emit_notice(
            LocalNamespaceAcceptanceRevoked(
              RequestId(request_id),
              StreamId(stream),
            ),
          )
        }
      } else {
        let token = InboundRequest::new(RequestId(request_id), StreamId(stream))
        if publisher_withdrew {
          self.emit_notice(PeerNamespaceWithdrawn(token))
        } else {
          self.emit_notice(PeerNamespaceAcceptanceRevoked(token))
        }
      }
    }
  }
  actions
}

///|
fn ClientSession::finish_namespace_request_stream(
  self : ClientSession,
  stream : Int64,
  request_id : UInt64,
) -> Result[Array[SessionAction], ClientSessionError] {
  let request = self.namespace_requests.get(request_id).unwrap()
  if (request.locally_initiated && request.state.is_pending()) ||
    !request.response_buffer.is_empty() ||
    (request.locally_initiated && request.pending_local_update_id is Some(_)) ||
    !self.inbound_buffers.get(stream).unwrap_or(b"").is_empty() {
    return Err(UnexpectedMessage)
  }
  request.lifetime = request.lifetime.advance(PeerFin, true)
  request.response_buffer = b""
  self.inbound_buffers.remove(stream)
  Ok([])
}
