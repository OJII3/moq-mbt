///|
priv struct NamespaceRequest {
  track_namespace : @protocol.TrackNamespace
  mut parameters : Array[@protocol.MessageParameter]
  locally_initiated : Bool
  mut announced : Bool
  mut stream : StreamId?
  response_buffer : ByteQueue
  mut state : RequestPhase
  mut ignore_late_bytes : Bool
  mut lifetime : @lifecycle.RequestLifetime
  mut pending_updates : Array[(RequestId, Array[@protocol.MessageParameter])]
  mut pending_local_update_id : RequestId?
  mut pending_local_update_parameters : Array[@protocol.MessageParameter]
  mut completed_queued : Bool
}

///|
fn Session::namespace_request_id_for_stream(
  self : Session,
  stream : StreamId,
) -> RequestId? {
  match self.request_routing.request_stream_routes.get(stream) {
    Some(NamespacePublicationResponse(request_id)) => Some(request_id)
    Some(PeerNamespacePublication(request_id)) => Some(request_id)
    _ => None
  }
}

///|
fn Session::receive_peer_namespace_publication(
  self : Session,
  stream : StreamId,
  message : @protocol.NamespaceRequestMessage,
) -> Result[Array[SessionAction], SessionError] {
  if self.request_stream_exists(stream) {
    return Err(UnexpectedMessage)
  }
  if !self.peer_request_id_valid(message.request_id) {
    return Err(InvalidRequestId)
  }
  let request_id = RequestId(message.request_id)
  if self.peer_request_id_seen(request_id) {
    return Err(DuplicateRequestId)
  }
  self.request_routing.peer_request_ids[request_id] = stream
  if self.control.control_goaway_sent {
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
  self.namespaces.namespace_requests[request_id] = {
    track_namespace: message.track_namespace,
    parameters: message.parameters,
    locally_initiated: false,
    announced: true,
    stream: Some(stream),
    response_buffer: ByteQueue::new(),
    state: Pending,
    ignore_late_bytes: false,
    lifetime: @lifecycle.RequestLifetime::new(),
    pending_updates: [],
    pending_local_update_id: None,
    pending_local_update_parameters: [],
    completed_queued: false,
  }
  self.set_request_stream_owner(stream, PeerNamespacePublication(request_id))
  self.emit_notice(
    Namespace(
      PeerNamespacePublicationRequestedNotice(
        InboundRequest::new(request_id, stream),
        message.track_namespace,
        message.parameters,
      ),
    ),
  )
  Ok([])
}

///|
fn Session::ignore_late_namespace_peer_request(
  self : Session,
  stream : StreamId,
) -> Bool {
  match self.request_routing.request_stream_routes.get(stream) {
    Some(NamespacePublicationResponse(request_id)) =>
      match self.namespaces.namespace_requests.get(request_id) {
        Some(request) =>
          request.lifetime.cancelled ||
          request.lifetime.peer_send_closed ||
          request.state.is_terminal()
        None => true
      }
    Some(PeerNamespacePublication(request_id)) =>
      match self.namespaces.namespace_requests.get(request_id) {
        Some(request) =>
          request.lifetime.cancelled ||
          request.lifetime.peer_send_closed ||
          request.state.is_terminal()
        None => true
      }
    Some(InboundNamespaceSubscription(_)) =>
      match self.namespaces.inbound_namespace_subscriptions.get(stream) {
        Some(inbound) =>
          inbound.lifetime.cancelled ||
          inbound.lifetime.peer_send_closed ||
          inbound.state.is_terminal()
        None => true
      }
    _ => false
  }
}

///|
fn Session::open_namespace_stream(
  self : Session,
  request_id : RequestId,
  stream : StreamId,
) -> Result[Array[SessionAction], SessionError]? {
  match self.namespaces.namespace_subscriptions.get(request_id) {
    Some(request) if request.stream is None => {
      request.stream = Some(stream)
      self.set_request_stream_owner(
        stream,
        NamespaceSubscriptionResponse(request_id),
      )
      if request.lifetime.cancelled {
        let error_code = request.lifetime.cancel_error_code.unwrap_or(1UL)
        ignore(
          self
          .advance_request_stream_route_lifetime(
            stream,
            Cancel(error_code),
            true,
          )
          .unwrap(),
        )
        self.refresh_request_stream_route(stream)
        return Some(
          Ok([AbortSend(stream, error_code), StopReceiving(stream, error_code)]),
        )
      }
      let bytes = match
        @protocol.encode_subscribe_namespace({
          request_id: request_id.to_uint64(),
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
      match self.namespaces.namespace_requests.get(request_id) {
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
                Ok(
                  self.end_namespace_request(
                    stream,
                    request_id,
                    Cancel(error_code),
                  ),
                ),
              )
            }
            return Some(Ok([]))
          }
          let bytes = match
            @protocol.encode_publish_namespace({
              request_id: request_id.to_uint64(),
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
pub fn Session::publish_namespace(
  self : Session,
  track_namespace : @protocol.TrackNamespace,
  parameters : Array[@protocol.MessageParameter],
) -> Result[(RequestId, Array[SessionAction]), SessionError] {
  match self.ensure_new_request_allowed() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if !self.ready {
    return Err(HandshakeNotComplete)
  }
  let request_id = self.allocate_request_id()
  self.namespaces.namespace_requests[request_id] = {
    track_namespace,
    parameters,
    locally_initiated: true,
    announced: false,
    stream: None,
    response_buffer: ByteQueue::new(),
    state: Pending,
    ignore_late_bytes: false,
    lifetime: @lifecycle.RequestLifetime::new(),
    pending_updates: [],
    pending_local_update_id: None,
    pending_local_update_parameters: [],
    completed_queued: false,
  }
  Ok(
    (
      request_id,
      self.finish_actions([OpenStream(Bidirectional, Request(request_id))]),
    ),
  )
}

///|
/// Update parameters on an accepted local PUBLISH_NAMESPACE request.
pub fn Session::update_published_namespace(
  self : Session,
  request_id : RequestId,
  parameters : Array[@protocol.MessageParameter],
) -> Result[(RequestId, Array[SessionAction]), SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let request = match self.namespaces.namespace_requests.get(request_id) {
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
      { request_id: update_id.to_uint64(), parameters, },
      RequestStreamFor(Namespace),
    ) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  request.pending_local_update_id = Some(update_id)
  request.pending_local_update_parameters = parameters
  Ok((update_id, self.finish_actions([SendChunk(stream, bytes)])))
}

///|
/// Accept a peer PUBLISH_NAMESPACE after application authorization.
pub fn Session::accept_namespace_publication(
  self : Session,
  request : InboundRequest,
) -> Result[Array[SessionAction], SessionError] {
  let stream = request.stream
  let request_id = request.request_id
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match self.validate_inbound_request_route(request, NamespaceRequestRoute) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let stored = match self.namespaces.namespace_requests.get(request_id) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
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
  self.emit_notice(Namespace(PeerNamespacePublicationAcceptedNotice(request)))
  Ok(self.finish_actions([SendChunk(stream, bytes)]))
}

///|
/// Reject a peer PUBLISH_NAMESPACE with REQUEST_ERROR and FIN.
pub fn Session::reject_namespace_publication(
  self : Session,
  request : InboundRequest,
  error : @protocol.RequestErrorMessage,
) -> Result[Array[SessionAction], SessionError] {
  let stream = request.stream
  let request_id = request.request_id
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match self.validate_inbound_request_route(request, NamespaceRequestRoute) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let stored = match self.namespaces.namespace_requests.get(request_id) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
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
  self.emit_notice(
    Namespace(PeerNamespacePublicationRejectedNotice(request, error)),
  )
  Ok(self.finish_actions([SendFin(stream, bytes)]))
}

///|
/// Accept the next peer REQUEST_UPDATE for a namespace publication.
pub fn Session::accept_namespace_update(
  self : Session,
  update : InboundRequestUpdate,
  response : @protocol.RequestOkMessage,
) -> Result[Array[SessionAction], SessionError] {
  let stream = update.stream
  let update_id = update.update_id
  let request_id = update.request_id
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match
    self.validate_inbound_request_update_route(update, NamespaceRequestRoute) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let stored = match self.namespaces.namespace_requests.get(request_id) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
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
  self.release_peer_update_id(update_id)
  stored.parameters = merge_namespace_parameters(
    stored.parameters,
    update_parameters,
  )
  self.emit_notice(
    Namespace(PeerNamespaceUpdateAcceptedNotice(update, response)),
  )
  Ok(self.finish_actions([SendChunk(stream, bytes)]))
}

///|
/// Reject the next peer REQUEST_UPDATE and end the namespace request.
pub fn Session::reject_namespace_update(
  self : Session,
  update : InboundRequestUpdate,
  error : @protocol.RequestErrorMessage,
) -> Result[Array[SessionAction], SessionError] {
  let stream = update.stream
  let update_id = update.update_id
  let request_id = update.request_id
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match
    self.validate_inbound_request_update_route(update, NamespaceRequestRoute) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let stored = match self.namespaces.namespace_requests.get(request_id) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  if stored.locally_initiated ||
    !stored.state.is_accepted() ||
    stored.pending_updates.is_empty() ||
    stored.pending_updates[0].0 != update_id {
    return Err(UnexpectedMessage)
  }
  let rejected_updates = stored.pending_updates.map(fn(pending) { pending.0 })
  self.reject_namespace_updates(
    stream, request_id, stored, rejected_updates, error,
  )
}

///|
/// Reject the listed pending peer updates on a namespace request and end it.
fn Session::reject_namespace_updates(
  self : Session,
  stream : StreamId,
  request_id : RequestId,
  stored : NamespaceRequest,
  rejected_updates : Array[RequestId],
  error : @protocol.RequestErrorMessage,
) -> Result[Array[SessionAction], SessionError] {
  let bytes = match @protocol.encode_request_error(error) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  stored.pending_updates = []
  stored.state = Terminal
  stored.ignore_late_bytes = true
  self.note_request_local_fin(stream)
  for rejected_id in rejected_updates {
    self.emit_notice(
      Namespace(
        PeerNamespaceUpdateRejectedNotice(
          InboundRequestUpdate::new(request_id, rejected_id, stream),
          error,
        ),
      ),
    )
  }
  let actions = self.end_namespace_request(stream, request_id, Cancel(1UL))
  self.release_peer_update_ids(rejected_updates)
  Ok(self.finish_actions([SendFin(stream, bytes)] + actions))
}

///|
fn Session::receive_namespace_response(
  self : Session,
  request_id : RequestId,
  stream : StreamId,
  bytes : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  let request = match self.namespaces.namespace_requests.get(request_id) {
    Some(value) => value
    None => return Ok([])
  }
  if request.lifetime.cancelled || request.lifetime.peer_send_closed {
    return Ok([])
  }
  if request.state.is_terminal() {
    if request.ignore_late_bytes {
      return Ok([])
    }
    return Err(UnexpectedMessage)
  }
  if buffer_limit_exceeded(
      request.response_buffer.length(),
      bytes.length(),
      self.config.request_stream_buffer_limit,
    ) {
    return Err(BufferLimitExceeded)
  }
  match self.ensure_session_buffer_budget(bytes.length()) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  request.response_buffer.append(bytes)
  match self.ensure_clock_for_buffered_frames(stream, request.response_buffer) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let actions : Array[SessionAction] = []
  while true {
    let context = if request.state.is_pending() {
      @protocol.RequestStreamFor(Namespace)
    } else if request.pending_local_update_id is Some(_) {
      RequestStreamFor(RequestUpdate)
    } else {
      RequestStream
    }
    match self.decode_next_session_frame(request.response_buffer, context) {
      Err(error) => return Err(error)
      Ok(Incomplete) => return Ok(actions)
      Ok(Invalid(error)) => return Err(Decode(error))
      Ok(Complete(message, _)) => {
        let remainder = request.response_buffer.take_remainder()
        let frame_actions = match (request.state, message) {
          (Pending, RequestOk(_)) => {
            let plans = match
              self.plan_broadcast_namespace_available(request.track_namespace) {
              Ok(value) => value
              Err(error) => return Err(error)
            }
            request.state = Accepted
            self.emit_notice(
              Namespace(
                LocalNamespacePublicationAcceptedNotice(request_id, stream),
              ),
            )
            let extra : Array[SessionAction] = []
            self.commit_broadcast_namespace_available(plans, extra)
            extra
          }
          (Pending, RequestError(error)) => {
            request.state = Terminal
            let pending_ids = request.pending_updates.map(fn(pending) {
              pending.0
            })
            request.pending_updates = []
            self.release_peer_update_ids(pending_ids)
            let fin_actions = self.request_local_fin_actions(stream)
            self.emit_notice(
              Namespace(
                LocalNamespacePublicationRejectedNotice(
                  request_id, stream, error,
                ),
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
              Namespace(
                LocalNamespaceUpdateAcceptedNotice(
                  request_id, update_id, response,
                ),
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
              Namespace(
                LocalNamespaceUpdateRejectedNotice(request_id, update_id, error),
              ),
            )
            actions
          }
          (Accepted, GoAway(goaway)) =>
            match self.receive_request_goaway(stream, goaway) {
              Ok(actions) => actions
              Err(error) => return Err(error)
            }
          _ => return Err(UnexpectedMessage)
        }
        actions.append(frame_actions)
        if self.state == Closed {
          return Ok(actions)
        }
        if remainder.is_empty() {
          return Ok(actions)
        }
        if request.lifetime.cancelled || request.lifetime.peer_send_closed {
          return Ok(actions)
        }
        if request.state.is_terminal() {
          if request.ignore_late_bytes {
            return Ok(actions)
          }
          return Err(UnexpectedMessage)
        }
        if buffer_limit_exceeded(
            0,
            remainder.length(),
            self.config.request_stream_buffer_limit,
          ) {
          return Err(BufferLimitExceeded)
        }
        request.response_buffer.replace_with(remainder)
      }
    }
  }
  return Ok(actions)
}

///|
fn Session::receive_peer_namespace_update(
  self : Session,
  stream : StreamId,
  update : @protocol.RequestUpdateMessage,
) -> Result[Array[SessionAction], SessionError] {
  let request_id = match self.namespace_request_id_for_stream(stream) {
    Some(request_id) => request_id
    None => return Err(UnknownStream)
  }
  let request = match self.namespaces.namespace_requests.get(request_id) {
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
  if request.locally_initiated {
    return Err(UnexpectedMessage)
  }
  match self.register_peer_update_id(update_id, stream) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if self.control.control_goaway_sent {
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
    let rejected_updates = request.pending_updates.map(fn(pending) { pending.0 })
    rejected_updates.push(update_id)
    request.pending_updates = []
    request.state = Terminal
    ignore(
      self
      .advance_request_stream_route_lifetime(stream, LocalFin, true)
      .unwrap(),
    )
    self.refresh_request_stream_route(stream)
    self.emit_notice(
      Namespace(
        PeerNamespaceUpdateRejectedNotice(
          InboundRequestUpdate::new(request_id, update_id, stream),
          error,
        ),
      ),
    )
    let actions = self.end_namespace_request(
      stream,
      request_id,
      Cancel(request_reset_going_away),
    )
    self.release_peer_update_ids(rejected_updates)
    return Ok(self.finish_actions([SendFin(stream, bytes)] + actions))
  }
  if self.pending_peer_update_limit_reached(request.pending_updates.length()) {
    let rejected_updates = request.pending_updates.map(fn(pending) { pending.0 })
    rejected_updates.push(update_id)
    return self.reject_namespace_updates(
      stream,
      request_id,
      request,
      rejected_updates,
      {
        code: request_error_excessive_load,
        retry_interval: 0UL,
        reason: b"",
        redirect: b"",
      },
    )
  }
  request.pending_updates.push((update_id, update.parameters))
  self.emit_notice(
    Namespace(
      PeerNamespaceUpdateRequestedNotice(
        InboundRequestUpdate::new(request_id, update_id, stream),
        update.parameters,
      ),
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
fn Session::end_namespace_request(
  self : Session,
  stream : StreamId,
  request_id : RequestId,
  event : @lifecycle.RequestLifetimeEvent,
) -> Array[SessionAction] {
  let request = match self.namespaces.namespace_requests.get(request_id) {
    Some(value) => value
    None => return []
  }
  let was_active = request.locally_initiated && request.state.is_accepted()
  let update = match
    self.transition_request_stream_route_lifetime(stream, event, true) {
    Some(value) => value
    None => return []
  }
  self.refresh_request_stream_route(stream)
  let effects = update.actions
  if !effects.abort_send && !effects.stop_receiving && !effects.notify_end {
    return []
  }
  request.state = Terminal
  request.ignore_late_bytes = true
  request.response_buffer.clear()
  let pending_ids = request.pending_updates.map(fn(pending) { pending.0 })
  request.pending_updates = []
  self.release_peer_update_ids(pending_ids)
  request.pending_local_update_id = None
  request.pending_local_update_parameters = []
  self.request_routing.inbound_buffers.remove(stream)
  self.request_routing.request_goaway_deadlines.remove(stream)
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
            Namespace(LocalNamespaceWithdrawnNotice(request_id, stream)),
          )
        } else {
          self.emit_notice(
            Namespace(LocalNamespaceAcceptanceRevokedNotice(request_id, stream)),
          )
        }
      } else {
        let token = InboundRequest::new(request_id, stream)
        if publisher_withdrew {
          self.emit_notice(Namespace(PeerNamespaceWithdrawnNotice(token)))
        } else {
          self.emit_notice(
            Namespace(PeerNamespaceAcceptanceRevokedNotice(token)),
          )
        }
      }
    }
  }
  actions
}

///|
fn Session::finish_namespace_request_stream(
  self : Session,
  stream : StreamId,
  request_id : RequestId,
) -> Result[Array[SessionAction], SessionError] {
  let request = match self.namespaces.namespace_requests.get(request_id) {
    Some(value) => value
    None => return Ok([])
  }
  if (request.locally_initiated && request.state.is_pending()) ||
    !request.response_buffer.is_empty() ||
    (request.locally_initiated && request.pending_local_update_id is Some(_)) ||
    self.has_inbound_buffer(stream) {
    return Err(UnexpectedMessage)
  }
  guard self.advance_request_stream_route_lifetime(stream, PeerFin, true)
    is Some(_) else {
    return Ok([])
  }
  request.response_buffer.clear()
  self.request_routing.inbound_buffers.remove(stream)
  Ok([])
}
