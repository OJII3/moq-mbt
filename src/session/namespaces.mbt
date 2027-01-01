///|
priv struct NamespaceRequest {
  track_namespace : @protocol.TrackNamespace
  mut parameters : Array[@protocol.MessageParameter]
  locally_initiated : Bool
  mut announced : Bool
  core : RequestCore
  mut ignore_late_bytes : Bool
  mut pending_updates : Array[(RequestId, Array[@protocol.MessageParameter])]
  mut pending_local_update_id : RequestId?
  mut pending_local_update_parameters : Array[@protocol.MessageParameter]
}

///|
fn Session::namespace_request_id_for_stream(
  self : Session,
  stream : StreamId,
) -> RequestId? {
  match self.router.owner(stream) {
    Some(owner) if owner.family() == NamespaceRequestFamily =>
      Some(owner.request_id())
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
        Namespace(PeerNamespacePublicationRejectedNotice(token, error)),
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
      Namespace(PeerNamespacePublicationRejectedNotice(token, error)),
    )
    return Ok([SendFin(stream, bytes)])
  }
  if self.control.goaway_sent() || self.control.goaway_received() {
    let error = @protocol.RequestErrorMessage::going_away()
    let bytes = match @protocol.encode_request_error(error) {
      Ok(value) => value
      Err(codec_error) => return Err(Encoding(codec_error))
    }
    self.emit_notice(
      Namespace(PeerNamespacePublicationRejectedNotice(token, error)),
    )
    return Ok([SendFin(stream, bytes)])
  }
  self.requests.namespaces.namespace_requests[request_id] = {
    track_namespace: message.track_namespace,
    parameters,
    locally_initiated: false,
    announced: true,
    core: RequestCore::new(self.buffer_counter, Some(stream)),
    ignore_late_bytes: false,
    pending_updates: [],
    pending_local_update_id: None,
    pending_local_update_parameters: [],
  }
  self.set_request_stream_owner(stream, PeerNamespacePublication(request_id))
  self.emit_notice(
    Namespace(
      PeerNamespacePublicationRequestedNotice(
        token,
        message.track_namespace,
        parameters,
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
  match self.router.owner(stream) {
    Some(owner) =>
      match owner.family() {
        NamespaceRequestFamily =>
          match self.requests.namespace_request(owner.request_id()) {
            Some(request) =>
              request.core.lifetime.cancelled ||
              request.core.lifetime.peer_send_closed ||
              request.core.state.is_terminal()
            None => true
          }
        InboundNamespaceSubscriptionFamily =>
          match self.requests.inbound_namespace_subscription(stream) {
            Some(inbound) =>
              inbound.core.lifetime.cancelled ||
              inbound.core.lifetime.peer_send_closed ||
              inbound.core.state.is_terminal()
            None => true
          }
        _ => false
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
  match self.requests.namespace_subscription(request_id) {
    Some(request) if request.core.stream is None => {
      if request.core.lifetime.cancelled {
        request.core.stream = Some(stream)
        self.set_request_stream_owner(
          stream,
          NamespaceSubscriptionResponse(request_id),
        )
        let error_code = request.core.lifetime.cancel_error_code.unwrap_or(1UL)
        ignore(
          self.advance_request_stream_route_lifetime(
            stream,
            Cancel(error_code),
            true,
          ),
        )
        self.refresh_request_stream_route(stream)
        return Some(
          Ok([AbortSend(stream, error_code), StopReceiving(stream, error_code)]),
        )
      }
      let prepared = match
        self.prepare_outbound_parameters(stream, request.parameters) {
        Ok(value) => value
        Err(error) => return Some(Err(error))
      }
      let bytes = match
        @protocol.encode_subscribe_namespace({
          request_id: request_id.to_uint64(),
          track_namespace: request.prefix,
          parameters: prepared.parameters,
        }) {
        Ok(value) => value
        Err(error) => return Some(Err(Encoding(error)))
      }
      self.commit_outbound_parameters(prepared)
      request.core.stream = Some(stream)
      self.set_request_stream_owner(
        stream,
        NamespaceSubscriptionResponse(request_id),
      )
      Some(Ok([SendChunk(stream, bytes)]))
    }
    Some(_) => Some(Err(DuplicateStream))
    None =>
      match self.requests.namespace_request(request_id) {
        Some(request) if request.core.stream is None => {
          if request.core.state.is_terminal() {
            request.core.stream = Some(stream)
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
            if request.core.lifetime.cancelled {
              let error_code = request.core.lifetime.cancel_error_code.unwrap_or(
                1UL,
              )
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
          let prepared = match
            self.prepare_outbound_parameters(stream, request.parameters) {
            Ok(value) => value
            Err(error) => return Some(Err(error))
          }
          let bytes = match
            @protocol.encode_publish_namespace({
              request_id: request_id.to_uint64(),
              track_namespace: request.track_namespace,
              parameters: prepared.parameters,
            }) {
            Ok(value) => value
            Err(error) => return Some(Err(Encoding(error)))
          }
          self.commit_outbound_parameters(prepared)
          request.parameters = prepared.parameters
          request.announced = true
          request.core.stream = Some(stream)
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
          Some(Ok([SendChunk(stream, bytes)]))
        }
        Some(_) => Some(Err(DuplicateStream))
        None => None
      }
  }
}

///|
/// @effects-api
fn Session::publish_namespace(
  self : Session,
  track_namespace : @protocol.TrackNamespace,
  parameters : Array[@protocol.MessageParameter],
) -> Result[(RequestId, Array[SessionAction]), SessionError] {
  match self.ensure_new_request_allowed() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if track_namespace.is_reserved() {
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
  self.requests.namespaces.namespace_requests[request_id] = {
    track_namespace,
    parameters,
    locally_initiated: true,
    announced: false,
    core: RequestCore::new(self.buffer_counter, None),
    ignore_late_bytes: false,
    pending_updates: [],
    pending_local_update_id: None,
    pending_local_update_parameters: [],
  }
  Ok(
    (
      request_id,
      self.finish_actions([OpenStream(Bidirectional, Request(request_id))]),
    ),
  )
}

///|
/// @effects-api
fn Session::update_published_namespace(
  self : Session,
  request_id : RequestId,
  parameters : Array[@protocol.MessageParameter],
) -> Result[(RequestId, Array[SessionAction]), SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let request = match self.requests.namespace_request(request_id) {
    Some(value) if value.locally_initiated && value.core.state.is_accepted() =>
      value
    Some(_) => return Err(UnexpectedMessage)
    None => return Err(UnknownRequest)
  }
  if request.pending_local_update_id is Some(_) {
    return Err(RequestUpdatePending)
  }
  for parameter in parameters {
    if !(parameter is AuthorizationToken(_)) {
      return Err(UnexpectedMessage)
    }
  }
  guard request.core.stream is Some(stream) else { return Err(UnknownRequest) }
  let prepared = match self.prepare_outbound_parameters(stream, parameters) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  let update_id = self.allocate_request_id()
  let bytes = match
    @protocol.encode_request_update(
      { request_id: update_id.to_uint64(), parameters: prepared.parameters, },
      RequestStreamFor(Namespace),
    ) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  self.commit_outbound_parameters(prepared)
  request.pending_local_update_id = Some(update_id)
  request.pending_local_update_parameters = prepared.parameters
  Ok((update_id, self.finish_actions([SendChunk(stream, bytes)])))
}

///|
/// @effects-api
fn Session::accept_namespace_publication(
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
  let stored = match self.requests.namespace_request(request_id) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  if stored.locally_initiated || !stored.core.state.is_pending() {
    return Err(UnexpectedMessage)
  }
  let bytes = match
    @protocol.encode_request_ok({ parameters: [], properties: b"", }, Namespace) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  stored.core.state = Accepted
  self.emit_notice(Namespace(PeerNamespacePublicationAcceptedNotice(request)))
  Ok(self.finish_actions([SendChunk(stream, bytes)]))
}

///|
/// @effects-api
fn Session::reject_namespace_publication(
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
  let stored = match self.requests.namespace_request(request_id) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  if stored.locally_initiated || !stored.core.state.is_pending() {
    return Err(UnexpectedMessage)
  }
  let bytes = match @protocol.encode_request_error(error) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  stored.core.state = Terminal
  stored.ignore_late_bytes = true
  self.note_request_local_fin(stream)
  self.emit_notice(
    Namespace(PeerNamespacePublicationRejectedNotice(request, error)),
  )
  Ok(self.finish_actions([SendFin(stream, bytes)]))
}

///|
/// @effects-api
fn Session::accept_namespace_update(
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
  let stored = match self.requests.namespace_request(request_id) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  if stored.locally_initiated ||
    !stored.core.state.is_accepted() ||
    stored.pending_updates.is_empty() ||
    stored.pending_updates[0].0 != update_id {
    return Err(UnexpectedMessage)
  }
  let update_parameters = stored.pending_updates[0].1
  for parameter in update_parameters {
    if !(parameter is AuthorizationToken(_)) {
      return Err(UnexpectedMessage)
    }
  }
  let bytes = match @protocol.encode_request_ok(response, RequestUpdate) {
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
/// @effects-api
fn Session::reject_namespace_update(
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
  let stored = match self.requests.namespace_request(request_id) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  if stored.locally_initiated ||
    !stored.core.state.is_accepted() ||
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
  stored.core.state = Terminal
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
  let request = match self.requests.namespace_request(request_id) {
    Some(value) => value
    None => return Ok([])
  }
  if request.core.lifetime.cancelled || request.core.lifetime.peer_send_closed {
    return Ok([])
  }
  if request.core.state.is_terminal() {
    if request.ignore_late_bytes {
      return Ok([])
    }
    return Err(UnexpectedPeerMessage)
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
    let context = if request.core.state.is_pending() {
      @protocol.RequestStreamFor(Namespace)
    } else if request.pending_local_update_id is Some(_) {
      RequestStreamFor(RequestUpdate)
    } else {
      RequestStream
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
            let plans = match
              self.plan_broadcast_namespace_available(request.track_namespace) {
              Ok(value) => value
              Err(error) => return Err(error)
            }
            request.core.state = Accepted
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
            request.core.state = Terminal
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
            request.core.state = Terminal
            request.ignore_late_bytes = true
            let actions = self.end_request_stream(stream, Cancel(1UL))
            self.emit_notice(
              Namespace(
                LocalNamespaceUpdateRejectedNotice(request_id, update_id, error),
              ),
            )
            actions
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
        if request.core.state.is_terminal() {
          if request.ignore_late_bytes {
            return Ok(actions)
          }
          return Err(UnexpectedPeerMessage)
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
fn Session::receive_peer_namespace_update(
  self : Session,
  stream : StreamId,
  update : @protocol.RequestUpdateMessage,
) -> Result[Array[SessionAction], SessionError] {
  let request_id = match self.namespace_request_id_for_stream(stream) {
    Some(request_id) => request_id
    None => return Err(UnknownStream)
  }
  let request = match self.requests.namespace_request(request_id) {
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
  match self.ensure_request_update_allowed(request.pending_updates.length()) {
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
  if request.locally_initiated {
    return Err(UnexpectedPeerMessage)
  }
  if token_reject is Some(code) {
    match self.register_peer_update_id(update_id, stream) {
      Ok(_) => ()
      Err(error) => return Err(error)
    }
    let rejected_updates = request.pending_updates.map(fn(pending) { pending.0 })
    rejected_updates.push(update_id)
    return self.reject_namespace_updates(
      stream,
      request_id,
      request,
      rejected_updates,
      auth_token_request_error(code),
    )
  }
  match self.register_peer_update_id(update_id, stream) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if @protocol.parameters_reference_reserved_namespace(parameters) {
    let rejected_updates = request.pending_updates.map(fn(pending) { pending.0 })
    rejected_updates.push(update_id)
    return self.reject_namespace_updates(
      stream,
      request_id,
      request,
      rejected_updates,
      @protocol.RequestErrorMessage::does_not_exist(),
    )
  }
  if self.control.goaway_sent() {
    let error = @protocol.RequestErrorMessage::going_away()
    let bytes = match @protocol.encode_request_error(error) {
      Ok(value) => value
      Err(value) => return Err(Encoding(value))
    }
    let rejected_updates = request.pending_updates.map(fn(pending) { pending.0 })
    rejected_updates.push(update_id)
    request.pending_updates = []
    request.core.state = Terminal
    ignore(self.advance_request_stream_route_lifetime(stream, LocalFin, true))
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
      Cancel(@protocol.stream_reset_going_away),
    )
    self.release_peer_update_ids(rejected_updates)
    return Ok(self.finish_actions([SendFin(stream, bytes)] + actions))
  }
  request.pending_updates.push((update_id, parameters))
  self.emit_notice(
    Namespace(
      PeerNamespaceUpdateRequestedNotice(
        InboundRequestUpdate::new(request_id, update_id, stream),
        parameters,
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
    if !(parameter is AuthorizationToken(_)) {
      merged.push(parameter)
    }
  }
  for parameter in updates {
    if parameter is AuthorizationToken(_) {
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
  event : @moq_lifecycle.RequestLifetimeEvent,
) -> Array[SessionAction] {
  let request = match self.requests.namespace_request(request_id) {
    Some(value) => value
    None => return []
  }
  let was_active = request.locally_initiated && request.core.state.is_accepted()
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
  request.core.state = Terminal
  request.ignore_late_bytes = true
  request.core.response_buffer.clear()
  let pending_ids = request.pending_updates.map(fn(pending) { pending.0 })
  request.pending_updates = []
  self.release_peer_update_ids(pending_ids)
  request.pending_local_update_id = None
  request.pending_local_update_parameters = []
  self.release_inbound_buffer(stream)
  self.router.clear_request_goaway_deadline(stream)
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
  let request = match self.requests.namespace_request(request_id) {
    Some(value) => value
    None => return Ok([])
  }
  if (request.locally_initiated && request.core.state.is_pending()) ||
    !request.core.response_buffer.is_empty() ||
    (request.locally_initiated && request.pending_local_update_id is Some(_)) ||
    self.has_inbound_buffer(stream) {
    return Err(UnexpectedPeerMessage)
  }
  guard self.advance_request_stream_route_lifetime(stream, PeerFin, true)
    is Some(_) else {
    return Ok([])
  }
  request.core.response_buffer.clear()
  self.release_inbound_buffer(stream)
  Ok([])
}
