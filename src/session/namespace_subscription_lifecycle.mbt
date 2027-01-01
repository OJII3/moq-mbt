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
  event : @lifecycle.RequestLifetimeEvent,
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
  event : @lifecycle.RequestLifetimeEvent,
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
