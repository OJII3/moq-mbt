///|
fn Session::receive_response(
  self : Session,
  request_id : RequestId,
  stream : StreamId,
  bytes : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  let request = match self.requests.track_request(request_id) {
    Some(value) => value
    None => return Ok([])
  }
  if request.core.lifetime.cancelled {
    if request.kind == Subscribing && request.track_alias is None {
      self.remember_cancelled_subscribe_alias(request_id, request, bytes)
    }
    return Ok([])
  }
  if request.core.lifetime.peer_send_closed {
    return Ok([])
  }
  if request.is_terminal() {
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
  let actions : Array[SessionAction] = []
  while true {
    let context = match (request.kind, request.is_accepted()) {
      (Publishing, false) => @protocol.RequestStreamFor(Publish)
      (Subscribing, true) if request.pending_local_update is Some(_) =>
        RequestStreamFor(RequestUpdate)
      _ => RequestStream
    }
    match
      self.decode_next_session_frame(request.core.response_buffer, context) {
      Err(error) => return Err(error)
      Ok(Incomplete(_)) => return Ok(actions)
      Ok(Invalid(error)) =>
        match
          self.track_properties_decode_malformed(
            request.track,
            error,
            Some(request_id),
            false,
          ) {
          Some(more) => {
            request.core.response_buffer.clear()
            actions.append(more)
            return Ok(actions)
          }
          None => return Err(Decode(error))
        }
      Ok(Complete(message, _)) => {
        if control_message_acknowledges_auth_tokens(message) {
          self.acknowledge_outbound_auth_tokens(stream)
        }
        let remainder = request.core.response_buffer.take_remainder()
        let frame_actions = match (request.kind, message) {
          (Publishing, RequestOk(response)) if !request.is_accepted() => {
            request.mark_accepted()
            request.parameters = without_fill_parameters(
              @protocol.merge_parameters(
                request.parameters,
                response.parameters,
              ),
            )
            request.forward = subscription_forward(request.parameters)
            let joining_location : @protocol.FetchLocation? = if request.forward {
              match subscription_largest_location(request.parameters) {
                Some((group_id, object_id)) =>
                  Some({ group: group_id, object: object_id, })
                None => None
              }
            } else {
              None
            }
            self.requests.insert_published_subscription(stream, {
              opened_stream_count: 0UL,
              open_stream_count: 0UL,
              parameters: request.parameters,
              pending_updates: [],
              pending_failure: None,
              resolved_filter: resolve_subscription_filter(
                request.parameters,
                self.requests.largest_published_location(request_id),
              ),
              resolved_range_filters: resolve_range_filters(
                request.parameters,
                request.properties,
              ),
              request_id,
              publisher_request_id: request_id,
              core: RequestCore::new(self.buffer_counter, Some(stream)),
              joining_location,
              forward: request.forward,
              object_timeout: resolve_delivery_timeout(
                request.properties,
                request.parameters,
                @protocol.track_property_object_delivery_timeout,
              ),
              subgroup_timeout: resolve_delivery_timeout(
                request.properties,
                request.parameters,
                @protocol.track_property_subgroup_delivery_timeout,
              ),
            })
            if request.forward && joining_location is None {
              self.add_pending_joining_location(request_id, stream)
            }
            let track_alias = match request.track_alias {
              Some(track_alias) => track_alias
              None => return Err(UnknownRequest)
            }
            self.emit_notice(
              Publish(
                LocalPublishAcceptedNotice(
                  request_id,
                  request.track,
                  track_alias,
                ),
              ),
            )
            []
          }
          (Subscribing, SubscribeOk(response)) if !request.is_accepted() =>
            match
              @protocol.unknown_mandatory_track_property(response.properties) {
              Err(_) => return Err(UnexpectedPeerMessage)
              Ok(Some(_)) => {
                let error = @protocol.RequestErrorMessage::unsupported_extension()
                let cancel_code = @protocol.stream_reset_cancelled
                let fill_actions = self.remove_fill_fetches(
                  request_id, cancel_code,
                )
                let early_actions = self.cleanup_early_data_for_request(
                  request_id,
                  request,
                  Some(cancel_code),
                )
                let cancel_actions = match
                  self.end_request_stream(stream, Cancel(cancel_code)) {
                  Ok(actions) => actions
                  Err(error) => return Err(error)
                }
                request.mark_terminal()
                self.emit_notice(
                  Subscribe(LocalSubscribeRejectedNotice(request_id, error)),
                )
                fill_actions + early_actions + cancel_actions
              }
              Ok(None) =>
                match track_supports_dynamic_groups(response.properties) {
                  None =>
                    self.end_session(
                      Local(@protocol.session_error_protocol_violation, b""),
                      Some(@protocol.session_error_protocol_violation),
                      b"",
                    )
                  Some(dynamic_groups) => {
                    if self.requests.track_alias_request(
                        TrackAlias(response.track_alias),
                      )
                      is Some(_) {
                      return Err(AliasInUse)
                    }
                    self.requests.register_track_alias(
                      request_id,
                      TrackAlias(response.track_alias),
                    )
                    request.dynamic_groups = dynamic_groups
                    let subscriber_parameters = request.parameters
                    request.parameters = response.parameters
                    request.forward = subscription_forward(request.parameters)
                    request.properties = response.properties
                    request.group_order = subscription_group_order(
                      subscriber_parameters,
                      response.properties,
                    )
                    request.object_timeout = resolve_delivery_timeout(
                      response.properties,
                      subscriber_parameters,
                      @protocol.track_property_object_delivery_timeout,
                    )
                    request.subgroup_timeout = resolve_delivery_timeout(
                      response.properties,
                      subscriber_parameters,
                      @protocol.track_property_subgroup_delivery_timeout,
                    )
                    self.update_desired_subscription_parameters(
                      request.track,
                      request.desired_parameters,
                    )
                    request.joining_location = match
                      subscription_largest_location(response.parameters) {
                      Some((group_id, object_id)) =>
                        Some({ group: group_id, object: object_id, })
                      None => None
                    }
                    let fill_actions = self.update_local_fill_range(
                      request_id,
                      request.track,
                      response.parameters,
                    )
                    request.mark_accepted()
                    self.emit_notice(
                      Subscribe(
                        LocalSubscribeEstablishedNotice(
                          request_id,
                          TrackAlias(response.track_alias),
                        ),
                      ),
                    )
                    let track_alias = TrackAlias(response.track_alias)
                    let datagram_actions = self.drain_early_datagrams_for_alias(
                      track_alias,
                    )
                    let early_actions = self.drain_early_object_streams_for_alias(
                      track_alias,
                    )
                    fill_actions + datagram_actions + early_actions
                  }
                }
            }
          (Publishing, RequestError(error)) if !request.is_accepted() => {
            request.mark_terminal()
            let fin_actions = self.request_local_fin_actions(stream)
            self.emit_notice(
              Publish(LocalPublishRejectedNotice(request_id, error)),
            )
            fin_actions
          }
          (Subscribing, RequestError(error)) if !request.is_accepted() => {
            request.mark_terminal()
            let fill_actions = self.remove_fill_fetches(request_id, error.code)
            let fin_actions = self.request_local_fin_actions(stream)
            let early_actions = self.cleanup_early_data_for_request(
              request_id,
              request,
              Some(1UL),
            )
            self.emit_notice(
              Subscribe(LocalSubscribeRejectedNotice(request_id, error)),
            )
            fill_actions + fin_actions + early_actions
          }
          (Publishing, RequestUpdate(update)) if request.is_accepted() =>
            match self.receive_peer_subscription_update(stream, update) {
              Ok(values) => values
              Err(error) => return Err(error)
            }
          (Subscribing, PublishStateNotify(notify)) if request.is_accepted() => {
            request.parameters = @protocol.merge_parameters(
              request.parameters,
              notify.parameters,
            )
            request.forward = subscription_forward(request.parameters)
            request.object_timeout = update_delivery_timeout(
              request.object_timeout,
              request.properties,
              notify.parameters,
              @protocol.track_property_object_delivery_timeout,
            )
            request.subgroup_timeout = update_delivery_timeout(
              request.subgroup_timeout,
              request.properties,
              notify.parameters,
              @protocol.track_property_subgroup_delivery_timeout,
            )
            self.emit_notice(
              Publish(PublishStateNotifyReceivedNotice(request_id, notify)),
            )
            []
          }
          (Subscribing, RequestOk(response)) if request.pending_local_update
            is Some(pending) => {
            let was_forwarding = request.forward
            let forwarding = subscription_forward(pending.effective_parameters)
            request.parameters = pending.effective_parameters
            request.desired_parameters = pending.desired_parameters
            request.forward = forwarding
            request.object_timeout = update_delivery_timeout(
              request.object_timeout,
              request.properties,
              pending.effective_parameters,
              @protocol.track_property_object_delivery_timeout,
            )
            request.subgroup_timeout = update_delivery_timeout(
              request.subgroup_timeout,
              request.properties,
              pending.effective_parameters,
              @protocol.track_property_subgroup_delivery_timeout,
            )
            self.update_desired_subscription_parameters(
              request.track,
              request.desired_parameters,
            )
            if !was_forwarding && forwarding {
              request.joining_location = match
                subscription_largest_location(response.parameters) {
                Some((group_id, object_id)) =>
                  Some({ group: group_id, object: object_id, })
                None => request.joining_location
              }
            }
            let fill_actions = if pending.fill is Some(fill) {
              let largest = match
                subscription_largest_location(response.parameters) {
                Some(value) => Some(value)
                None =>
                  match request.joining_location {
                    Some(location) => Some((location.group, location.object))
                    None => None
                  }
              }
              self.apply_update_fill_range(
                request_id,
                pending.request_id,
                request.track,
                fill,
                request.parameters,
                largest,
              )
            } else {
              []
            }
            request.pending_local_update = None
            self.emit_notice(
              Subscribe(
                LocalSubscriptionUpdateAcceptedNotice(
                  request_id,
                  pending.request_id,
                  response,
                ),
              ),
            )
            fill_actions
          }
          (Subscribing, RequestError(error)) if request.pending_local_update
            is Some(pending) => {
            request.pending_local_update = None
            request.update_failed = true
            let fill_actions = if pending.fill is Some(_) {
              self.remove_update_fill_fetch(
                request_id,
                pending.request_id,
                error.code,
              )
            } else {
              []
            }
            self.emit_notice(
              Subscribe(
                LocalSubscriptionUpdateRejectedNotice(
                  request_id,
                  pending.request_id,
                  error,
                ),
              ),
            )
            fill_actions
          }
          (Subscribing, PublishDone(message)) if request.is_accepted() =>
            match self.receive_publish_done(request_id, message) {
              Ok(values) => values
              Err(error) => return Err(error)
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
        if request.core.lifetime.cancelled {
          if request.kind == Subscribing && request.track_alias is None {
            self.remember_cancelled_subscribe_alias(
              request_id,
              request,
              remainder.to_bytes(),
            )
          }
          return Ok(actions)
        }
        if request.core.lifetime.peer_send_closed {
          return Ok(actions)
        }
        if request.is_terminal() {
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
fn Session::remember_cancelled_subscribe_alias(
  self : Session,
  request_id : RequestId,
  request : ClientRequest,
  bytes : Bytes,
) -> Unit {
  if buffer_limit_exceeded(
      request.core.response_buffer.length(),
      bytes.length(),
      self.config.request_stream_buffer_limit,
    ) {
    request.core.response_buffer.clear()
    return
  }
  match self.ensure_session_buffer_budget(bytes.length()) {
    Ok(_) => ()
    Err(_) => {
      request.core.response_buffer.clear()
      return
    }
  }
  request.core.response_buffer.append(bytes)
  match decode_next_control_frame(request.core.response_buffer, RequestStream) {
    Incomplete(_) => ()
    Invalid(_) => request.core.response_buffer.clear()
    Complete(SubscribeOk(response), _) => {
      if self.requests.track_alias_request(TrackAlias(response.track_alias))
        is None {
        let track_alias = TrackAlias(response.track_alias)
        self.requests.register_track_alias(request_id, track_alias)
        self.drop_early_datagrams_for_alias(track_alias)
        ignore(
          self.stop_early_object_streams_for_alias(
            track_alias,
            request_id,
            None,
          ),
        )
      }
      request.core.response_buffer.clear()
    }
    Complete(_, _) => request.core.response_buffer.clear()
  }
}

///|
fn Session::receive_publish_done(
  self : Session,
  request_id : RequestId,
  message : @protocol.PublishDoneMessage,
) -> Result[Array[SessionAction], SessionError] {
  let request = match self.requests.track_request(request_id) {
    Some(value) => value
    None => return Ok([])
  }
  if !request.is_accepted() ||
    request.is_terminal() ||
    !request.object_drain.can_begin(message) ||
    (request.update_failed && message.code != 8UL) ||
    (!request.update_failed && message.code == 8UL) {
    return Err(UnexpectedPeerMessage)
  }
  request.mark_terminal()
  request.pending_local_update = None
  let drain_timeout = self.publish_done_drain_timeout(request)
  let now_ms : UInt64? = if self.clock.initialized {
    Some(self.current_time())
  } else {
    None
  }
  let deadline = request.object_drain.begin(message, drain_timeout, now_ms)
  self.deadlines.set(PublishDoneDrain(request_id), deadline)
  let fin_actions = match request.core.stream {
    Some(stream) => self.request_local_fin_actions(stream)
    None => []
  }
  let (ready_done, fill_actions) = self.take_ready_publish_done(request_id)
  match ready_done {
    Some(done) => {
      self.emit_notice(Publish(PublishDoneNotice(request_id, done)))
      Ok(fill_actions + fin_actions)
    }
    None => Ok(fill_actions + fin_actions)
  }
}

///|
fn track_supports_dynamic_groups(properties : Bytes) -> Bool? {
  match
    @protocol.find_track_property_varint(
      properties, @protocol.track_property_dynamic_groups,
    ) {
    Ok(Some(value)) => if value > 1UL { None } else { Some(value == 1UL) }
    Ok(None) => Some(false)
    Err(_) => None
  }
}

///|
fn Session::note_request_object_stream_opened(
  self : Session,
  request_id : RequestId,
) -> Result[Unit, SessionError] {
  match self.requests.track_request(request_id) {
    Some(request) => request.object_drain.note_stream_open()
    None => Ok(())
  }
}

///|
fn Session::note_request_object_stream_closed(
  self : Session,
  request_id : RequestId,
) -> Unit {
  match self.requests.track_request(request_id) {
    Some(request) => request.object_drain.note_stream_closed()
    None => ()
  }
}

///|
fn Session::take_ready_publish_done(
  self : Session,
  request_id : RequestId,
) -> (@protocol.PublishDoneMessage?, Array[SessionAction]) {
  let request = match self.requests.track_request(request_id) {
    Some(value) => value
    None => return (None, [])
  }
  match request.object_drain.take_ready_done() {
    Some(message) => {
      self.deadlines.clear_key(PublishDoneDrain(request_id))
      match request.track_alias {
        Some(track_alias_value) if self.requests.track_alias_request(
            track_alias_value,
          ) ==
          Some(request_id) => {
          self.requests.clear_track_alias(request_id)
          self.drop_early_datagrams_for_alias(track_alias_value)
          ignore(
            self.stop_early_object_streams_for_alias(
              track_alias_value,
              request_id,
              None,
            ),
          )
        }
        _ => ()
      }
      let stop_actions = self.stop_open_fill_fetches_on_publish_done(request_id)
      self.discard_unopened_fill_fetches(request_id)
      (Some(message), stop_actions)
    }
    None => (None, [])
  }
}

///|
/// Release received PUBLISH_DONE notices whose drain timer has expired. The
/// first `Clock` event after an unclocked PUBLISH_DONE arms the deferred
/// deadline, and an expired drain stops any remaining Object Streams for the
/// subscription (Draft 22 §9.9).
fn Session::expire_publish_done_drains(
  self : Session,
  arm_deferred : Bool,
) -> Array[SessionAction] {
  let now_ms = self.clock.now_ms
  if arm_deferred {
    for (request_id, request) in self.requests.all_track_requests() {
      if request.object_drain.pending_done is Some(_) &&
        !self.deadlines.has(PublishDoneDrain(request_id)) &&
        request.object_drain.pending_done_timeout_ms > 0UL {
        self.deadlines.set(
          PublishDoneDrain(request_id),
          Some(
            @primitives.deadline_after(
              now_ms,
              request.object_drain.pending_done_timeout_ms,
            ),
          ),
        )
      }
    }
  }
  let expired : Array[RequestId] = []
  for key in self.deadlines.expired(now_ms) {
    match key {
      PublishDoneDrain(request_id) => expired.push(request_id)
      _ => ()
    }
  }
  let actions : Array[SessionAction] = []
  for request_id in expired {
    self.deadlines.clear_key(PublishDoneDrain(request_id))
    match self.requests.track_request(request_id) {
      Some(request) =>
        if request.object_drain.pending_done is Some(_) {
          request.object_drain.pending_done_expired = true
          let (done, stop_actions) = self.take_ready_publish_done(request_id)
          match done {
            Some(done) => {
              actions.append(stop_actions)
              actions.append(
                self.cancel_incoming_object_streams(
                  request_id, delivery_timeout_error_code,
                ),
              )
              self.emit_notice(Publish(PublishDoneNotice(request_id, done)))
            }
            None => ()
          }
        }
      None => ()
    }
  }
  actions
}
