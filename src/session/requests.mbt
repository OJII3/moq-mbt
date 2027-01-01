///|
#derive(Eq)
priv enum ClientRequestKind {
  Publishing
  Subscribing
}

///|
priv struct ClientRequest {
  kind : ClientRequestKind
  track : @protocol.TrackName
  locally_initiated : Bool
  mut track_alias : TrackAlias?
  core : RequestCore
  mut dynamic_groups : Bool
  object_drain : ObjectDrain
  mut parameters : Array[@protocol.MessageParameter]
  mut desired_parameters : Array[@protocol.MessageParameter]
  mut forward : Bool
  mut properties : Bytes
  mut group_order : @protocol.FetchGroupOrder
  mut object_timeout : UInt64
  mut subgroup_timeout : UInt64
  mut joining_location : @protocol.FetchLocation?
  mut pending_local_update : PendingSubscriptionUpdate?
  mut update_failed : Bool
  fill_parameters : Array[@protocol.MessageParameter]?
  namespace_publisher : Bool
}

///|
fn subscription_group_order(
  parameters : Array[@protocol.MessageParameter],
  track_properties : Bytes,
) -> @protocol.FetchGroupOrder {
  match @protocol.effective_group_order(parameters, track_properties) {
    Ok(order) => order
    Err(_) => Ascending
  }
}

///|
priv struct ObjectDrain {
  mut state : @lifecycle.ObjectDrainState
  mut pending_done : @protocol.PublishDoneMessage?
  mut pending_done_deadline : UInt64?
  mut pending_done_expired : Bool
  mut pending_done_timeout_ms : UInt64
}

///|
fn ClientRequest::is_accepted(self : ClientRequest) -> Bool {
  self.core.is_accepted()
}

///|
fn ClientRequest::is_terminal(self : ClientRequest) -> Bool {
  self.core.is_terminal()
}

///|
fn ClientRequest::is_active(self : ClientRequest) -> Bool {
  self.core.is_accepted()
}

///|
fn ClientRequest::is_fully_terminal(self : ClientRequest) -> Bool {
  self.is_terminal() && !self.object_drain.has_pending_done()
}

///|
fn ClientRequest::mark_accepted(self : ClientRequest) -> Unit {
  self.core.mark_accepted()
}

///|
fn ClientRequest::mark_terminal(self : ClientRequest) -> Unit {
  self.core.mark_terminal()
}

///|
fn ClientRequest::has_active_work(self : ClientRequest) -> Bool {
  !self.is_terminal() ||
  self.object_drain.has_work() ||
  self.pending_local_update is Some(_)
}

///|
fn ClientRequest::can_receive_object_data(self : ClientRequest) -> Bool {
  self.kind == Subscribing &&
  (
    self.is_accepted() ||
    (self.is_terminal() && self.object_drain.has_pending_done())
  ) &&
  !self.core.lifetime.cancelled &&
  !self.update_failed &&
  self.forward
}

///|
fn ObjectDrain::counters(self : ObjectDrain) -> @lifecycle.ObjectDrainCounters {
  self.state.counters()
}

///|
fn ObjectDrain::has_work(self : ObjectDrain) -> Bool {
  self.counters().has_work(self.pending_done is Some(_))
}

///|
fn ObjectDrain::has_pending_done(self : ObjectDrain) -> Bool {
  self.pending_done is Some(_)
}

///|
fn ObjectDrain::note_stream_open(
  self : ObjectDrain,
) -> Result[Unit, SessionError] {
  match self.state.note_open() {
    Ok(next) => {
      self.state = next
      Ok(())
    }
    Err(_) => Err(ObjectStreamCountExhausted)
  }
}

///|
fn ObjectDrain::begin(
  self : ObjectDrain,
  done : @protocol.PublishDoneMessage,
  timeout_ms : UInt64,
  now_ms : UInt64?,
) -> Unit {
  self.pending_done = Some(done)
  self.pending_done_expired = false
  self.pending_done_timeout_ms = timeout_ms
  self.pending_done_deadline = match (now_ms, timeout_ms) {
    (Some(now), duration) if duration > 0UL =>
      Some(@primitives.deadline_after(now, duration))
    _ => None
  }
}

///|
fn ObjectDrain::cancel(self : ObjectDrain) -> Unit {
  self.pending_done = None
  self.pending_done_deadline = None
  self.pending_done_expired = false
  self.pending_done_timeout_ms = 0UL
}

///|
fn ObjectDrain::note_stream_closed(self : ObjectDrain) -> Unit {
  match self.state.note_close() {
    Ok(next) => self.state = next
    Err(_) => ()
  }
}

///|
fn ObjectDrain::can_observe_stream(self : ObjectDrain) -> Bool {
  match self.pending_done {
    Some(done) => self.state.can_observe_stream(done.stream_count)
    None => true
  }
}

///|
fn ObjectDrain::can_begin(
  self : ObjectDrain,
  done : @protocol.PublishDoneMessage,
) -> Bool {
  self.state.can_begin(done.stream_count)
}

///|
fn ObjectDrain::take_ready_done(
  self : ObjectDrain,
) -> @protocol.PublishDoneMessage? {
  match self.pending_done {
    Some(done) if self.pending_done_expired ||
      self.state.ready(done.stream_count) => {
      self.pending_done = None
      self.pending_done_deadline = None
      self.pending_done_expired = false
      self.pending_done_timeout_ms = 0UL
      Some(done)
    }
    _ => None
  }
}

///|
priv struct PendingSubscriptionUpdate {
  request_id : RequestId
  effective_parameters : Array[@protocol.MessageParameter]
  desired_parameters : Array[@protocol.MessageParameter]
  location_filter_updated : Bool
  range_filter_updated : Bool
  fill : Array[@protocol.MessageParameter]?
}

///|
priv struct InboundSubscription {
  request_id : RequestId
  track : @protocol.TrackName
  mut publisher_request_id : RequestId?
  parameters : Array[@protocol.MessageParameter]
  core : RequestCore
  mut group_order : @protocol.FetchGroupOrder
}

///|
/// Allocate the next Request ID for this session's role. The allocator owns the
/// cursor and parity, so a parity mismatch cannot occur and exhaustion returns
/// `RequestIdExhausted` without advancing the cursor.
fn Session::allocate_request_id(
  self : Session,
) -> Result[RequestId, SessionError] {
  let request_id = RequestId(self.request_ids.peek())
  match self.request_ids.allocate() {
    Ok(next) => {
      self.request_ids = next
      Ok(request_id)
    }
    Err(_) => Err(RequestIdExhausted)
  }
}

///|
priv enum SubscriptionPublisherKind {
  LocalPublish
  PeerPublication
  InboundSubscription
}

///|
priv struct SubscriptionPublisher {
  subscription_request_id : RequestId
  publisher_request_id : RequestId
  kind : SubscriptionPublisherKind
}

///|
fn SubscriptionPublisher::local_publish(self : SubscriptionPublisher) -> Bool {
  match self.kind {
    InboundSubscription => false
    _ => true
  }
}

///|
fn Session::subscription_stream_publisher(
  self : Session,
  subscription_stream : StreamId,
) -> SubscriptionPublisher? {
  match self.router.owner(subscription_stream) {
    Some(owner) =>
      match owner.family() {
        InboundSubscriptionFamily =>
          match self.requests.inbound_subscription(subscription_stream) {
            Some(inbound) =>
              match inbound.publisher_request_id {
                Some(publisher_request_id) =>
                  Some({
                    subscription_request_id: inbound.request_id,
                    publisher_request_id,
                    kind: InboundSubscription,
                  })
                None => None
              }
            None => None
          }
        TrackRequestFamily => {
          let request_id = owner.request_id()
          Some({
            subscription_request_id: request_id,
            publisher_request_id: request_id,
            kind: if owner.is_peer_publication() {
              PeerPublication
            } else {
              LocalPublish
            },
          })
        }
        _ => None
      }
    None => None
  }
}

///|
fn Session::active_subscription_publisher(
  self : Session,
  subscription_stream : StreamId,
) -> Result[SubscriptionPublisher, SessionError] {
  let publisher = match
    self.subscription_stream_publisher(subscription_stream) {
    Some(value) => value
    None => return Err(UnknownStream)
  }
  match publisher.kind {
    InboundSubscription => {
      let inbound = match
        self.requests.inbound_subscription(subscription_stream) {
        Some(value) => value
        None => return Err(UnknownStream)
      }
      if !inbound.core.state.is_accepted() {
        return Err(SubscriptionNotAccepted)
      }
    }
    LocalPublish | PeerPublication => {
      let request = match
        self.requests.track_request(publisher.publisher_request_id) {
        Some(value) => value
        None => return Err(UnknownStream)
      }
      if request.kind != Publishing ||
        !request.is_accepted() ||
        request.is_terminal() {
        return Err(SubscriptionNotAccepted)
      }
    }
  }
  Ok(publisher)
}

///|
fn Session::subscription_is_active(self : Session, stream : StreamId) -> Bool {
  let publisher = match self.subscription_stream_publisher(stream) {
    Some(value) => value
    None => return false
  }
  let active = match publisher.kind {
    InboundSubscription =>
      match self.requests.inbound_subscription(stream) {
        Some(inbound) => inbound.core.state.is_accepted()
        None => false
      }
    LocalPublish =>
      match self.requests.track_request(publisher.publisher_request_id) {
        Some(request) => request.kind == Publishing && request.is_active()
        None => false
      }
    PeerPublication => false
  }
  if !active {
    return false
  }
  match self.requests.published_subscription(stream) {
    Some(subscription) => subscription.forward
    None => true
  }
}

///|
fn Session::receive_request(
  self : Session,
  stream : StreamId,
  bytes : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  match self.router.owner(stream) {
    Some(owner) =>
      if owner.is_inbound_request() {
        self.receive_peer_request(stream, bytes)
      } else {
        match owner.family() {
          NamespaceSubscriptionFamily =>
            self.receive_namespace_subscription_response(
              owner.request_id(),
              stream,
              bytes,
            )
          NamespaceRequestFamily =>
            self.receive_namespace_response(owner.request_id(), stream, bytes)
          FetchFamily =>
            self.receive_fetch_response(owner.request_id(), stream, bytes)
          TrackStatusRequestFamily =>
            self.receive_track_status_response(
              owner.request_id(),
              stream,
              bytes,
            )
          SubscribeTracksRequestFamily =>
            self.receive_subscribe_tracks_response(
              owner.request_id(),
              stream,
              bytes,
            )
          TrackRequestFamily =>
            if owner.is_peer_publication() {
              self.receive_publication_message(
                owner.request_id(),
                stream,
                bytes,
              )
            } else {
              self.receive_response(owner.request_id(), stream, bytes)
            }
          InboundSubscriptionFamily
          | PublishedSubscriptionFamily
          | InboundNamespaceSubscriptionFamily
          | InboundSubscribeTracksFamily
          | InboundTrackStatusFamily => self.receive_peer_request(stream, bytes)
        }
      }
    None => self.receive_peer_request(stream, bytes)
  }
}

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
            self.requests.track_requests.published_subscriptions[stream] = {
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
            }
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
                let cancel_actions = self.end_request_stream(
                  stream,
                  Cancel(cancel_code),
                )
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
                    self.requests.track_requests.aliases[TrackAlias(
                      response.track_alias,
                    )] = request_id
                    request.track_alias = Some(TrackAlias(response.track_alias))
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
        self.requests.track_requests.aliases[track_alias] = request_id
        request.track_alias = Some(track_alias)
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
  request.object_drain.begin(message, drain_timeout, now_ms)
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
      match request.track_alias {
        Some(track_alias_value) if self.requests.track_alias_request(
            track_alias_value,
          ) ==
          Some(request_id) => {
          self.requests.track_requests.aliases.remove(track_alias_value)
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
      request.track_alias = None
      let stop_actions = self.stop_open_fill_fetches_on_publish_done(request_id)
      self.discard_unopened_fill_fetches(request_id)
      (Some(message), stop_actions)
    }
    None => (None, [])
  }
}

///|
/// Earliest pending PUBLISH_DONE drain deadline, or `earliest` when none is
/// earlier.
fn Session::earliest_publish_done_deadline(
  self : Session,
  earliest : UInt64?,
) -> UInt64? {
  let mut result = earliest
  for (_, request) in self.requests.track_requests.requests {
    match request.object_drain.pending_done_deadline {
      Some(deadline) =>
        result = match result {
          Some(current) =>
            Some(if deadline < current { deadline } else { current })
          None => Some(deadline)
        }
      None => ()
    }
  }
  result
}

///|
/// Release received PUBLISH_DONE notices whose drain timer has expired. The
/// first `Clock` event after an unclocked PUBLISH_DONE arms the deferred
/// deadline, and an expired drain stops any remaining Object Streams for the
/// subscription (Draft 22 §9.9).
fn Session::expire_publish_done_drains(self : Session) -> Array[SessionAction] {
  let now_ms = self.clock.now_ms
  let expired : Array[RequestId] = []
  for (request_id, request) in self.requests.track_requests.requests {
    if request.object_drain.pending_done is Some(_) {
      if request.object_drain.pending_done_deadline is None &&
        request.object_drain.pending_done_timeout_ms > 0UL {
        request.object_drain.pending_done_deadline = Some(
          @primitives.deadline_after(
            now_ms,
            request.object_drain.pending_done_timeout_ms,
          ),
        )
      }
      match request.object_drain.pending_done_deadline {
        Some(deadline) if @primitives.deadline_reached(now_ms, deadline) =>
          expired.push(request_id)
        _ => ()
      }
    }
  }
  let actions : Array[SessionAction] = []
  for request_id in expired {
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

///|
/// Allocates the next unused Track Alias for a future local PUBLISH without
/// creating a request record. Pass the alias to `publish_track` later.
pub fn Session::allocate_track_alias(
  self : Session,
) -> Result[TrackAlias, SessionError] {
  match self.ensure_new_request_allowed() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if !self.lifecycle.handshake_complete() {
    return Err(HandshakeNotComplete)
  }
  let allocation = @lifecycle.allocate_track_alias(
    self.requests.track_requests.next_track_alias,
    self.track_aliases_in_use(),
  )
  self.requests.track_requests.next_track_alias = allocation.next
  Ok(TrackAlias(allocation.track_alias))
}

///|
/// IDs are shared across request families and increase by two, preserving the
/// session role's parity (even for clients, odd for servers).
/// `initial_group_id` seeds the track's Group ID cursor. Republishing a track
/// that a relay may still remember requires the saved `next_group_id` cursor or
/// an epoch-derived seed.
#warnings("-unused_default_value")
/// @effects-api
fn Session::publish_track(
  self : Session,
  track : @protocol.TrackName,
  track_alias : TrackAlias,
  initial_group_id~ : UInt64 = 0UL,
  properties~ : Bytes = b"",
  parameters~ : Array[@protocol.MessageParameter] = [],
) -> Result[(RequestId, Array[SessionAction]), SessionError] {
  match self.ensure_new_request_allowed() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if track.is_reserved_namespace() {
    return Err(ReservedNamespace)
  }
  match @protocol.unknown_mandatory_track_property(properties) {
    Err(_) => return Err(InvalidTrackProperties)
    Ok(Some(kind)) => return Err(UnknownMandatoryTrackProperty(kind))
    Ok(None) => ()
  }
  match @protocol.validate_track_properties(properties) {
    Ok(_) => ()
    Err(_) => return Err(InvalidTrackProperties)
  }
  if !self.lifecycle.handshake_complete() {
    return Err(HandshakeNotComplete)
  }
  for (_, request) in self.requests.track_requests.requests {
    if request.kind == Publishing &&
      !request.is_terminal() &&
      request.track_alias == Some(track_alias) {
      return Err(AliasInUse)
    }
  }
  let dynamic_groups = match track_supports_dynamic_groups(properties) {
    Some(value) => value
    None => return Err(InvalidTrackProperties)
  }
  if range_filters_invalid(parameters, self.peer_max_filter_ranges) {
    return Err(InvalidFilter)
  }
  match self.validate_outbound_parameters(parameters) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let request_id = match self.allocate_request_id() {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  self.requests.track_requests.requests[request_id] = {
    kind: Publishing,
    properties,
    track,
    locally_initiated: true,
    track_alias: Some(track_alias),
    core: RequestCore::new(self.buffer_counter, None),
    dynamic_groups,
    object_drain: {
      state: @lifecycle.ObjectDrainState::new(),
      pending_done: None,
      pending_done_deadline: None,
      pending_done_expired: false,
      pending_done_timeout_ms: 0UL,
    },
    parameters,
    desired_parameters: [],
    forward: subscription_forward(parameters),
    group_order: subscription_group_order(parameters, properties),
    object_timeout: resolve_delivery_timeout(
      properties, parameters, @protocol.track_property_object_delivery_timeout,
    ),
    subgroup_timeout: resolve_delivery_timeout(
      properties, parameters, @protocol.track_property_subgroup_delivery_timeout,
    ),
    joining_location: None,
    pending_local_update: None,
    update_failed: false,
    fill_parameters: None,
    namespace_publisher: false,
  }
  self.requests.track_requests.raise_group_id_cursor(track, initial_group_id)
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
fn Session::subscribe_track(
  self : Session,
  track : @protocol.TrackName,
  parameters~ : Array[@protocol.MessageParameter] = [],
) -> Result[(RequestId, Array[SessionAction]), SessionError] {
  match self.start_subscription_request(track, parameters) {
    Ok((request_id, actions)) => {
      match self.requests.track_request(request_id) {
        Some(request) =>
          self.remember_desired_subscription(track, request.desired_parameters)
        None => ()
      }
      Ok((request_id, actions))
    }
    Err(error) => Err(error)
  }
}

///|
fn Session::start_subscription_request(
  self : Session,
  track : @protocol.TrackName,
  parameters : Array[@protocol.MessageParameter],
) -> Result[(RequestId, Array[SessionAction]), SessionError] {
  match self.ensure_new_request_allowed() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if track.is_reserved_namespace() {
    return Err(ReservedNamespace)
  }
  if !self.lifecycle.handshake_complete() {
    return Err(HandshakeNotComplete)
  }
  if range_filters_invalid(parameters, self.peer_max_filter_ranges) {
    return Err(InvalidFilter)
  }
  match self.validate_outbound_parameters(parameters) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let desired_parameters = match
    self.desired_subscription_parameters(parameters) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  let request_id = match self.allocate_request_id() {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  self.requests.track_requests.requests[request_id] = {
    kind: Subscribing,
    properties: b"",
    track,
    locally_initiated: true,
    track_alias: None,
    core: RequestCore::new(self.buffer_counter, None),
    dynamic_groups: false,
    object_drain: {
      state: @lifecycle.ObjectDrainState::new(),
      pending_done: None,
      pending_done_deadline: None,
      pending_done_expired: false,
      pending_done_timeout_ms: 0UL,
    },
    parameters,
    desired_parameters,
    forward: subscription_forward(parameters),
    group_order: subscription_group_order(parameters, b""),
    object_timeout: resolve_delivery_timeout(
      b"", parameters, @protocol.track_property_object_delivery_timeout,
    ),
    subgroup_timeout: resolve_delivery_timeout(
      b"", parameters, @protocol.track_property_subgroup_delivery_timeout,
    ),
    joining_location: None,
    pending_local_update: None,
    update_failed: false,
    fill_parameters: fill_parameter_list(parameters),
    namespace_publisher: false,
  }
  if fill_parameter_list(parameters) is Some(fill) {
    self.register_fill_fetch(
      request_id,
      request_id,
      track,
      fetch_location(0UL, 0UL),
      fetch_location(0xffffffffffffffffUL, 0UL),
      true,
      without_fill_parameters(@protocol.merge_parameters(parameters, fill)),
    )
  }
  Ok(
    (
      request_id,
      self.finish_actions([OpenStream(Bidirectional, Request(request_id))]),
    ),
  )
}

///|
/// The response direction remains open for SUBSCRIBE_OK, Objects, and
/// PUBLISH_DONE. Calling this more than once has no effect.
/// @effects-api
fn Session::finish_subscription_updates(
  self : Session,
  request_id : RequestId,
) -> Result[Array[SessionAction], SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  guard self.requests.track_request(request_id) is Some(request) else {
    return Err(UnknownRequest)
  }
  if request.kind != Subscribing {
    return Err(SubscriptionNotAccepted)
  }
  if request.core.lifetime.local_send_closed {
    return Ok([])
  }
  if request.is_terminal() {
    return Err(SubscriptionNotAccepted)
  }
  guard request.core.stream is Some(stream) else {
    return Err(SubscriptionNotAccepted)
  }
  Ok(self.finish_actions(self.request_local_fin_actions(stream)))
}

///|
/// Cancelling a local namespace subscription closes its request direction with
/// FIN and sends STOP_SENDING (Draft 22 §4.2, §6.4.2.3). A FIN on a
/// SUBSCRIBE_NAMESPACE stream ends discovery as though each active namespace
/// received NAMESPACE_DONE. Track subscriptions may use FIN only to finish
/// their update direction (Draft 22 §6.4.2.2). Repeating cancellation after
/// termination is a no-op.
/// @effects-api
fn Session::cancel_request(
  self : Session,
  request_id : RequestId,
) -> Result[Array[SessionAction], SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match self.requests.fetch_record(request_id) {
    Some(fetch) if fetch.locally_initiated && !fetch.fill =>
      return self.cancel_fetch(request_id)
    _ => ()
  }
  match self.requests.track_request(request_id) {
    Some(request) => return self.cancel_track_request(request_id, request)
    None => ()
  }
  match self.requests.namespace_request(request_id) {
    Some(request) => return self.cancel_namespace_request(request)
    None => ()
  }
  if self.requests.namespace_subscription(request_id) is Some(_) {
    return self.cancel_namespace_subscription(request_id)
  }
  match self.requests.track_status_request(request_id) {
    Some(request) => return self.cancel_track_status_request(request)
    None => ()
  }
  match self.requests.subscribe_tracks_request(request_id) {
    Some(request) => return self.cancel_subscribe_tracks_request(request)
    None => ()
  }
  match self.router.peer_request_stream(request_id) {
    Some(stream) => {
      let actions = match self.router.owner(stream) {
        Some(owner) if owner.family() == InboundNamespaceSubscriptionFamily =>
          self.end_inbound_namespace_subscription(stream, Cancel(1UL))
        _ => self.end_request_stream(stream, Cancel(1UL))
      }
      Ok(self.finish_actions(actions))
    }
    None => Err(UnknownRequest)
  }
}

///|
fn Session::cancel_track_request(
  self : Session,
  request_id : RequestId,
  request : ClientRequest,
) -> Result[Array[SessionAction], SessionError] {
  self.cancel_track_request_with_code(request_id, request, 1UL)
}

///|
/// Cancels a track request using the given stream reset code (1 for an
/// application cancel, or MALFORMED_TRACK when the Track is malformed).
fn Session::cancel_track_request_with_code(
  self : Session,
  request_id : RequestId,
  request : ClientRequest,
  code : UInt64,
) -> Result[Array[SessionAction], SessionError] {
  if request.kind == Subscribing && request.locally_initiated {
    if !self.has_other_local_subscription_for_track(request_id, request.track) {
      self.forget_desired_subscription(request.track)
    }
  }
  let publisher_pending_publish_done = match request.core.stream {
    Some(stream) => self.has_pending_publish_done(stream)
    None => false
  }
  let fill_actions = self.remove_fill_fetches(request_id, code)
  if request.core.lifetime.cancelled ||
    (request.is_fully_terminal() && !publisher_pending_publish_done) {
    if fill_actions.is_empty() {
      return Ok([])
    }
    return Ok(self.finish_actions(fill_actions))
  }
  match request.core.stream {
    Some(stream) =>
      Ok(
        self.finish_actions(
          fill_actions + self.end_request_stream(stream, Cancel(code)),
        ),
      )
    None => {
      request.mark_terminal()
      request.core.lifetime = request.core.lifetime.advance(Cancel(code), false)
      request.core.response_buffer.clear()
      request.pending_local_update = None
      let early_actions = self.cleanup_early_data_for_request(
        request_id,
        request,
        Some(code),
      )
      Ok(self.finish_actions(fill_actions + early_actions))
    }
  }
}

///|
fn Session::has_other_local_subscription_for_track(
  self : Session,
  excluded : RequestId,
  track : @protocol.TrackName,
) -> Bool {
  for (request_id, candidate) in self.requests.track_requests.requests {
    if request_id != excluded &&
      candidate.kind == Subscribing &&
      candidate.locally_initiated &&
      !candidate.is_terminal() &&
      candidate.track == track {
      return true
    }
  }
  false
}

///|
fn Session::cancel_namespace_request(
  self : Session,
  request : NamespaceRequest,
) -> Result[Array[SessionAction], SessionError] {
  if request.core.lifetime.cancelled || request.core.state.is_terminal() {
    return Ok([])
  }
  match request.core.stream {
    Some(stream) =>
      Ok(self.finish_actions(self.end_request_stream(stream, Cancel(1UL))))
    None => {
      request.core.state = Terminal
      request.core.lifetime = request.core.lifetime.advance(Cancel(1UL), false)
      Ok(self.finish_actions([]))
    }
  }
}

///|
fn Session::cancel_track_status_request(
  self : Session,
  request : TrackStatusRequest,
) -> Result[Array[SessionAction], SessionError] {
  match request.core.stream {
    Some(stream) =>
      Ok(self.finish_actions(self.end_request_stream(stream, Cancel(1UL))))
    None => {
      request.core.state = Terminal
      request.core.lifetime = request.core.lifetime.advance(Cancel(1UL), false)
      Ok(self.finish_actions([]))
    }
  }
}

///|
fn Session::cancel_subscribe_tracks_request(
  self : Session,
  request : SubscribeTracksRequest,
) -> Result[Array[SessionAction], SessionError] {
  match request.core.stream {
    Some(stream) =>
      Ok(self.finish_actions(self.end_request_stream(stream, Cancel(1UL))))
    None => {
      request.core.state = Terminal
      request.core.lifetime = request.core.lifetime.advance(Cancel(1UL), false)
      Ok(self.finish_actions([]))
    }
  }
}

///|
fn Session::end_request_stream(
  self : Session,
  stream : StreamId,
  event : @lifecycle.RequestLifetimeEvent,
) -> Array[SessionAction] {
  self.release_outbound_auth_tokens_on_stream(stream)
  let actions = match self.router.owner(stream) {
    Some(owner) =>
      match owner.family() {
        TrackStatusRequestFamily => {
          self.router.clear_request_goaway_deadline(stream)
          self.end_track_status_local_request(stream, owner.request_id(), event)
        }
        InboundTrackStatusFamily => {
          self.router.clear_request_goaway_deadline(stream)
          self.end_inbound_track_status_request(stream, event)
        }
        SubscribeTracksRequestFamily => {
          self.router.clear_request_goaway_deadline(stream)
          self.end_subscribe_tracks_local_request(
            stream,
            owner.request_id(),
            event,
          )
        }
        InboundSubscribeTracksFamily => {
          self.router.clear_request_goaway_deadline(stream)
          self.end_inbound_subscribe_tracks_request(stream, event)
        }
        FetchFamily => {
          self.router.clear_request_goaway_deadline(stream)
          self.end_fetch_request_stream(stream, owner.request_id(), event)
        }
        InboundSubscriptionFamily => {
          self.router.clear_request_goaway_deadline(stream)
          self.end_inbound_subscription(stream, event)
        }
        InboundNamespaceSubscriptionFamily => {
          self.clear_namespace_goaway_deadline_unless_peer_reset(stream, event)
          self.end_inbound_namespace_subscription(stream, event)
        }
        NamespaceSubscriptionFamily => {
          self.clear_namespace_goaway_deadline_unless_peer_reset(stream, event)
          self.end_namespace_subscription(stream, owner.request_id(), event)
        }
        NamespaceRequestFamily => {
          self.clear_namespace_goaway_deadline_unless_peer_reset(stream, event)
          self.end_namespace_request(stream, owner.request_id(), event)
        }
        TrackRequestFamily => {
          self.router.clear_request_goaway_deadline(stream)
          self.end_track_request_stream(stream, owner.request_id(), event)
        }
        PublishedSubscriptionFamily => {
          self.router.clear_request_goaway_deadline(stream)
          []
        }
      }
    None => {
      self.router.clear_request_goaway_deadline(stream)
      []
    }
  }
  self.refresh_request_stream_route(stream)
  actions
}

///|
fn Session::clear_namespace_goaway_deadline_unless_peer_reset(
  self : Session,
  stream : StreamId,
  event : @lifecycle.RequestLifetimeEvent,
) -> Unit {
  match event {
    PeerReset(_) => ()
    _ => self.router.clear_request_goaway_deadline(stream)
  }
}

///|
fn Session::end_fetch_request_stream(
  self : Session,
  stream : StreamId,
  request_id : RequestId,
  event : @lifecycle.RequestLifetimeEvent,
) -> Array[SessionAction] {
  let fetch = match self.requests.fetch_record(request_id) {
    Some(value) => value
    None => return []
  }
  let update = match
    self.transition_request_stream_route_lifetime(stream, event, true) {
    Some(value) => value
    None => return []
  }
  let effects = update.actions
  if !effects.abort_send && !effects.stop_receiving && !effects.notify_end {
    return []
  }
  let code = fetch.core.lifetime.cancel_error_code.unwrap_or(1UL)
  let actions = lifetime_transition_actions(stream, update)
  let notice = if fetch.locally_initiated {
    Fetch(LocalFetchCancelledNotice(request_id, code))
  } else {
    Fetch(
      PeerFetchCancelledNotice(InboundRequest::new(request_id, stream), code),
    )
  }
  self.terminate_fetch(
    fetch,
    actions,
    Some(notice),
    if fetch.locally_initiated {
      StopFetchData(code)
    } else {
      AbortFetchData(code)
    },
  )
}

///|
fn Session::end_track_request_stream(
  self : Session,
  stream : StreamId,
  request_id : RequestId,
  event : @lifecycle.RequestLifetimeEvent,
) -> Array[SessionAction] {
  let request = match self.requests.track_request(request_id) {
    Some(value) => value
    None => return []
  }
  let publisher_pending_publish_done = self.has_pending_publish_done(stream)
  if request.is_fully_terminal() &&
    !publisher_pending_publish_done &&
    !request.core.lifetime.cancelled {
    guard self.advance_request_stream_route_lifetime(stream, event, true)
      is Some(_) else {
      return []
    }
    self.refresh_request_stream_route(stream)
    return self.remove_fill_fetches(request_id, 1UL)
  }
  let update = match
    self.transition_request_stream_route_lifetime(stream, event, true) {
    Some(value) => value
    None => return []
  }
  let effects = update.actions
  if !effects.abort_send && !effects.stop_receiving && !effects.notify_end {
    return []
  }
  let error_code = request.core.lifetime.cancel_error_code.unwrap_or(1UL)
  request.mark_terminal()
  if request.kind != Subscribing ||
    request.is_accepted() ||
    request.core.lifetime.peer_send_closed {
    request.core.response_buffer.clear()
  }
  request.pending_local_update = None
  request.object_drain.cancel()

  let actions = lifetime_transition_actions(stream, update)
  actions.append(self.cancel_outgoing_object_streams(stream, error_code))
  actions.append(self.remove_fill_fetches(request_id, error_code))
  if request.kind == Subscribing {
    actions.append(self.cancel_incoming_object_streams(request_id, error_code))
    actions.append(
      self.cleanup_early_data_for_request(request_id, request, Some(error_code)),
    )
  }
  if request.kind == Publishing {
    let child_streams = self.requests.track_requests.inbound_subscriptions
      .iter()
      .filter_map(fn(entry) {
        let (child_stream, inbound) = entry
        if inbound.publisher_request_id == Some(request_id) &&
          (
            !inbound.core.state.is_terminal() ||
            self.has_pending_publish_done(child_stream)
          ) {
          Some(child_stream)
        } else {
          None
        }
      })
      .to_array()
    for child_stream in child_streams {
      let child_is_inbound = match self.router.owner(child_stream) {
        Some(owner) => owner.family() == InboundSubscriptionFamily
        None => false
      }
      if child_is_inbound {
        for
          action in self.end_inbound_subscription(
            child_stream,
            Cancel(error_code),
          ) {
          actions.push(action)
        }
      } else {
        self.router.clear_request_goaway_deadline(child_stream)
      }
    }
  }
  if effects.notify_end {
    let peer_publication = match self.router.owner(stream) {
      Some(owner) => owner.is_peer_publication()
      None => false
    }
    if request.locally_initiated {
      self.emit_notice(
        Subscribe(
          LocalSubscriptionEndedNotice(request_id, stream, request.track),
        ),
      )
    } else if peer_publication {
      self.emit_notice(
        Publish(
          PeerPublicationEndedNotice(InboundRequest::new(request_id, stream)),
        ),
      )
    } else {
      self.emit_notice(
        Subscribe(
          PeerSubscriptionEndedNotice(
            InboundRequest::new(request_id, stream),
            request.track,
          ),
        ),
      )
    }
  }
  actions
}

///|
fn Session::cancel_outgoing_object_streams(
  self : Session,
  subscription_stream : StreamId,
  error_code : UInt64,
) -> Array[SessionAction] {
  match self.requests.published_subscription(subscription_stream) {
    Some(subscription) => {
      let pending_ids = subscription.pending_updates.map(fn(pending) {
        pending.request_id
      })
      subscription.pending_updates = []
      self.release_peer_update_ids(pending_ids)
      subscription.pending_failure = None
      self.remove_pending_joining_location(
        subscription.publisher_request_id,
        subscription_stream,
      )
    }
    None => ()
  }
  let (streams, actions) = self.abort_subscription_object_streams(
    subscription_stream, error_code,
  )
  for stream in streams {
    self.close_outgoing_object_stream(stream)
  }
  self.remove_request_record(PublishedSubscriptionRecord(subscription_stream))
  actions
}

///|
fn Session::has_pending_publish_done(
  self : Session,
  subscription_stream : StreamId,
) -> Bool {
  match self.requests.published_subscription(subscription_stream) {
    Some(subscription) => subscription.pending_failure is Some(_)
    None => false
  }
}

///|
fn Session::cancel_incoming_object_streams(
  self : Session,
  request_id : RequestId,
  error_code : UInt64,
) -> Array[SessionAction] {
  let object_streams = self.objects.incoming_streams_for(request_id)
  let actions : Array[SessionAction] = []
  for object_stream in object_streams {
    self.release_incoming_object_stream(object_stream)
    self.objects.ignore_stream(object_stream, request_id, true)
    actions.push(StopReceiving(object_stream, error_code))
  }
  actions
}
