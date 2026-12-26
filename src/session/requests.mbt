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
  mut stream : StreamId?
  response_buffer : ByteQueue
  mut state : RequestPhase
  mut dynamic_groups : Bool
  mut lifetime : @lifecycle.RequestLifetime
  object_drain : ObjectDrain
  mut parameters : Array[@protocol.MessageParameter]
  mut forward : Bool
  properties : Bytes
  mut joining_location : @protocol.FetchLocation?
  mut pending_local_update : PendingSubscriptionUpdate?
  mut update_failed : Bool
  namespace_publisher : Bool
  mut completed_queued : Bool
}

///|
priv struct ObjectDrain {
  mut observed_streams : UInt64
  mut active_streams : UInt64
  mut pending_done : @protocol.PublishDoneMessage?
}

///|
fn ClientRequest::is_accepted(self : ClientRequest) -> Bool {
  self.state.is_accepted()
}

///|
fn ClientRequest::is_terminal(self : ClientRequest) -> Bool {
  self.state.is_terminal()
}

///|
fn ClientRequest::is_active(self : ClientRequest) -> Bool {
  self.state.is_accepted()
}

///|
fn ClientRequest::is_fully_terminal(self : ClientRequest) -> Bool {
  self.is_terminal() && !self.object_drain.has_pending_done()
}

///|
fn ClientRequest::mark_accepted(self : ClientRequest) -> Unit {
  self.state = Accepted
}

///|
fn ClientRequest::mark_terminal(
  self : ClientRequest,
  session : Session,
) -> Unit {
  self.state = Terminal
  session.retention_dirty = true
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
  !self.lifetime.cancelled &&
  !self.update_failed &&
  self.forward
}

///|
fn ObjectDrain::counters(self : ObjectDrain) -> @lifecycle.ObjectDrainCounters {
  @lifecycle.ObjectDrainCounters::from_counts(
    self.observed_streams,
    self.active_streams,
  )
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
fn ObjectDrain::note_stream_open(self : ObjectDrain) -> Unit {
  let next = self.counters().note_open()
  self.observed_streams = next.observed_streams
  self.active_streams = next.active_streams
}

///|
fn ObjectDrain::begin(
  self : ObjectDrain,
  done : @protocol.PublishDoneMessage,
) -> Unit {
  self.pending_done = Some(done)
}

///|
fn ObjectDrain::cancel(self : ObjectDrain) -> Unit {
  self.pending_done = None
}

///|
fn ObjectDrain::note_stream_closed(self : ObjectDrain) -> Unit {
  let next = self.counters().note_close()
  self.active_streams = next.active_streams
}

///|
fn ObjectDrain::can_observe_stream(self : ObjectDrain) -> Bool {
  match self.pending_done {
    Some(done) => self.counters().can_observe_stream(done.stream_count)
    None => true
  }
}

///|
fn ObjectDrain::can_begin(
  self : ObjectDrain,
  done : @protocol.PublishDoneMessage,
) -> Bool {
  self.counters().can_begin(done.stream_count)
}

///|
fn ObjectDrain::take_ready_done(
  self : ObjectDrain,
) -> @protocol.PublishDoneMessage? {
  match self.pending_done {
    Some(done) if self.counters().ready(done.stream_count) => {
      self.pending_done = None
      Some(done)
    }
    _ => None
  }
}

///|
priv struct PendingSubscriptionUpdate {
  request_id : RequestId
  effective_parameters : Array[@protocol.MessageParameter]
  location_filter_updated : Bool
  range_filter_updated : Bool
  fill : Array[@protocol.MessageParameter]?
}

///|
priv struct InboundSubscription {
  request_id : RequestId
  track : @protocol.TrackName
  mut publisher_request_id : RequestId?
  mut state : RequestPhase
  parameters : Array[@protocol.MessageParameter]
  mut lifetime : @lifecycle.RequestLifetime
  mut completed_queued : Bool
}

///|
fn Session::allocate_request_id(self : Session) -> RequestId {
  let allocation = @lifecycle.allocate_request_id(self.next_request_id)
  self.next_request_id = allocation.next
  RequestId(allocation.request_id)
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
  match self.request_routing.request_stream_routes.get(subscription_stream) {
    Some(InboundSubscription(_)) =>
      match self.track_requests.inbound_subscriptions.get(subscription_stream) {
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
    Some(TrackResponse(request_id)) =>
      Some({
        subscription_request_id: request_id,
        publisher_request_id: request_id,
        kind: LocalPublish,
      })
    Some(PublicationResponse(request_id)) =>
      Some({
        subscription_request_id: request_id,
        publisher_request_id: request_id,
        kind: PeerPublication,
      })
    _ => None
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
        self.track_requests.inbound_subscriptions.get(subscription_stream) {
        Some(value) => value
        None => return Err(UnknownStream)
      }
      if !inbound.state.is_accepted() {
        return Err(SubscriptionNotAccepted)
      }
    }
    LocalPublish | PeerPublication => {
      let request = match
        self.track_requests.requests.get(publisher.publisher_request_id) {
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
      match self.track_requests.inbound_subscriptions.get(stream) {
        Some(inbound) => inbound.state.is_accepted()
        None => false
      }
    LocalPublish =>
      match self.track_requests.requests.get(publisher.publisher_request_id) {
        Some(request) => request.kind == Publishing && request.is_active()
        None => false
      }
    PeerPublication => false
  }
  if !active {
    return false
  }
  match self.track_requests.published_subscriptions.get(stream) {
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
  match self.request_routing.request_stream_routes.get(stream) {
    Some(NamespaceSubscriptionResponse(request_id)) =>
      self.receive_namespace_subscription_response(request_id, stream, bytes)
    Some(NamespacePublicationResponse(request_id)) =>
      self.receive_namespace_response(request_id, stream, bytes)
    Some(FetchResponse(request_id)) =>
      self.receive_fetch_response(request_id, stream, bytes)
    Some(TrackStatusResponse(request_id)) =>
      self.receive_track_status_response(request_id, stream, bytes)
    Some(SubscribeTracksResponse(request_id)) =>
      self.receive_subscribe_tracks_response(request_id, stream, bytes)
    Some(PublicationResponse(request_id)) =>
      self.receive_publication_message(request_id, stream, bytes)
    Some(TrackResponse(request_id)) =>
      self.receive_response(request_id, stream, bytes)
    Some(PeerNamespacePublication(_))
    | Some(InboundSubscription(_))
    | Some(InboundNamespaceSubscription(_))
    | Some(InboundTrackStatus(_))
    | Some(InboundSubscribeTracks(_))
    | None => self.receive_peer_request(stream, bytes)
  }
}

///|
fn Session::receive_response(
  self : Session,
  request_id : RequestId,
  stream : StreamId,
  bytes : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  let request = match self.track_requests.requests.get(request_id) {
    Some(value) => value
    None => return Ok([])
  }
  if request.lifetime.cancelled {
    if request.kind == Subscribing && request.track_alias is None {
      self.remember_cancelled_subscribe_alias(request_id, request, bytes)
    }
    return Ok([])
  }
  if request.lifetime.peer_send_closed {
    return Ok([])
  }
  if request.is_terminal() {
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
    let context = match (request.kind, request.is_accepted()) {
      (Publishing, false) => @protocol.RequestStreamFor(Publish)
      (Subscribing, true) if request.pending_local_update is Some(_) =>
        RequestStreamFor(RequestUpdate)
      _ => RequestStream
    }
    match self.decode_next_session_frame(request.response_buffer, context) {
      Err(error) => return Err(error)
      Ok(Incomplete) => return Ok(actions)
      Ok(Invalid(error)) => return Err(Decode(error))
      Ok(Complete(message, _)) => {
        let remainder = request.response_buffer.take_remainder()
        let frame_actions = match (request.kind, message) {
          (Publishing, RequestOk(response)) if !request.is_accepted() => {
            request.mark_accepted()
            request.parameters = without_fill_parameters(
              merge_subscription_parameters(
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
            self.track_requests.published_subscriptions[stream] = {
              opened_stream_count: 0UL,
              open_stream_count: 0UL,
              parameters: request.parameters,
              pending_updates: [],
              pending_failure: None,
              resolved_filter: resolve_subscription_filter(
                request.parameters,
                self.track_requests.largest_published_locations.get(request_id),
              ),
              resolved_range_filters: resolve_range_filters(
                request.parameters,
                request.properties,
              ),
              request_id,
              publisher_request_id: request_id,
              completed_queued: false,
              joining_location,
              forward: request.forward,
              object_timeout: resolve_delivery_timeout(
                request.properties,
                request.parameters,
                0x02UL,
              ),
              subgroup_timeout: resolve_delivery_timeout(
                request.properties,
                request.parameters,
                0x06UL,
              ),
            }
            if request.forward && joining_location is None {
              self.add_pending_joining_location(request_id, stream)
            }
            self.emit_notice(
              Publish(
                LocalPublishAcceptedNotice(
                  request_id,
                  request.track,
                  request.track_alias.unwrap(),
                ),
              ),
            )
            []
          }
          (Subscribing, SubscribeOk(response)) if !request.is_accepted() =>
            match track_supports_dynamic_groups(response.properties) {
              None =>
                self.end_session(
                  Local(close_protocol_violation, b""),
                  Some(close_protocol_violation),
                  b"",
                )
              Some(dynamic_groups) => {
                if self.track_requests.aliases.get(
                    TrackAlias(response.track_alias),
                  )
                  is Some(_) {
                  return Err(AliasInUse)
                }
                self.track_requests.aliases[TrackAlias(response.track_alias)] = request_id
                request.track_alias = Some(TrackAlias(response.track_alias))
                request.dynamic_groups = dynamic_groups
                let old_parameters = request.parameters
                request.parameters = response.parameters
                request.forward = subscription_forward(request.parameters)
                self.update_desired_subscription_parameters(
                  request.track,
                  old_parameters,
                  request.parameters,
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
                fill_actions
              }
            }
          (Publishing, RequestError(error)) if !request.is_accepted() => {
            request.mark_terminal(self)
            let fin_actions = self.request_local_fin_actions(stream)
            self.emit_notice(
              Publish(LocalPublishRejectedNotice(request_id, error)),
            )
            fin_actions
          }
          (Subscribing, RequestError(error)) if !request.is_accepted() => {
            request.mark_terminal(self)
            let fill_actions = self.remove_fill_fetches(request_id, error.code)
            let fin_actions = self.request_local_fin_actions(stream)
            self.emit_notice(
              Subscribe(LocalSubscribeRejectedNotice(request_id, error)),
            )
            fill_actions + fin_actions
          }
          (Publishing, RequestUpdate(update)) if request.is_accepted() =>
            match self.receive_peer_subscription_update(stream, update) {
              Ok(values) => values
              Err(error) => return Err(error)
            }
          (Subscribing, PublishStateNotify(notify)) if request.is_accepted() => {
            request.parameters = merge_subscription_parameters(
              request.parameters,
              notify.parameters,
            )
            request.forward = subscription_forward(request.parameters)
            self.emit_notice(
              Publish(PublishStateNotifyReceivedNotice(request_id, notify)),
            )
            []
          }
          (Subscribing, RequestOk(response)) if request.pending_local_update
            is Some(pending) => {
            let was_forwarding = request.forward
            let forwarding = subscription_forward(pending.effective_parameters)
            let old_parameters = request.parameters
            request.parameters = pending.effective_parameters
            request.forward = forwarding
            self.update_desired_subscription_parameters(
              request.track,
              old_parameters,
              request.parameters,
            )
            if !was_forwarding && forwarding {
              request.joining_location = match
                subscription_largest_location(response.parameters) {
                Some((group_id, object_id)) =>
                  Some({ group: group_id, object: object_id, })
                None => request.joining_location
              }
            }
            if pending.fill is Some(fill) {
              let filter = fill_location_filter(fill, request.parameters)
              let largest = match
                subscription_largest_location(response.parameters) {
                Some(value) => Some(value)
                None =>
                  match request.joining_location {
                    Some(location) => Some((location.group, location.object))
                    None => None
                  }
              }
              match resolve_fill_range(filter, largest) {
                Some((start, end)) =>
                  self.register_fill_fetch(
                    request_id,
                    pending.request_id,
                    request.track,
                    start,
                    end,
                    true,
                    fill,
                  )
                None => ()
              }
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
            []
          }
          (Subscribing, RequestError(error)) if request.pending_local_update
            is Some(pending) => {
            request.pending_local_update = None
            request.update_failed = true
            self.emit_notice(
              Subscribe(
                LocalSubscriptionUpdateRejectedNotice(
                  request_id,
                  pending.request_id,
                  error,
                ),
              ),
            )
            []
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
          _ => return Err(UnexpectedMessage)
        }
        actions.append(frame_actions)
        if self.state == Closed {
          return Ok(actions)
        }
        if remainder.is_empty() {
          return Ok(actions)
        }
        if request.lifetime.cancelled {
          if request.kind == Subscribing && request.track_alias is None {
            self.remember_cancelled_subscribe_alias(
              request_id,
              request,
              remainder.to_bytes(),
            )
          }
          return Ok(actions)
        }
        if request.lifetime.peer_send_closed {
          return Ok(actions)
        }
        if request.is_terminal() {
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
fn Session::remember_cancelled_subscribe_alias(
  self : Session,
  request_id : RequestId,
  request : ClientRequest,
  bytes : Bytes,
) -> Unit {
  if buffer_limit_exceeded(
      request.response_buffer.length(),
      bytes.length(),
      self.config.request_stream_buffer_limit,
    ) {
    request.response_buffer.clear()
    return
  }
  match self.ensure_session_buffer_budget(bytes.length()) {
    Ok(_) => ()
    Err(_) => {
      request.response_buffer.clear()
      return
    }
  }
  request.response_buffer.append(bytes)
  match decode_next_control_frame(request.response_buffer, RequestStream) {
    Incomplete => ()
    Invalid(_) => request.response_buffer.clear()
    Complete(SubscribeOk(response), _) => {
      if self.track_requests.aliases.get(TrackAlias(response.track_alias))
        is None {
        self.track_requests.aliases[TrackAlias(response.track_alias)] = request_id
        request.track_alias = Some(TrackAlias(response.track_alias))
      }
      request.response_buffer.clear()
    }
    Complete(_, _) => request.response_buffer.clear()
  }
}

///|
fn Session::receive_publish_done(
  self : Session,
  request_id : RequestId,
  message : @protocol.PublishDoneMessage,
) -> Result[Array[SessionAction], SessionError] {
  let request = match self.track_requests.requests.get(request_id) {
    Some(value) => value
    None => return Ok([])
  }
  if !request.is_accepted() ||
    request.is_terminal() ||
    !request.object_drain.can_begin(message) ||
    (request.update_failed && message.code != 8UL) ||
    (!request.update_failed && message.code == 8UL) {
    return Err(UnexpectedMessage)
  }
  request.mark_terminal(self)
  request.pending_local_update = None
  request.object_drain.begin(message)
  let fill_actions = self.stop_open_fill_fetches_on_publish_done(request_id)
  let fin_actions = match request.stream {
    Some(stream) => self.request_local_fin_actions(stream)
    None => []
  }
  match self.take_ready_publish_done(request_id) {
    Some(done) => {
      self.emit_notice(Publish(PublishDoneNotice(request_id, done)))
      Ok(fill_actions + fin_actions)
    }
    None => Ok(fill_actions + fin_actions)
  }
}

///|
/// Scan Draft 22 Track Properties, ignoring unknown properties safely.
fn track_supports_dynamic_groups(properties : Bytes) -> Bool? {
  match @protocol.find_track_property_varint(properties, 0x30UL) {
    Ok(Some(value)) => if value > 1UL { None } else { Some(value == 1UL) }
    Ok(None) => Some(false)
    Err(_) => None
  }
}

///|
fn Session::note_request_object_stream_opened(
  self : Session,
  request_id : RequestId,
) -> Unit {
  match self.track_requests.requests.get(request_id) {
    Some(request) => request.object_drain.note_stream_open()
    None => ()
  }
}

///|
fn Session::note_request_object_stream_closed(
  self : Session,
  request_id : RequestId,
) -> Unit {
  self.retention_dirty = true
  match self.track_requests.requests.get(request_id) {
    Some(request) => request.object_drain.note_stream_closed()
    None => ()
  }
}

///|
fn Session::take_ready_publish_done(
  self : Session,
  request_id : RequestId,
) -> @protocol.PublishDoneMessage? {
  let request = match self.track_requests.requests.get(request_id) {
    Some(value) => value
    None => return None
  }
  match request.object_drain.take_ready_done() {
    Some(message) => {
      self.retention_dirty = true
      match request.track_alias {
        Some(track_alias_value) if self.track_requests.aliases.get(
            track_alias_value,
          ) ==
          Some(request_id) =>
          self.track_requests.aliases.remove(track_alias_value)
        _ => ()
      }
      request.track_alias = None
      self.discard_unopened_fill_fetches(request_id)
      Some(message)
    }
    None => None
  }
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
  if !self.ready {
    return Err(HandshakeNotComplete)
  }
  let allocation = @lifecycle.allocate_track_alias(
    self.track_requests.next_track_alias,
    self.track_aliases_in_use(),
  )
  self.track_requests.next_track_alias = allocation.next
  Ok(TrackAlias(allocation.track_alias))
}

///|
/// Start a local PUBLISH request. IDs are shared across request families and
/// increase by two, preserving the session role's parity (even for clients,
/// odd for servers).
pub fn Session::publish_track(
  self : Session,
  track : @protocol.TrackName,
  track_alias : TrackAlias,
  properties~ : Bytes = b"",
  parameters~ : Array[@protocol.MessageParameter] = [],
) -> Result[(RequestId, Array[SessionAction]), SessionError] {
  match self.ensure_new_request_allowed() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if !self.ready {
    return Err(HandshakeNotComplete)
  }
  for (_, request) in self.track_requests.requests {
    if request.kind == Publishing &&
      !request.is_terminal() &&
      request.track_alias == Some(track_alias) {
      return Err(AliasInUse)
    }
  }
  let dynamic_groups = match track_supports_dynamic_groups(properties) {
    Some(value) => value
    None => return Err(UnexpectedMessage)
  }
  if range_filters_invalid(parameters, self.peer_max_filter_ranges) {
    return Err(InvalidFilter)
  }
  let request_id = self.allocate_request_id()
  self.track_requests.requests[request_id] = {
    kind: Publishing,
    properties,
    track,
    locally_initiated: true,
    track_alias: Some(track_alias),
    stream: None,
    response_buffer: ByteQueue::new(),
    state: Pending,
    dynamic_groups,
    lifetime: @lifecycle.RequestLifetime::new(),
    object_drain: {
      observed_streams: 0UL,
      active_streams: 0UL,
      pending_done: None,
    },
    parameters,
    forward: subscription_forward(parameters),
    joining_location: None,
    pending_local_update: None,
    update_failed: false,
    namespace_publisher: false,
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
/// Start a local SUBSCRIBE request, optionally with initial parameters.
pub fn Session::subscribe_track(
  self : Session,
  track : @protocol.TrackName,
  parameters~ : Array[@protocol.MessageParameter] = [],
) -> Result[(RequestId, Array[SessionAction]), SessionError] {
  match self.start_subscription_request(track, parameters) {
    Ok((request_id, actions)) => {
      self.remember_desired_subscription(track, parameters)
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
  if !self.ready {
    return Err(HandshakeNotComplete)
  }
  if range_filters_invalid(parameters, self.peer_max_filter_ranges) {
    return Err(InvalidFilter)
  }
  let request_id = self.allocate_request_id()
  self.track_requests.requests[request_id] = {
    kind: Subscribing,
    properties: b"",
    track,
    locally_initiated: true,
    track_alias: None,
    stream: None,
    response_buffer: ByteQueue::new(),
    state: Pending,
    dynamic_groups: false,
    lifetime: @lifecycle.RequestLifetime::new(),
    object_drain: {
      observed_streams: 0UL,
      active_streams: 0UL,
      pending_done: None,
    },
    parameters,
    forward: subscription_forward(parameters),
    joining_location: None,
    pending_local_update: None,
    update_failed: false,
    namespace_publisher: false,
    completed_queued: false,
  }
  if fill_parameter_list(parameters) is Some(fill) {
    self.register_fill_fetch(
      request_id,
      request_id,
      track,
      fetch_location(0UL, 0UL),
      fetch_location(0xffffffffffffffffUL, 0UL),
      true,
      fill,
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
/// Finish sending updates on a local SUBSCRIBE request stream.
/// The response direction remains open for SUBSCRIBE_OK, Objects, and
/// PUBLISH_DONE. Calling this more than once has no effect.
pub fn Session::finish_subscription_updates(
  self : Session,
  request_id : RequestId,
) -> Result[Array[SessionAction], SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  guard self.track_requests.requests.get(request_id) is Some(request) else {
    return Err(UnknownRequest)
  }
  if request.kind != Subscribing {
    return Err(SubscriptionNotAccepted)
  }
  if request.lifetime.local_send_closed {
    return Ok([])
  }
  if request.is_terminal() {
    return Err(SubscriptionNotAccepted)
  }
  guard request.stream is Some(stream) else {
    return Err(SubscriptionNotAccepted)
  }
  Ok(self.finish_actions(self.request_local_fin_actions(stream)))
}

///|
/// Cancels a local PUBLISH/SUBSCRIBE, namespace subscription, or peer SUBSCRIBE
/// by Request ID. Cancelling a local namespace subscription closes its request
/// direction with FIN and sends STOP_SENDING (Draft 22 §4.2, §6.4.2.3). A FIN
/// on a SUBSCRIBE_NAMESPACE stream ends discovery as though each active
/// namespace received NAMESPACE_DONE. Track subscriptions may use FIN only to
/// finish their update direction (Draft 22 §6.4.2.2). Repeating cancellation
/// after termination is a no-op.
pub fn Session::cancel_request(
  self : Session,
  request_id : RequestId,
) -> Result[Array[SessionAction], SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match self.fetch.fetches.get(request_id) {
    Some(fetch) if fetch.locally_initiated && !fetch.fill =>
      return self.cancel_fetch(request_id)
    _ => ()
  }
  match self.track_requests.requests.get(request_id) {
    Some(request) => return self.cancel_track_request(request_id, request)
    None => ()
  }
  match self.namespaces.namespace_requests.get(request_id) {
    Some(request) => return self.cancel_namespace_request(request)
    None => ()
  }
  if self.namespaces.namespace_subscriptions.get(request_id) is Some(_) {
    return self.cancel_namespace_subscription(request_id)
  }
  match self.track_status.track_status_requests.get(request_id) {
    Some(request) => return self.cancel_track_status_request(request)
    None => ()
  }
  match self.subscription_tracks.subscribe_tracks_requests.get(request_id) {
    Some(request) => return self.cancel_subscribe_tracks_request(request)
    None => ()
  }
  match self.request_routing.peer_request_ids.get(request_id) {
    Some(stream) => {
      let actions = match
        self.request_routing.request_stream_routes.get(stream) {
        Some(InboundNamespaceSubscription(_)) =>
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
  if request.kind == Subscribing && request.locally_initiated {
    self.forget_desired_subscription(request.track, request.parameters)
  }
  let publisher_pending_publish_done = match request.stream {
    Some(stream) => self.has_pending_publish_done(stream)
    None => false
  }
  let fill_actions = self.remove_fill_fetches(request_id, 1UL)
  self.retention_dirty = true
  if request.lifetime.cancelled ||
    (request.is_fully_terminal() && !publisher_pending_publish_done) {
    if fill_actions.is_empty() {
      return Ok([])
    }
    return Ok(self.finish_actions(fill_actions))
  }
  match request.stream {
    Some(stream) =>
      Ok(
        self.finish_actions(
          fill_actions + self.end_request_stream(stream, Cancel(1UL)),
        ),
      )
    None => {
      request.mark_terminal(self)
      request.lifetime = request.lifetime.advance(Cancel(1UL), false)
      request.response_buffer.clear()
      request.pending_local_update = None
      Ok(self.finish_actions(fill_actions))
    }
  }
}

///|
fn Session::cancel_namespace_request(
  self : Session,
  request : NamespaceRequest,
) -> Result[Array[SessionAction], SessionError] {
  if request.lifetime.cancelled || request.state.is_terminal() {
    return Ok([])
  }
  match request.stream {
    Some(stream) =>
      Ok(self.finish_actions(self.end_request_stream(stream, Cancel(1UL))))
    None => {
      request.state = Terminal
      request.lifetime = request.lifetime.advance(Cancel(1UL), false)
      Ok(self.finish_actions([]))
    }
  }
}

///|
fn Session::cancel_track_status_request(
  self : Session,
  request : TrackStatusRequest,
) -> Result[Array[SessionAction], SessionError] {
  match request.stream {
    Some(stream) =>
      Ok(self.finish_actions(self.end_request_stream(stream, Cancel(1UL))))
    None => {
      request.state = Terminal
      request.lifetime = request.lifetime.advance(Cancel(1UL), false)
      Ok(self.finish_actions([]))
    }
  }
}

///|
fn Session::cancel_subscribe_tracks_request(
  self : Session,
  request : SubscribeTracksRequest,
) -> Result[Array[SessionAction], SessionError] {
  match request.stream {
    Some(stream) =>
      Ok(self.finish_actions(self.end_request_stream(stream, Cancel(1UL))))
    None => {
      request.state = Terminal
      request.lifetime = request.lifetime.advance(Cancel(1UL), false)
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
  let actions = match self.request_routing.request_stream_routes.get(stream) {
    Some(TrackStatusResponse(request_id)) => {
      self.request_routing.request_goaway_deadlines.remove(stream)
      self.end_track_status_local_request(stream, request_id, event)
    }
    Some(InboundTrackStatus(_)) => {
      self.request_routing.request_goaway_deadlines.remove(stream)
      self.end_inbound_track_status_request(stream, event)
    }
    Some(SubscribeTracksResponse(request_id)) => {
      self.request_routing.request_goaway_deadlines.remove(stream)
      self.end_subscribe_tracks_local_request(stream, request_id, event)
    }
    Some(InboundSubscribeTracks(_)) => {
      self.request_routing.request_goaway_deadlines.remove(stream)
      self.end_inbound_subscribe_tracks_request(stream, event)
    }
    Some(FetchResponse(request_id)) => {
      self.request_routing.request_goaway_deadlines.remove(stream)
      self.end_fetch_request_stream(stream, request_id, event)
    }
    Some(InboundSubscription(_)) => {
      self.request_routing.request_goaway_deadlines.remove(stream)
      self.end_inbound_subscription(stream, event)
    }
    Some(InboundNamespaceSubscription(_)) => {
      self.clear_namespace_goaway_deadline_unless_peer_reset(stream, event)
      self.end_inbound_namespace_subscription(stream, event)
    }
    Some(NamespaceSubscriptionResponse(request_id)) => {
      self.clear_namespace_goaway_deadline_unless_peer_reset(stream, event)
      self.end_namespace_subscription(stream, request_id, event)
    }
    Some(NamespacePublicationResponse(request_id))
    | Some(PeerNamespacePublication(request_id)) => {
      self.clear_namespace_goaway_deadline_unless_peer_reset(stream, event)
      self.end_namespace_request(stream, request_id, event)
    }
    Some(TrackResponse(request_id)) => {
      self.request_routing.request_goaway_deadlines.remove(stream)
      self.end_track_request_stream(stream, request_id, event)
    }
    Some(PublicationResponse(request_id)) => {
      self.request_routing.request_goaway_deadlines.remove(stream)
      self.end_track_request_stream(stream, request_id, event)
    }
    None => {
      self.request_routing.request_goaway_deadlines.remove(stream)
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
    _ => self.request_routing.request_goaway_deadlines.remove(stream)
  }
}

///|
fn Session::end_fetch_request_stream(
  self : Session,
  stream : StreamId,
  request_id : RequestId,
  event : @lifecycle.RequestLifetimeEvent,
) -> Array[SessionAction] {
  let fetch = match self.fetch.fetches.get(request_id) {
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
  let code = fetch.lifetime.cancel_error_code.unwrap()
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
  let request = match self.track_requests.requests.get(request_id) {
    Some(value) => value
    None => return []
  }
  let publisher_pending_publish_done = self.has_pending_publish_done(stream)
  if request.is_fully_terminal() &&
    !publisher_pending_publish_done &&
    !request.lifetime.cancelled {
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
  let error_code = request.lifetime.cancel_error_code.unwrap()
  request.mark_terminal(self)
  if request.kind != Subscribing ||
    request.is_accepted() ||
    request.lifetime.peer_send_closed {
    request.response_buffer.clear()
  }
  request.pending_local_update = None
  request.object_drain.cancel()

  let actions = lifetime_transition_actions(stream, update)
  actions.append(self.cancel_outgoing_object_streams(stream, error_code))
  actions.append(self.remove_fill_fetches(request_id, error_code))
  if request.kind == Subscribing {
    actions.append(self.cancel_incoming_object_streams(request_id, error_code))
  }
  if request.kind == Publishing {
    let child_streams = self.track_requests.inbound_subscriptions
      .iter()
      .filter_map(fn(entry) {
        let (child_stream, inbound) = entry
        if inbound.publisher_request_id == Some(request_id) &&
          (
            !inbound.state.is_terminal() ||
            self.has_pending_publish_done(child_stream)
          ) {
          Some(child_stream)
        } else {
          None
        }
      })
      .to_array()
    for child_stream in child_streams {
      if self.request_routing.request_stream_routes.get(child_stream)
        is Some(InboundSubscription(_)) {
        for
          action in self.end_inbound_subscription(
            child_stream,
            Cancel(error_code),
          ) {
          actions.push(action)
        }
      } else {
        self.request_routing.request_goaway_deadlines.remove(child_stream)
      }
    }
  }
  if effects.notify_end {
    if request.locally_initiated {
      self.emit_notice(
        Subscribe(
          LocalSubscriptionEndedNotice(request_id, stream, request.track),
        ),
      )
    } else if self.request_routing.request_stream_routes.get(stream)
      is Some(PublicationResponse(_)) {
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
  match self.track_requests.published_subscriptions.get(subscription_stream) {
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
  if self.track_requests.published_subscriptions.get(subscription_stream)
    is Some(_) {
    self.retention_dirty = true
  }
  self.track_requests.published_subscriptions.remove(subscription_stream)
  actions
}

///|
fn Session::has_pending_publish_done(
  self : Session,
  subscription_stream : StreamId,
) -> Bool {
  match self.track_requests.published_subscriptions.get(subscription_stream) {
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
  let object_streams = self.object_streams.incoming_object_streams
    .iter()
    .filter_map(fn(entry) {
      let (stream, state) = entry
      if state.route is Some(route) && route.request_id == request_id {
        Some(stream)
      } else {
        None
      }
    })
    .to_array()
  let actions : Array[SessionAction] = []
  for object_stream in object_streams {
    self.object_streams.incoming_object_streams.remove(object_stream)
    self.object_streams.ignored_object_streams[object_stream] = {
      request_id,
      counted_active: true,
    }
    actions.push(StopReceiving(object_stream, error_code))
  }
  actions
}
