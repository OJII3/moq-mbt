///|
#derive(Eq)
priv enum ClientRequestKind {
  Publishing
  Subscribing
}

///|
#derive(Eq)
priv enum ClientRequestState {
  RequestPending
  RequestAccepted
  RequestTerminal
}

///|
priv struct ClientRequest {
  kind : ClientRequestKind
  track : @protocol.TrackName
  locally_initiated : Bool
  mut track_alias : UInt64?
  mut stream : Int64?
  mut response_buffer : Bytes
  mut state : ClientRequestState
  mut dynamic_groups : Bool
  mut lifetime : @lifecycle.RequestLifetime
  object_drain : ObjectDrain
  mut parameters : Array[@protocol.MessageParameter]
  properties : Bytes
  mut joining_location : @protocol.FetchLocation?
  mut pending_local_update : PendingSubscriptionUpdate?
  mut update_failed : Bool
  namespace_publisher : Bool
}

///|
priv struct ObjectDrain {
  mut observed_streams : UInt64
  mut active_streams : UInt64
  mut pending_done : @protocol.PublishDoneMessage?
}

///|
fn ClientRequest::is_accepted(self : ClientRequest) -> Bool {
  self.state == RequestAccepted
}

///|
fn ClientRequest::is_terminal(self : ClientRequest) -> Bool {
  self.state == RequestTerminal
}

///|
fn ClientRequest::is_active(self : ClientRequest) -> Bool {
  self.state == RequestAccepted
}

///|
fn ClientRequest::is_fully_terminal(self : ClientRequest) -> Bool {
  self.is_terminal() && !self.object_drain.has_pending_done()
}

///|
fn ClientRequest::mark_accepted(self : ClientRequest) -> Unit {
  self.state = RequestAccepted
}

///|
fn ClientRequest::mark_terminal(self : ClientRequest) -> Unit {
  self.state = RequestTerminal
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
  subscription_forward(self.parameters)
}

///|
fn ObjectDrain::has_work(self : ObjectDrain) -> Bool {
  self.active_streams > 0UL || self.pending_done is Some(_)
}

///|
fn ObjectDrain::has_pending_done(self : ObjectDrain) -> Bool {
  self.pending_done is Some(_)
}

///|
fn ObjectDrain::note_stream_open(self : ObjectDrain) -> Unit {
  self.observed_streams = self.observed_streams + 1UL
  self.active_streams = self.active_streams + 1UL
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
  self.active_streams = self.active_streams - 1UL
}

///|
fn ObjectDrain::can_observe_stream(self : ObjectDrain) -> Bool {
  match self.pending_done {
    Some(done) => self.observed_streams < done.stream_count
    None => true
  }
}

///|
fn ObjectDrain::can_begin(
  self : ObjectDrain,
  done : @protocol.PublishDoneMessage,
) -> Bool {
  done.stream_count >= self.observed_streams
}

///|
fn ObjectDrain::take_ready_done(
  self : ObjectDrain,
) -> @protocol.PublishDoneMessage? {
  match self.pending_done {
    Some(done) if self.observed_streams == done.stream_count &&
      self.active_streams == 0UL => {
      self.pending_done = None
      Some(done)
    }
    _ => None
  }
}

///|
priv struct PendingSubscriptionUpdate {
  request_id : UInt64
  effective_parameters : Array[@protocol.MessageParameter]
  location_filter_updated : Bool
  range_filter_updated : Bool
  fill : Array[@protocol.MessageParameter]?
}

///|
priv struct InboundSubscription {
  request_id : UInt64
  publisher_request_id : UInt64
  mut state : SubscriptionState
  parameters : Array[@protocol.MessageParameter]
  mut lifetime : @lifecycle.RequestLifetime
}

///|
#derive(Eq)
priv enum SubscriptionState {
  Pending
  Active
  Ended
}

///|
fn ClientSession::allocate_request_id(self : ClientSession) -> UInt64 {
  let allocation = @lifecycle.allocate_request_id(self.next_request_id)
  self.next_request_id = allocation.next
  allocation.request_id
}

///|
fn ClientSession::subscription_is_active(
  self : ClientSession,
  stream : Int64,
) -> Bool {
  let active = match self.inbound_subscriptions.get(stream) {
    Some(inbound) => inbound.state == Active
    None =>
      match self.request_streams.get(stream) {
        Some(request_id) => {
          let request = self.requests.get(request_id).unwrap()
          request.kind == Publishing && request.is_active()
        }
        None => false
      }
  }
  if !active {
    return false
  }
  match self.published_subscriptions.get(stream) {
    Some(subscription) => subscription_forward(subscription.parameters)
    None => true
  }
}

///|
fn ClientSession::receive_request(
  self : ClientSession,
  stream : Int64,
  bytes : Bytes,
) -> Result[Array[SessionAction], ClientSessionError] {
  match self.request_stream_route(stream) {
    NamespaceSubscriptionResponse(request_id) =>
      self.receive_namespace_subscription_response(request_id, stream, bytes)
    NamespacePublicationResponse(request_id) =>
      self.receive_namespace_response(request_id, stream, bytes)
    FetchResponse(request_id) =>
      self.receive_fetch_response(request_id, stream, bytes)
    TrackStatusResponse(request_id) =>
      self.receive_track_status_response(request_id, stream, bytes)
    SubscribeTracksResponse(request_id) =>
      self.receive_subscribe_tracks_response(request_id, stream, bytes)
    PublicationResponse(request_id) =>
      self.receive_publication_message(request_id, stream, bytes)
    TrackResponse(request_id) =>
      self.receive_response(request_id, stream, bytes)
    UnknownRequestStream => self.receive_peer_request(stream, bytes)
  }
}

///|
/// Resolve the protocol owner of a bidirectional request stream from the
/// session's request indexes. Keep the precedence in one place because some
/// Namespace requests also have entries in the general request index.
fn ClientSession::request_stream_route(
  self : ClientSession,
  stream : Int64,
) -> RequestStreamRoute {
  if self.namespace_subscription_streams.get(stream) is Some(request_id) {
    return NamespaceSubscriptionResponse(request_id)
  }
  if self.namespace_request_streams.get(stream) is Some(request_id) {
    if self.namespace_requests.get(request_id).unwrap().locally_initiated {
      return NamespacePublicationResponse(request_id)
    }
  }
  if self.fetch_streams.get(stream) is Some(request_id) {
    return FetchResponse(request_id)
  }
  if self.track_status_streams.get(stream) is Some(request_id) {
    return TrackStatusResponse(request_id)
  }
  if self.subscribe_tracks_streams.get(stream) is Some(request_id) {
    return SubscribeTracksResponse(request_id)
  }
  match self.request_streams.get(stream) {
    Some(request_id) =>
      match self.requests.get(request_id) {
        Some(request) if !request.locally_initiated &&
          request.kind == Subscribing => PublicationResponse(request_id)
        _ => TrackResponse(request_id)
      }
    None => UnknownRequestStream
  }
}

///|
fn ClientSession::receive_response(
  self : ClientSession,
  request_id : UInt64,
  stream : Int64,
  bytes : Bytes,
) -> Result[Array[SessionAction], ClientSessionError] {
  let request = self.requests.get(request_id).unwrap()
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
  if bytes.length() > 65546 - request.response_buffer.length() {
    return Err(BufferLimitExceeded)
  }
  request.response_buffer = request.response_buffer + bytes
  let context = match (request.kind, request.is_accepted()) {
    (Publishing, false) => @protocol.RequestStreamFor(Publish)
    (Subscribing, true) if request.pending_local_update is Some(_) =>
      RequestStreamFor(RequestUpdate)
    _ => RequestStream
  }
  match
    @protocol.decode_control_with_context(request.response_buffer, context) {
    Incomplete => Ok([])
    Invalid(_) => Err(UnexpectedMessage)
    Complete(message, consumed) => {
      let trailing = request.response_buffer[consumed:].to_owned()
      request.response_buffer = b""
      let actions = match (request.kind, message) {
        (Publishing, RequestOk(response)) if !request.is_accepted() => {
          request.mark_accepted()
          request.parameters = without_fill_parameters(
            merge_subscription_parameters(
              request.parameters,
              response.parameters,
            ),
          )
          self.published_subscriptions[stream] = {
            opened_stream_count: 0UL,
            open_stream_count: 0UL,
            parameters: request.parameters,
            pending_updates: [],
            pending_failure: None,
            resolved_filter: resolve_subscription_filter(
              request.parameters,
              self.largest_published_locations.get(request_id),
            ),
            resolved_range_filters: resolve_range_filters(
              request.parameters,
              request.properties,
            ),
            request_id,
            joining_location: if subscription_forward(request.parameters) {
              match subscription_largest_location(request.parameters) {
                Some((group_id, object_id)) =>
                  Some({ group: group_id, object: object_id, })
                None => None
              }
            } else {
              None
            },
          }
          [
            EmitNotice(
              PublishAccepted(
                RequestId(request_id),
                request.track,
                TrackAlias(request.track_alias.unwrap()),
              ),
            ),
          ]
        }
        (Subscribing, SubscribeOk(response)) if !request.is_accepted() => {
          guard track_supports_dynamic_groups(response.properties)
            is Some(dynamic_groups) else {
            return Ok(
              self.end_session(
                Local(close_protocol_violation, b""),
                Some(close_protocol_violation),
                b"",
              ),
            )
          }
          if self.aliases.get(response.track_alias) is Some(_) {
            return Err(AliasInUse)
          }
          self.aliases[response.track_alias] = request_id
          request.track_alias = Some(response.track_alias)
          request.dynamic_groups = dynamic_groups
          let old_parameters = request.parameters
          request.parameters = response.parameters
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
          ignore(
            self.update_local_fill_range(
              request_id,
              request.track,
              response.parameters,
            ),
          )
          request.mark_accepted()
          [
            EmitNotice(
              SubscribeEstablished(
                RequestId(request_id),
                TrackAlias(response.track_alias),
              ),
            ),
          ]
        }
        (Publishing, RequestError(error)) if !request.is_accepted() => {
          request.mark_terminal()
          self.request_local_fin_actions(stream) +
          [EmitNotice(PublishRejected(RequestId(request_id), error))]
        }
        (Subscribing, RequestError(error)) if !request.is_accepted() => {
          request.mark_terminal()
          self.request_local_fin_actions(stream) +
          [EmitNotice(SubscribeRejected(RequestId(request_id), error))]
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
          [
            EmitNotice(
              PublishStateNotifyReceived(RequestId(request_id), notify),
            ),
          ]
        }
        (Subscribing, RequestOk(response)) if request.pending_local_update
          is Some(pending) => {
          let was_forwarding = subscription_forward(request.parameters)
          let forwarding = subscription_forward(pending.effective_parameters)
          let old_parameters = request.parameters
          request.parameters = pending.effective_parameters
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
          [
            EmitNotice(
              SubscriptionUpdateAccepted(
                RequestId(request_id),
                RequestId(pending.request_id),
                response,
              ),
            ),
          ]
        }
        (Subscribing, RequestError(error)) if request.pending_local_update
          is Some(pending) => {
          request.pending_local_update = None
          request.update_failed = true
          [
            EmitNotice(
              SubscriptionUpdateRejected(
                RequestId(request_id),
                RequestId(pending.request_id),
                error,
              ),
            ),
          ]
        }
        (Subscribing, PublishDone(message)) if request.is_accepted() =>
          match self.receive_publish_done(request_id, message) {
            Ok(values) => values
            Err(error) => return Err(error)
          }
        (_, GoAway(goaway)) => self.receive_request_goaway(stream, goaway)
        _ => return Err(UnexpectedMessage)
      }
      if trailing.is_empty() {
        Ok(actions)
      } else {
        match self.receive_response(request_id, stream, trailing) {
          Ok(more) => Ok(actions + more)
          Err(error) => Err(error)
        }
      }
    }
  }
}

///|
fn ClientSession::remember_cancelled_subscribe_alias(
  self : ClientSession,
  request_id : UInt64,
  request : ClientRequest,
  bytes : Bytes,
) -> Unit {
  if bytes.length() > 65546 - request.response_buffer.length() {
    request.response_buffer = b""
    return
  }
  request.response_buffer = request.response_buffer + bytes
  match
    @protocol.decode_control_with_context(
      request.response_buffer,
      RequestStream,
    ) {
    Incomplete => ()
    Invalid(_) => request.response_buffer = b""
    Complete(SubscribeOk(response), _) => {
      if self.aliases.get(response.track_alias) is None {
        self.aliases[response.track_alias] = request_id
        request.track_alias = Some(response.track_alias)
      }
      request.response_buffer = b""
    }
    Complete(_, _) => request.response_buffer = b""
  }
}

///|
fn ClientSession::receive_publish_done(
  self : ClientSession,
  request_id : UInt64,
  message : @protocol.PublishDoneMessage,
) -> Result[Array[SessionAction], ClientSessionError] {
  let request = self.requests.get(request_id).unwrap()
  if !request.is_accepted() ||
    request.is_terminal() ||
    !request.object_drain.can_begin(message) ||
    (request.update_failed && message.code != 8UL) ||
    (!request.update_failed && message.code == 8UL) {
    return Err(UnexpectedMessage)
  }
  request.mark_terminal()
  request.pending_local_update = None
  request.object_drain.begin(message)
  let fill_actions = self.remove_fill_fetch(request_id, 0UL)
  let fin_actions = match request.stream {
    Some(stream) => self.request_local_fin_actions(stream)
    None => []
  }
  match self.take_ready_publish_done(request_id) {
    Some(done) =>
      Ok(
        fill_actions +
        fin_actions +
        [EmitNotice(PublishDone(RequestId(request_id), done))],
      )
    None => Ok(fill_actions + fin_actions)
  }
}

///|
/// Close the local direction of a completed request stream exactly once.
fn ClientSession::request_local_fin_actions(
  self : ClientSession,
  stream : Int64,
) -> Array[SessionAction] {
  if self.namespace_request_streams.get(stream) is Some(_) {
    let request = self.namespace_requests
      .get(self.namespace_request_streams.get(stream).unwrap())
      .unwrap()
    if request.lifetime.local_send_closed {
      return []
    }
    self.note_request_local_fin(stream)
    return [SendFin(stream, b"")]
  }
  if self.fetch_streams.get(stream) is Some(request_id) {
    let fetch = self.fetches.get(request_id).unwrap()
    if fetch.lifetime.local_send_closed {
      return []
    }
    self.note_request_local_fin(stream)
    return [SendFin(stream, b"")]
  }
  if self.track_status_streams.get(stream) is Some(request_id) {
    let request = self.track_status_requests.get(request_id).unwrap()
    if request.lifetime.local_send_closed {
      return []
    }
    self.note_request_local_fin(stream)
    return [SendFin(stream, b"")]
  }
  if self.inbound_track_status.get(stream) is Some(inbound) {
    if inbound.lifetime.local_send_closed {
      return []
    }
    self.note_request_local_fin(stream)
    return [SendFin(stream, b"")]
  }
  if self.subscribe_tracks_streams.get(stream) is Some(request_id) {
    let request = self.subscribe_tracks_requests.get(request_id).unwrap()
    if request.lifetime.local_send_closed {
      return []
    }
    self.note_request_local_fin(stream)
    return [SendFin(stream, b"")]
  }
  if self.inbound_subscribe_tracks.get(stream) is Some(inbound) {
    if inbound.lifetime.local_send_closed {
      return []
    }
    self.note_request_local_fin(stream)
    return [SendFin(stream, b"")]
  }
  guard self.request_streams.get(stream) is Some(request_id) else { return [] }
  let request = self.requests.get(request_id).unwrap()
  if request.lifetime.local_send_closed {
    return []
  }
  self.note_request_local_fin(stream)
  [SendFin(stream, b"")]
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
fn ClientSession::take_ready_publish_done(
  self : ClientSession,
  request_id : UInt64,
) -> @protocol.PublishDoneMessage? {
  let request = self.requests.get(request_id).unwrap()
  match request.object_drain.take_ready_done() {
    Some(message) => {
      match request.track_alias {
        Some(track_alias_value) if self.aliases.get(track_alias_value) ==
          Some(request_id) => self.aliases.remove(track_alias_value)
        _ => ()
      }
      request.track_alias = None
      Some(message)
    }
    None => None
  }
}

///|
fn ClientSession::note_request_local_fin(
  self : ClientSession,
  stream : Int64,
) -> Unit {
  match self.inbound_subscriptions.get(stream) {
    Some(inbound) => inbound.lifetime = inbound.lifetime.advance(LocalFin, true)
    None if self.namespace_request_streams.get(stream) is Some(request_id) => {
      let request = self.namespace_requests.get(request_id).unwrap()
      request.lifetime = request.lifetime.advance(LocalFin, true)
    }
    None if self.fetch_streams.get(stream) is Some(request_id) => {
      let fetch = self.fetches.get(request_id).unwrap()
      fetch.lifetime = fetch.lifetime.advance(LocalFin, true)
    }
    None if self.track_status_streams.get(stream) is Some(request_id) => {
      let request = self.track_status_requests.get(request_id).unwrap()
      request.lifetime = request.lifetime.advance(LocalFin, true)
    }
    None if self.inbound_track_status.get(stream) is Some(inbound) =>
      inbound.lifetime = inbound.lifetime.advance(LocalFin, true)
    None if self.subscribe_tracks_streams.get(stream) is Some(request_id) => {
      let request = self.subscribe_tracks_requests.get(request_id).unwrap()
      request.lifetime = request.lifetime.advance(LocalFin, true)
    }
    None if self.inbound_subscribe_tracks.get(stream) is Some(inbound) =>
      inbound.lifetime = inbound.lifetime.advance(LocalFin, true)
    None =>
      if self.request_streams.get(stream) is Some(request_id) {
        let request = self.requests.get(request_id).unwrap()
        request.lifetime = request.lifetime.advance(LocalFin, true)
      }
  }
}

///|
/// Start a local PUBLISH request. IDs are shared with SUBSCRIBE and increase by
/// two, starting at the client-reserved even ID 0.
pub fn ClientSession::publish_track(
  self : ClientSession,
  track : @protocol.TrackName,
  track_alias : TrackAlias,
  properties~ : Bytes = b"",
  parameters~ : Array[@protocol.MessageParameter] = [],
) -> Result[(RequestId, Array[SessionAction]), ClientSessionError] {
  let track_alias = track_alias.to_uint64()
  match self.ensure_new_request_allowed() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if !self.ready {
    return Err(HandshakeNotComplete)
  }
  for (_, request) in self.requests {
    if request.kind == Publishing &&
      !request.is_terminal() &&
      (request.track == track || request.track_alias == Some(track_alias)) {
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
  self.requests[request_id] = {
    kind: Publishing,
    properties,
    track,
    locally_initiated: true,
    track_alias: Some(track_alias),
    stream: None,
    response_buffer: b"",
    state: RequestPending,
    dynamic_groups,
    lifetime: @lifecycle.RequestLifetime::new(),
    object_drain: {
      observed_streams: 0UL,
      active_streams: 0UL,
      pending_done: None,
    },
    parameters,
    joining_location: None,
    pending_local_update: None,
    update_failed: false,
    namespace_publisher: false,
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
/// Start a local SUBSCRIBE request, optionally with initial parameters.
pub fn ClientSession::subscribe_track(
  self : ClientSession,
  track : @protocol.TrackName,
  parameters~ : Array[@protocol.MessageParameter] = [],
) -> Result[(RequestId, Array[SessionAction]), ClientSessionError] {
  match self.start_subscription_request(track, parameters) {
    Ok((request_id, actions)) => {
      self.remember_desired_subscription(track, parameters)
      Ok((RequestId(request_id), actions))
    }
    Err(error) => Err(error)
  }
}

///|
fn ClientSession::start_subscription_request(
  self : ClientSession,
  track : @protocol.TrackName,
  parameters : Array[@protocol.MessageParameter],
) -> Result[(UInt64, Array[SessionAction]), ClientSessionError] {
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
  self.requests[request_id] = {
    kind: Subscribing,
    properties: b"",
    track,
    locally_initiated: true,
    track_alias: None,
    stream: None,
    response_buffer: b"",
    state: RequestPending,
    dynamic_groups: false,
    lifetime: @lifecycle.RequestLifetime::new(),
    object_drain: {
      observed_streams: 0UL,
      active_streams: 0UL,
      pending_done: None,
    },
    parameters,
    joining_location: None,
    pending_local_update: None,
    update_failed: false,
    namespace_publisher: false,
  }
  if fill_parameter_list(parameters) is Some(fill) {
    self.register_fill_fetch(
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
      self.finish_actions([
        OpenStream(Bidirectional, Request(RequestId(request_id))),
      ]),
    ),
  )
}

///|
/// Finish sending updates on a local SUBSCRIBE request stream.
/// The response direction remains open for SUBSCRIBE_OK, Objects, and
/// PUBLISH_DONE. Calling this more than once has no effect.
pub fn ClientSession::finish_subscription_updates(
  self : ClientSession,
  request_id : RequestId,
) -> Result[Array[SessionAction], ClientSessionError] {
  let request_id = request_id.to_uint64()
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  guard self.requests.get(request_id) is Some(request) else {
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
/// Cancel a local PUBLISH/SUBSCRIBE, namespace subscription, or peer SUBSCRIBE
/// by Request ID. Namespace subscriptions use request-side FIN as cancellation;
/// track subscriptions may use FIN only to finish their update direction.
/// Repeating cancellation after termination is a no-op.
pub fn ClientSession::cancel_request(
  self : ClientSession,
  request_id : RequestId,
) -> Result[Array[SessionAction], ClientSessionError] {
  let request_id = request_id.to_uint64()
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match self.fetches.get(request_id) {
    Some(fetch) if fetch.locally_initiated && !fetch.fill =>
      return self.cancel_fetch(RequestId(request_id))
    _ => ()
  }
  match self.requests.get(request_id) {
    Some(request) => {
      if request.kind == Subscribing && request.locally_initiated {
        self.forget_desired_subscription(request.track, request.parameters)
      }
      let publisher_pending_publish_done = match request.stream {
        Some(stream) => self.has_pending_publish_done(stream)
        None => false
      }
      if request.lifetime.cancelled ||
        (request.is_fully_terminal() && !publisher_pending_publish_done) {
        return Ok([])
      }
      let fill_actions = if request.kind == Subscribing {
        self.remove_fill_fetch(request_id, 1UL)
      } else {
        []
      }
      match request.stream {
        Some(stream) =>
          Ok(
            self.finish_actions(
              fill_actions + self.end_request_stream(stream, Cancel(1UL)),
            ),
          )
        None => {
          request.mark_terminal()
          request.lifetime = request.lifetime.advance(Cancel(1UL), false)
          request.response_buffer = b""
          request.pending_local_update = None
          Ok(self.finish_actions(fill_actions))
        }
      }
    }
    None if self.namespace_requests.get(request_id) is Some(request) => {
      if request.lifetime.cancelled || request.state == NamespaceTerminal {
        return Ok([])
      }
      match request.stream {
        Some(stream) =>
          Ok(
            self.finish_actions(self.end_namespace_request(stream, Cancel(1UL))),
          )
        None => {
          request.state = NamespaceTerminal
          request.lifetime = request.lifetime.advance(Cancel(1UL), false)
          Ok(self.finish_actions([]))
        }
      }
    }
    None if self.namespace_subscriptions.get(request_id) is Some(_) =>
      self.cancel_namespace_subscription(request_id)
    None if self.track_status_requests.get(request_id) is Some(request) =>
      match request.stream {
        Some(stream) =>
          Ok(self.finish_actions(self.end_request_stream(stream, Cancel(1UL))))
        None => {
          request.state = TrackStatusTerminal
          request.lifetime = request.lifetime.advance(Cancel(1UL), false)
          Ok(self.finish_actions([]))
        }
      }
    None if self.subscribe_tracks_requests.get(request_id) is Some(request) =>
      match request.stream {
        Some(stream) =>
          Ok(self.finish_actions(self.end_request_stream(stream, Cancel(1UL))))
        None => {
          request.state = SubscribeTracksTerminal
          request.lifetime = request.lifetime.advance(Cancel(1UL), false)
          Ok(self.finish_actions([]))
        }
      }
    None =>
      match self.peer_request_ids.get(request_id) {
        Some(stream) => {
          let actions = if self.inbound_namespace_subscriptions.get(stream)
            is Some(_) {
            self.end_inbound_namespace_subscription(stream, Cancel(1UL))
          } else {
            self.end_request_stream(stream, Cancel(1UL))
          }
          Ok(self.finish_actions(actions))
        }
        None => Err(UnknownRequest)
      }
  }
}

///|
fn ClientSession::end_request_stream(
  self : ClientSession,
  stream : Int64,
  event : @lifecycle.RequestLifetimeEvent,
) -> Array[SessionAction] {
  if self.track_status_streams.get(stream) is Some(_) ||
    self.inbound_track_status.get(stream) is Some(_) {
    return self.end_track_status_request(stream, event)
  }
  if self.subscribe_tracks_streams.get(stream) is Some(_) ||
    self.inbound_subscribe_tracks.get(stream) is Some(_) {
    return self.end_subscribe_tracks_request(stream, event)
  }
  self.request_goaway_deadlines.remove(stream)
  match self.fetch_streams.get(stream) {
    Some(request_id) => {
      let fetch = self.fetches.get(request_id).unwrap()
      let update = fetch.lifetime.transition(event, true)
      fetch.lifetime = update.state
      let effects = update.actions
      if !effects.abort_send && !effects.stop_receiving && !effects.notify_end {
        return []
      }
      let code = fetch.lifetime.cancel_error_code.unwrap()
      let actions : Array[SessionAction] = []
      if effects.abort_send {
        actions.push(AbortSend(stream, code))
      }
      if effects.stop_receiving {
        actions.push(StopReceiving(stream, code))
      }
      return self.terminate_fetch(
        fetch,
        actions,
        Some(EmitNotice(FetchCancelled(RequestId(request_id), code))),
        if fetch.locally_initiated {
          StopFetchData(code)
        } else {
          AbortFetchData(code)
        },
      )
    }
    None => ()
  }
  if self.inbound_subscriptions.get(stream) is Some(_) {
    return self.end_inbound_subscription(stream, event)
  }
  if self.inbound_namespace_subscriptions.get(stream) is Some(_) {
    return self.end_inbound_namespace_subscription(stream, event)
  }
  if self.namespace_subscription_streams.get(stream) is Some(_) {
    return self.end_namespace_subscription(stream, event)
  }
  if self.namespace_request_streams.get(stream) is Some(_) {
    return self.end_namespace_request(stream, event)
  }
  guard self.request_streams.get(stream) is Some(request_id) else { return [] }
  let request = self.requests.get(request_id).unwrap()
  let publisher_pending_publish_done = self.has_pending_publish_done(stream)
  if request.is_fully_terminal() &&
    !publisher_pending_publish_done &&
    !request.lifetime.cancelled {
    return []
  }
  let update = request.lifetime.transition(event, true)
  request.lifetime = update.state
  let effects = update.actions
  if !effects.abort_send && !effects.stop_receiving && !effects.notify_end {
    return []
  }
  let error_code = request.lifetime.cancel_error_code.unwrap()
  request.mark_terminal()
  if request.kind != Subscribing ||
    request.is_accepted() ||
    request.lifetime.peer_send_closed {
    request.response_buffer = b""
  }
  request.pending_local_update = None
  request.object_drain.cancel()

  let actions : Array[SessionAction] = []
  if effects.abort_send {
    actions.push(AbortSend(stream, error_code))
  }
  if effects.stop_receiving {
    actions.push(StopReceiving(stream, error_code))
  }
  actions.append(self.cancel_outgoing_object_streams(stream, error_code))
  if request.kind == Subscribing {
    actions.append(self.cancel_incoming_object_streams(request_id, error_code))
  }
  if request.kind == Publishing {
    let child_streams = self.inbound_subscriptions
      .iter()
      .filter_map(fn(entry) {
        let (child_stream, inbound) = entry
        if inbound.publisher_request_id == request_id &&
          (
            inbound.state != Ended ||
            self.has_pending_publish_done(child_stream)
          ) {
          Some(child_stream)
        } else {
          None
        }
      })
      .to_array()
    for child_stream in child_streams {
      for
        action in self.end_inbound_subscription(
          child_stream,
          Cancel(error_code),
        ) {
        actions.push(action)
      }
    }
  }
  if effects.notify_end {
    actions.push(
      EmitNotice(
        SubscriptionEnded(
          RequestId(request_id),
          StreamId(stream),
          request.track,
        ),
      ),
    )
  }
  actions
}

///|
fn ClientSession::cancel_outgoing_object_streams(
  self : ClientSession,
  subscription_stream : Int64,
  error_code : UInt64,
) -> Array[SessionAction] {
  match self.published_subscriptions.get(subscription_stream) {
    Some(subscription) => {
      subscription.pending_updates = []
      subscription.pending_failure = None
    }
    None => ()
  }
  let (streams, actions) = self.abort_subscription_object_streams(
    subscription_stream, error_code,
  )
  for stream in streams {
    self.close_outgoing_object_stream(stream)
  }
  self.published_subscriptions.remove(subscription_stream)
  actions
}

///|
fn ClientSession::has_pending_publish_done(
  self : ClientSession,
  subscription_stream : Int64,
) -> Bool {
  match self.published_subscriptions.get(subscription_stream) {
    Some(subscription) => subscription.pending_failure is Some(_)
    None => false
  }
}

///|
fn ClientSession::cancel_incoming_object_streams(
  self : ClientSession,
  request_id : UInt64,
  error_code : UInt64,
) -> Array[SessionAction] {
  let object_streams = self.incoming_object_streams
    .iter()
    .filter_map(fn(entry) {
      let (stream, state) = entry
      if state.request_id == Some(request_id) {
        Some(stream)
      } else {
        None
      }
    })
    .to_array()
  let actions : Array[SessionAction] = []
  for object_stream in object_streams {
    self.incoming_object_streams.remove(object_stream)
    self.ignored_object_streams[object_stream] = {
      request_id,
      counted_active: true,
    }
    actions.push(StopReceiving(object_stream, error_code))
  }
  actions
}
