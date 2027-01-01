///|
fn merge_subscription_parameters(
  current : Array[@protocol.MessageParameter],
  updates : Array[@protocol.MessageParameter],
) -> Array[@protocol.MessageParameter] {
  let merged : Array[@protocol.MessageParameter] = []
  let mut current_index = 0
  let mut update_index = 0
  while current_index < current.length() || update_index < updates.length() {
    if current_index == current.length() {
      merged.push(updates[update_index])
      update_index = update_index + 1
    } else if update_index == updates.length() {
      merged.push(current[current_index])
      current_index = current_index + 1
    } else {
      let current_kind = current[current_index].kind()
      let update_kind = updates[update_index].kind()
      if current_kind < update_kind {
        merged.push(current[current_index])
        current_index = current_index + 1
      } else if update_kind < current_kind {
        merged.push(updates[update_index])
        update_index = update_index + 1
      } else {
        while current_index < current.length() &&
              current[current_index].kind() == current_kind {
          current_index = current_index + 1
        }
        while update_index < updates.length() &&
              updates[update_index].kind() == update_kind {
          merged.push(updates[update_index])
          update_index = update_index + 1
        }
      }
    }
  }
  merged
}

///|
/// FILL_PARAMETERS (Draft 22) applies only to the message that carries it, so it
/// is not retained as subscription state.
fn without_fill_parameters(
  parameters : Array[@protocol.MessageParameter],
) -> Array[@protocol.MessageParameter] {
  parameters.filter(fn(parameter) { !(parameter is FillParameters(_)) })
}

///|
fn subscription_forward(parameters : Array[@protocol.MessageParameter]) -> Bool {
  @protocol.forward_requested(parameters)
}

///|
fn Session::reject_published_subscription_updates(
  self : Session,
  stream : StreamId,
  subscription : PublishedSubscription,
  owner : SubscriptionPublisher,
  rejected_updates : Array[RequestId],
  error : @protocol.RequestErrorMessage,
) -> Result[Array[SessionAction], SessionError] {
  let bytes = match @protocol.encode_request_error(error) {
    Ok(value) => value
    Err(value) => return Err(Encoding(value))
  }
  let request_id = owner.subscription_request_id
  subscription.pending_updates = []
  if owner.local_publish() {
    if self.requests.track_request(request_id) is Some(request) {
      request.mark_terminal()
    }
  } else if self.requests.inbound_subscription(stream) is Some(inbound) {
    inbound.core.state = Terminal
  }
  subscription.pending_failure = Some({
    code: 8UL,
    stream_count: subscription.opened_stream_count,
    reason: b"",
  })
  let actions : Array[SessionAction] = []
  for rejected_id in rejected_updates {
    actions.push(SendChunk(stream, bytes))
    self.emit_notice(
      Subscribe(
        PeerSubscriptionUpdateRejectedNotice(
          InboundRequestUpdate::new(request_id, rejected_id, stream),
          error,
        ),
      ),
    )
  }
  actions.append(self.remove_fill_fetches(request_id, error.code))
  actions.append(self.stop_subscription_object_sends(stream, 0UL))
  actions.append(self.finish_failed_subscription(stream))
  self.release_peer_update_ids(rejected_updates)
  Ok(actions)
}

///|
fn Session::receive_peer_subscription_update(
  self : Session,
  stream : StreamId,
  message : @protocol.RequestUpdateMessage,
) -> Result[Array[SessionAction], SessionError] {
  if !self.peer_request_id_valid(message.request_id) {
    return Err(InvalidRequestId)
  }
  let update_id = RequestId(message.request_id)
  if self.peer_request_id_seen(update_id) {
    return Err(DuplicateRequestId)
  }
  match self.requests.published_subscription(stream) {
    Some(subscription) =>
      match
        self.ensure_request_update_allowed(
          subscription.pending_updates.length(),
        ) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
    None => ()
  }
  let resolved = self.resolve_inbound_auth_tokens(message.parameters)
  let mut token_reject : UInt64? = None
  let parameters = match resolved {
    Ok(value) => value
    Err(Close(error)) => return Err(error)
    Err(Reject(code)) => {
      token_reject = Some(code)
      []
    }
  }
  let owner = match self.active_subscription_publisher(stream) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  let request_id = owner.subscription_request_id
  guard self.requests.published_subscription(stream) is Some(subscription) else {
    return Err(SubscriptionNotAccepted)
  }
  if token_reject is Some(code) {
    match self.register_peer_update_id(update_id, stream) {
      Ok(_) => ()
      Err(error) => return Err(error)
    }
    let rejected_updates = subscription.pending_updates.map(fn(pending) {
      pending.request_id
    })
    rejected_updates.push(update_id)
    return self.reject_published_subscription_updates(
      stream,
      subscription,
      owner,
      rejected_updates,
      auth_token_request_error(code),
    )
  }
  match self.register_peer_update_id(update_id, stream) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if @protocol.parameters_reference_reserved_namespace(parameters) {
    let rejected_updates = subscription.pending_updates.map(fn(pending) {
      pending.request_id
    })
    rejected_updates.push(update_id)
    return self.reject_published_subscription_updates(
      stream,
      subscription,
      owner,
      rejected_updates,
      @protocol.RequestErrorMessage::does_not_exist(),
    )
  }
  if self.control.goaway_sent() {
    let rejected_updates = subscription.pending_updates.map(fn(pending) {
      pending.request_id
    })
    rejected_updates.push(update_id)
    return self.reject_published_subscription_updates(
      stream,
      subscription,
      owner,
      rejected_updates,
      @protocol.RequestErrorMessage::going_away(),
    )
  }
  let previous = if subscription.pending_updates.is_empty() {
    subscription.parameters
  } else {
    subscription.pending_updates[subscription.pending_updates.length() - 1].effective_parameters
  }
  let effective_parameters = without_fill_parameters(
    merge_subscription_parameters(previous, parameters),
  )
  let pending = PendingSubscriptionUpdate::{
    request_id: update_id,
    effective_parameters,
    desired_parameters: [],
    location_filter_updated: subscription_filter_parameter(parameters)
    is Some(_),
    range_filter_updated: subscription_has_range_filter_update(parameters),
    fill: fill_parameter_list(parameters),
  }
  if range_filters_invalid(effective_parameters, self.local_max_filter_ranges) {
    subscription.pending_updates.push(pending)
    return self.reject_subscription_update(
      InboundRequestUpdate::new(request_id, update_id, stream),
      @protocol.RequestErrorMessage::invalid_filter(),
    )
  }
  subscription.pending_updates.push(pending)
  self.emit_notice(
    Subscribe(
      PeerSubscriptionUpdateRequestedNotice(
        InboundRequestUpdate::new(request_id, update_id, stream),
        parameters,
        effective_parameters,
      ),
    ),
  )
  Ok([])
}

///|
/// Only one outgoing update can be pending because its response carries no
/// Request ID (Draft 22).
/// @effects-api
fn Session::update_subscription(
  self : Session,
  request_id : RequestId,
  parameters : Array[@protocol.MessageParameter],
) -> Result[(RequestId, Array[SessionAction]), SessionError] {
  match self.ensure_new_request_allowed() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if @protocol.parameters_reference_reserved_namespace(parameters) {
    return Err(ReservedNamespace)
  }
  guard self.requests.track_request(request_id) is Some(request) else {
    return Err(UnknownRequest)
  }
  if request.kind != Subscribing ||
    !request.is_accepted() ||
    request.core.lifetime.local_send_closed ||
    request.is_terminal() ||
    request.update_failed {
    return Err(SubscriptionNotAccepted)
  }
  if request.pending_local_update is Some(_) {
    return Err(RequestUpdatePending)
  }
  for parameter in parameters {
    if parameter is NewGroupRequest(_) && !request.dynamic_groups {
      return Err(
        Encoding(@protocol.EncodeError::new(InvalidParameterValue(0x32))),
      )
    }
  }
  guard request.core.stream is Some(stream) else {
    return Err(SubscriptionNotAccepted)
  }
  let prepared = match self.prepare_outbound_parameters(stream, parameters) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  let update_id = self.allocate_request_id()
  let bytes = match
    @protocol.encode_request_update(
      { request_id: update_id.to_uint64(), parameters: prepared.parameters, },
      RequestStream,
    ) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  let effective_parameters = without_fill_parameters(
    merge_subscription_parameters(request.parameters, prepared.parameters),
  )
  if range_filters_invalid(effective_parameters, self.peer_max_filter_ranges) {
    return Err(InvalidFilter)
  }
  let fill = fill_parameter_list(prepared.parameters)
  let normalized_update = match
    self.desired_subscription_parameters(parameters) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  let desired_parameters = merge_subscription_parameters(
    request.desired_parameters,
    normalized_update,
  )
  self.commit_outbound_parameters(prepared)
  request.pending_local_update = Some({
    request_id: update_id,
    effective_parameters,
    desired_parameters,
    location_filter_updated: subscription_filter_parameter(prepared.parameters)
    is Some(_),
    range_filter_updated: subscription_has_range_filter_update(
      prepared.parameters,
    ),
    fill,
  })
  if fill is Some(inner) {
    self.register_fill_fetch(
      request_id,
      update_id,
      request.track,
      fetch_location(0UL, 0UL),
      fetch_location(0xffffffffffffffffUL, 0UL),
      true,
      without_fill_parameters(
        merge_subscription_parameters(effective_parameters, inner),
      ),
    )
  }
  Ok((update_id, self.finish_actions([SendChunk(stream, bytes)])))
}

///|
/// The greater of two locations, or whichever is known.
fn larger_location(
  left : (UInt64, UInt64)?,
  right : (UInt64, UInt64)?,
) -> (UInt64, UInt64)? {
  match (left, right) {
    (None, None) => None
    (Some(value), None) | (None, Some(value)) => Some(value)
    (Some(left), Some(right)) =>
      if left.0 > right.0 || (left.0 == right.0 && left.1 >= right.1) {
        Some(left)
      } else {
        Some(right)
      }
  }
}

///|
fn location_advances(
  current : (UInt64, UInt64)?,
  group_id : UInt64,
  object_id : UInt64,
) -> Bool {
  match current {
    None => true
    Some((group, object)) =>
      group_id > group || (group_id == group && object_id > object)
  }
}

///|
/// Sends PUBLISH_STATE_NOTIFY (Draft 22 §9.10) on an accepted subscription
/// stream as its publisher. Only LARGEST_OBJECT, FORWARD, and LOCATION_FILTER
/// may appear.
///
/// When LARGEST_OBJECT is omitted, the monotonic maximum of the tracked largest
/// published location and any LARGEST_OBJECT already known for the subscription
/// is sent. An explicit LARGEST_OBJECT that advances beyond the tracked largest
/// is recorded with `note_published_location`, which also raises the track's
/// Group ID cursor and resolves pending joining locations at the new tail; it is
/// only called on a strict advance so stale locations cannot resolve them
/// backwards.
///
/// Draft 22 §9.10: a publisher MUST NOT use PUBLISH_STATE_NOTIFY to change a
/// subscriber-controlled subscription parameter unless the subscriber requested
/// the change. FORWARD and LOCATION_FILTER are accepted because they are in the
/// message scope, but the caller must only report state the subscriber requested
/// or the publisher's current state (§9.20.9, §9.20.18).
/// @effects-api
fn Session::publish_state_notify(
  self : Session,
  subscription_stream : StreamId,
  parameters : Array[@protocol.MessageParameter],
) -> Result[Array[SessionAction], SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let publisher = match
    self.active_subscription_publisher(subscription_stream) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  guard self.requests.published_subscription(subscription_stream)
    is Some(subscription) else {
    return Err(UnexpectedMessage)
  }
  if subscription.pending_failure is Some(_) {
    return Err(SubscriptionNotAccepted)
  }
  if !subscription.pending_updates.is_empty() {
    return Err(RequestUpdatePending)
  }
  let publisher_request_id = publisher.publisher_request_id
  let tracked_largest = self.requests.largest_published_location(
    publisher_request_id,
  )
  let known_largest = larger_location(
    tracked_largest,
    subscription_largest_location(subscription.parameters),
  )
  let effective_largest = match subscription_largest_location(parameters) {
    Some(explicit) => larger_location(Some(explicit), known_largest)
    None => known_largest
  }
  let wire_parameters = match effective_largest {
    Some((group_id, object_id)) =>
      match subscription_largest_location(parameters) {
        Some((explicit_group, explicit_object)) if explicit_group == group_id &&
          explicit_object == object_id => parameters
        _ =>
          merge_subscription_parameters(parameters, [
            LargestObject(group_id, object_id),
          ])
      }
    None => parameters
  }
  let message = @protocol.PublishStateNotifyMessage::{
    parameters: wire_parameters,
  }
  let bytes = match @protocol.encode_publish_state_notify(message) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  let was_forwarding = subscription.forward
  let location_filter_updated = subscription_filter_parameter(wire_parameters)
    is Some(_)
  let merged = merge_subscription_parameters(
    subscription.parameters,
    without_fill_parameters(wire_parameters),
  )
  subscription.parameters = merged
  subscription.forward = subscription_forward(merged)
  let reference_largest = match effective_largest {
    Some(value) => Some(value)
    None => self.requests.largest_published_location(publisher_request_id)
  }
  if location_filter_updated {
    subscription.resolved_filter = resolve_subscription_filter(
      merged, reference_largest,
    )
  }
  if !was_forwarding && subscription.forward {
    subscription.joining_location = match reference_largest {
      Some((group_id, object_id)) =>
        Some({ group: group_id, object: object_id, })
      None => None
    }
  }
  if subscription.forward && subscription.joining_location is None {
    self.add_pending_joining_location(publisher_request_id, subscription_stream)
  } else {
    self.remove_pending_joining_location(
      publisher_request_id, subscription_stream,
    )
  }
  match effective_largest {
    Some((group_id, object_id)) =>
      if location_advances(tracked_largest, group_id, object_id) {
        self.note_published_location(publisher_request_id, group_id, object_id)
      }
    None => ()
  }
  let actions : Array[SessionAction] = [SendChunk(subscription_stream, bytes)]
  if was_forwarding && !subscription.forward {
    actions.append(
      self.stop_subscription_object_sends(subscription_stream, 0UL),
    )
  }
  Ok(self.finish_actions(actions))
}

///|
#warnings("-missing_doc")
/// @effects-api
fn Session::accept_subscription_update(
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
  guard self.requests.published_subscription(stream) is Some(subscription) else {
    return Err(UnknownStream)
  }
  if subscription.request_id != request_id {
    return Err(UnknownRequest)
  }
  if subscription.pending_failure is Some(_) {
    return Err(SubscriptionNotAccepted)
  }
  if subscription.pending_updates.is_empty() ||
    subscription.pending_updates[0].request_id != update_id {
    return Err(RequestUpdatePending)
  }
  let pending = subscription.pending_updates[0]
  let location_filter_was_updated = pending.location_filter_updated
  let range_filter_was_updated = pending.range_filter_updated
  let publisher_request_id = match self.subscription_stream_publisher(stream) {
    Some(publisher) => publisher.publisher_request_id
    None => return Err(UnknownStream)
  }
  let response_largest = match
    subscription_largest_location(response.parameters) {
    Some(value) => Some(value)
    None => self.requests.largest_published_location(publisher_request_id)
  }
  let track_properties = match
    self.requests.track_request(publisher_request_id) {
    Some(request) => request.properties
    None => b""
  }
  let mut response_parameters = response.parameters
  let was_forwarding = subscription.forward
  let forwarding = subscription_forward(pending.effective_parameters)
  if !was_forwarding &&
    forwarding &&
    subscription_largest_location(response.parameters) is None {
    match response_largest {
      Some((group_id, object_id)) =>
        response_parameters = merge_subscription_parameters(
          response_parameters,
          [LargestObject(group_id, object_id)],
        )
      None => ()
    }
  }
  if location_filter_was_updated &&
    subscription_has_relative_filter(pending.effective_parameters) &&
    subscription_largest_location(response.parameters) is None {
    match response_largest {
      Some((group_id, object_id)) =>
        response_parameters = merge_subscription_parameters(
          response_parameters,
          [LargestObject(group_id, object_id)],
        )
      None => ()
    }
  }
  let response = @protocol.RequestOkMessage::{
    parameters: response_parameters,
    properties: response.properties,
  }
  let response_bytes = match
    @protocol.encode_request_ok(response, RequestUpdate) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  let fill_track = match pending.fill {
    Some(_) =>
      match self.requests.track_request(publisher_request_id) {
        Some(request) => Some(request.track)
        None => return Err(UnknownRequest)
      }
    None => None
  }
  ignore(subscription.pending_updates.remove(0))
  self.release_peer_update_id(pending.request_id)
  subscription.parameters = pending.effective_parameters
  match self.requests.inbound_subscription(stream) {
    Some(inbound) =>
      inbound.group_order = subscription_group_order(
        subscription.parameters,
        track_properties,
      )
    None => ()
  }
  subscription.forward = forwarding
  subscription.object_timeout = resolve_delivery_timeout(
    track_properties,
    subscription.parameters,
    @protocol.track_property_object_delivery_timeout,
  )
  subscription.subgroup_timeout = resolve_delivery_timeout(
    track_properties,
    subscription.parameters,
    @protocol.track_property_subgroup_delivery_timeout,
  )
  if !was_forwarding && forwarding {
    subscription.joining_location = match response_largest {
      Some((group_id, object_id)) =>
        Some({ group: group_id, object: object_id, })
      None => None
    }
  }
  if forwarding && subscription.joining_location is None {
    self.add_pending_joining_location(publisher_request_id, stream)
  } else {
    self.remove_pending_joining_location(publisher_request_id, stream)
  }
  if location_filter_was_updated {
    subscription.resolved_filter = resolve_subscription_filter(
      subscription.parameters,
      response_largest,
    )
  }
  if range_filter_was_updated {
    subscription.resolved_range_filters = resolve_range_filters(
      subscription.parameters,
      track_properties,
    )
  }
  let actions : Array[SessionAction] = [SendChunk(stream, response_bytes)]
  if was_forwarding && !forwarding {
    actions.append(self.stop_subscription_object_sends(stream, 0UL))
  }
  if pending.fill is Some(fill) {
    let track = match fill_track {
      Some(track) => track
      None => return Err(UnknownRequest)
    }
    let filter = fill_location_filter(fill, subscription.parameters)
    match resolve_fill_range(filter, response_largest) {
      Some((start, end)) => {
        self.register_fill_fetch(
          request_id,
          update_id,
          track,
          start,
          end,
          false,
          without_fill_parameters(
            merge_subscription_parameters(subscription.parameters, fill),
          ),
        )
        subscription.opened_stream_count = subscription.opened_stream_count +
          1UL
        actions.push(OpenStream(Unidirectional, FetchData(update_id)))
      }
      None => ()
    }
  }
  self.emit_notice(
    Subscribe(
      PeerSubscriptionUpdateAcceptedNotice(
        InboundRequestUpdate::new(request_id, update_id, stream),
        subscription.parameters,
      ),
    ),
  )
  Ok(self.finish_actions(actions))
}

///|
/// Terminates the subscription with UPDATE_FAILED.
/// @effects-api
fn Session::reject_subscription_update(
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
  guard self.requests.published_subscription(stream) is Some(subscription) else {
    return Err(UnknownStream)
  }
  if subscription.request_id != request_id {
    return Err(UnknownRequest)
  }
  if subscription.pending_failure is Some(_) {
    return Err(SubscriptionNotAccepted)
  }
  if subscription.pending_updates.is_empty() ||
    subscription.pending_updates[0].request_id != update_id {
    return Err(RequestUpdatePending)
  }
  let error_bytes = match @protocol.encode_request_error(error) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  let rejected_updates = subscription.pending_updates.map(fn(pending) {
    pending.request_id
  })
  subscription.pending_updates = []
  self.release_peer_update_ids(rejected_updates)
  match self.subscription_stream_publisher(stream) {
    Some(owner) if !owner.local_publish() =>
      match self.requests.inbound_subscription(stream) {
        Some(inbound) => inbound.core.state = Terminal
        None => ()
      }
    _ =>
      if self.requests.track_request(subscription.request_id) is Some(request) {
        request.mark_terminal()
      }
  }
  let failure = @protocol.PublishDoneMessage::{
    code: 8UL,
    stream_count: subscription.opened_stream_count,
    reason: b"",
  }
  subscription.pending_failure = Some(failure)
  let actions : Array[SessionAction] = [SendChunk(stream, error_bytes)]
  actions.append(self.remove_fill_fetches(request_id, error.code))
  actions.append(self.stop_subscription_object_sends(stream, 0UL))
  actions.append(self.finish_failed_subscription(stream))
  Ok(self.finish_actions(actions))
}

///|
fn Session::abort_subscription_object_streams(
  self : Session,
  subscription_stream : StreamId,
  error_code : UInt64,
) -> (Array[StreamId], Array[SessionAction]) {
  self.objects.cancel_pending_for_subscription(subscription_stream, error_code)
  let streams = self.objects.outgoing_streams_for(subscription_stream)
  let actions : Array[SessionAction] = []
  for stream in streams {
    if self.objects.outgoing(stream) is Some(outgoing) {
      if !outgoing.abort_sent {
        outgoing.abort_sent = true
        actions.push(AbortSend(stream, error_code))
      }
    }
  }
  (streams, actions)
}

///|
fn Session::stop_subscription_object_sends(
  self : Session,
  subscription_stream : StreamId,
  error_code : UInt64,
) -> Array[SessionAction] {
  let (_, actions) = self.abort_subscription_object_streams(
    subscription_stream, error_code,
  )
  actions
}

///|
fn Session::finish_failed_subscription(
  self : Session,
  stream : StreamId,
) -> Array[SessionAction] {
  guard self.requests.published_subscription(stream) is Some(subscription) else {
    return []
  }
  if subscription.open_stream_count != 0UL ||
    self.has_pending_object_streams(stream) {
    return []
  }
  let done : @protocol.PublishDoneMessage = match subscription.pending_failure {
    Some(value) =>
      {
        code: value.code,
        stream_count: subscription.opened_stream_count,
        reason: value.reason,
      }
    None => return []
  }
  subscription.pending_failure = None
  let bytes = match @protocol.encode_publish_done(done) {
    Ok(value) => value
    Err(_) => return []
  }
  self.note_request_local_fin(stream)
  self.emit_notice(Publish(PublishDoneNotice(subscription.request_id, done)))
  [SendFin(stream, bytes)]
}
