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
      let current_kind = current[current_index].kind
      let update_kind = updates[update_index].kind
      if current_kind < update_kind {
        merged.push(current[current_index])
        current_index = current_index + 1
      } else if update_kind < current_kind {
        merged.push(updates[update_index])
        update_index = update_index + 1
      } else {
        while current_index < current.length() &&
              current[current_index].kind == current_kind {
          current_index = current_index + 1
        }
        while update_index < updates.length() &&
              updates[update_index].kind == update_kind {
          merged.push(updates[update_index])
          update_index = update_index + 1
        }
      }
    }
  }
  merged
}

///|
/// FILL_PARAMETERS applies only to the message that carries it, so it is not
/// retained as subscription state.
fn without_fill_parameters(
  parameters : Array[@protocol.MessageParameter],
) -> Array[@protocol.MessageParameter] {
  parameters.filter(fn(parameter) { parameter.kind != 0x23UL })
}

///|
fn subscription_forward(parameters : Array[@protocol.MessageParameter]) -> Bool {
  @protocol.forward_requested(parameters)
}

///|
fn ClientSession::receive_peer_subscription_update(
  self : ClientSession,
  stream : Int64,
  message : @protocol.RequestUpdateMessage,
) -> Result[Array[SessionAction], ClientSessionError] {
  if (message.request_id & 1UL) != 1UL {
    return Err(InvalidRequestId)
  }
  if self.peer_request_ids.get(message.request_id) is Some(_) {
    return Err(DuplicateRequestId)
  }
  let request_id = match self.request_stream_routes.get(stream) {
    Some(InboundSubscription(_)) => {
      let inbound = self.inbound_subscriptions.get(stream).unwrap()
      if !inbound.state.is_accepted() {
        return Err(SubscriptionNotAccepted)
      }
      inbound.request_id
    }
    Some(TrackResponse(request_id)) => {
      let request = self.requests.get(request_id).unwrap()
      if request.kind != Publishing ||
        !request.is_accepted() ||
        request.is_terminal() {
        return Err(SubscriptionNotAccepted)
      }
      request_id
    }
    Some(PublicationResponse(request_id)) => {
      let request = self.requests.get(request_id).unwrap()
      if request.kind != Publishing ||
        !request.is_accepted() ||
        request.is_terminal() {
        return Err(SubscriptionNotAccepted)
      }
      request_id
    }
    _ => return Err(UnknownStream)
  }
  guard self.published_subscriptions.get(stream) is Some(subscription) else {
    return Err(SubscriptionNotAccepted)
  }
  self.peer_request_ids[message.request_id] = stream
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
    let rejected_updates = subscription.pending_updates.map(fn(pending) {
      pending.request_id
    })
    rejected_updates.push(message.request_id)
    subscription.pending_updates = []
    match self.request_stream_routes.get(stream) {
      Some(InboundSubscription(_)) =>
        self.inbound_subscriptions.get(stream).unwrap().state = Terminal
      _ =>
        if self.requests.get(request_id) is Some(request) {
          request.mark_terminal()
        }
    }
    subscription.pending_failure = Some({
      code: 8UL,
      stream_count: subscription.opened_stream_count,
      reason: b"",
    })
    let actions : Array[SessionAction] = []
    for update_id in rejected_updates {
      actions.push(SendChunk(stream, bytes))
      self.emit_notice(
        PeerSubscriptionUpdateRejected(
          InboundRequestUpdate::new(
            RequestId(request_id),
            RequestId(update_id),
            StreamId(stream),
          ),
          error,
        ),
      )
    }
    actions.append(self.remove_fill_fetches(request_id, error.code))
    actions.append(self.stop_subscription_object_sends(stream, 0UL))
    actions.append(self.finish_failed_subscription(stream))
    return Ok(actions)
  }
  let previous = if subscription.pending_updates.is_empty() {
    subscription.parameters
  } else {
    subscription.pending_updates[subscription.pending_updates.length() - 1].effective_parameters
  }
  let effective_parameters = without_fill_parameters(
    merge_subscription_parameters(previous, message.parameters),
  )
  let pending = PendingSubscriptionUpdate::{
    request_id: message.request_id,
    effective_parameters,
    location_filter_updated: subscription_filter_parameter(message.parameters)
    is Some(_),
    range_filter_updated: subscription_has_range_filter_update(
      message.parameters,
    ),
    fill: fill_parameter_list(message.parameters),
  }
  if range_filters_invalid(effective_parameters, self.local_max_filter_ranges) {
    subscription.pending_updates.push(pending)
    return self.reject_subscription_update(
      InboundRequestUpdate::new(
        RequestId(request_id),
        RequestId(message.request_id),
        StreamId(stream),
      ),
      { code: 0x36UL, retry_interval: 0UL, reason: b"", redirect: b"", },
    )
  }
  subscription.pending_updates.push(pending)
  self.emit_notice(
    PeerSubscriptionUpdateRequested(
      InboundRequestUpdate::new(
        RequestId(request_id),
        RequestId(message.request_id),
        StreamId(stream),
      ),
      message.parameters,
      effective_parameters,
    ),
  )
  Ok([])
}

///|
/// Send REQUEST_UPDATE on an accepted local SUBSCRIBE. Only one outgoing update
/// can be pending because its response carries no Request ID.
pub fn ClientSession::update_subscription(
  self : ClientSession,
  request_id : RequestId,
  parameters : Array[@protocol.MessageParameter],
) -> Result[(RequestId, Array[SessionAction]), ClientSessionError] {
  let request_id = request_id.to_uint64()
  match self.ensure_new_request_allowed() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  guard self.requests.get(request_id) is Some(request) else {
    return Err(UnknownRequest)
  }
  if request.kind != Subscribing ||
    !request.is_accepted() ||
    request.lifetime.local_send_closed ||
    request.is_terminal() ||
    request.update_failed {
    return Err(SubscriptionNotAccepted)
  }
  if request.pending_local_update is Some(_) {
    return Err(RequestUpdatePending)
  }
  for parameter in parameters {
    if parameter.kind == 0x32 && !request.dynamic_groups {
      return Err(Encoding(InvalidParameterValue(0x32)))
    }
  }
  guard request.stream is Some(stream) else {
    return Err(SubscriptionNotAccepted)
  }
  let update_id = self.allocate_request_id()
  let bytes = match
    @protocol.encode_request_update({ request_id: update_id, parameters, }) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  let effective_parameters = without_fill_parameters(
    merge_subscription_parameters(request.parameters, parameters),
  )
  if range_filters_invalid(effective_parameters, self.peer_max_filter_ranges) {
    return Err(InvalidFilter)
  }
  request.pending_local_update = Some({
    request_id: update_id,
    effective_parameters,
    location_filter_updated: subscription_filter_parameter(parameters)
    is Some(_),
    range_filter_updated: subscription_has_range_filter_update(parameters),
    fill: fill_parameter_list(parameters),
  })
  Ok((RequestId(update_id), self.finish_actions([SendChunk(stream, bytes)])))
}

///|
/// Accept the next peer update waiting on a published subscription.
pub fn ClientSession::accept_subscription_update(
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
  guard self.published_subscriptions.get(stream) is Some(subscription) else {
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
  let publisher_request_id = self
    .publisher_request_for_subscription(stream)
    .unwrap()
  let response_largest = match
    subscription_largest_location(response.parameters) {
    Some(value) => Some(value)
    None => self.largest_published_locations.get(publisher_request_id)
  }
  let mut response_parameters = response.parameters
  let was_forwarding = subscription_forward(subscription.parameters)
  let forwarding = subscription_forward(pending.effective_parameters)
  if !was_forwarding &&
    forwarding &&
    subscription_largest_location(response.parameters) is None {
    match response_largest {
      Some((group_id, object_id)) =>
        response_parameters = merge_subscription_parameters(
          response_parameters,
          [{ kind: 0x09UL, value: Location(group_id, object_id), }],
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
          [{ kind: 0x09UL, value: Location(group_id, object_id), }],
        )
      None => ()
    }
  }
  let response = @protocol.RequestOkMessage::{
    parameters: response_parameters,
    properties: response.properties,
  }
  let response_bytes = match
    @protocol.encode_request_ok_for(response, RequestUpdate) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  ignore(subscription.pending_updates.remove(0))
  subscription.parameters = pending.effective_parameters
  if !was_forwarding && forwarding {
    subscription.joining_location = match response_largest {
      Some((group_id, object_id)) =>
        Some({ group: group_id, object: object_id, })
      None => None
    }
  }
  if location_filter_was_updated {
    subscription.resolved_filter = resolve_subscription_filter(
      subscription.parameters,
      response_largest,
    )
  }
  if range_filter_was_updated {
    let track_properties = match self.requests.get(publisher_request_id) {
      Some(request) => request.properties
      None => b""
    }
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
    let track = self.requests.get(publisher_request_id).unwrap().track
    let filter = fill_location_filter(fill, subscription.parameters)
    match resolve_fill_range(filter, response_largest) {
      Some((start, end)) => {
        self.register_fill_fetch(
          request_id, update_id, track, start, end, false, fill,
        )
        subscription.opened_stream_count = subscription.opened_stream_count +
          1UL
        actions.push(
          OpenStream(Unidirectional, FetchData(RequestId(update_id))),
        )
      }
      None => ()
    }
  }
  self.emit_notice(
    PeerSubscriptionUpdateAccepted(
      InboundRequestUpdate::new(
        RequestId(request_id),
        RequestId(update_id),
        StreamId(stream),
      ),
      subscription.parameters,
    ),
  )
  Ok(self.finish_actions(actions))
}

///|
/// Reject a peer update and terminate the subscription with UPDATE_FAILED.
pub fn ClientSession::reject_subscription_update(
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
  guard self.published_subscriptions.get(stream) is Some(subscription) else {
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
  subscription.pending_updates = []
  match self.request_stream_routes.get(stream) {
    Some(InboundSubscription(_)) =>
      self.inbound_subscriptions.get(stream).unwrap().state = Terminal
    _ =>
      if self.requests.get(subscription.request_id) is Some(request) {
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
fn ClientSession::abort_subscription_object_streams(
  self : ClientSession,
  subscription_stream : Int64,
  error_code : UInt64,
) -> (Array[Int64], Array[SessionAction]) {
  self.pending_object_streams.each(fn(_, pending) {
    if pending.subscription_stream == subscription_stream {
      pending.cancelled_error_code = Some(error_code)
    }
  })
  let streams = self.outgoing_object_streams
    .iter()
    .filter_map(fn(entry) {
      let (stream, pending) = entry
      if pending.subscription_stream == subscription_stream {
        Some(stream)
      } else {
        None
      }
    })
    .to_array()
  let actions : Array[SessionAction] = []
  for stream in streams {
    if self.outgoing_object_streams.get(stream) is Some(outgoing) {
      if !outgoing.abort_sent {
        outgoing.abort_sent = true
        actions.push(AbortSend(stream, error_code))
      }
    }
  }
  (streams, actions)
}

///|
fn ClientSession::stop_subscription_object_sends(
  self : ClientSession,
  subscription_stream : Int64,
  error_code : UInt64,
) -> Array[SessionAction] {
  let (_, actions) = self.abort_subscription_object_streams(
    subscription_stream, error_code,
  )
  actions
}

///|
fn ClientSession::finish_failed_subscription(
  self : ClientSession,
  stream : Int64,
) -> Array[SessionAction] {
  guard self.published_subscriptions.get(stream) is Some(subscription) else {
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
  self.emit_notice(PublishDone(RequestId(subscription.request_id), done))
  [SendFin(stream, bytes)]
}
