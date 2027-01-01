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
    self.requests.next_track_alias,
    self.track_aliases_in_use(),
  )
  self.requests.next_track_alias = allocation.next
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
  for (_, request) in self.requests.all_track_requests() {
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
  self.requests.insert_track_request(request_id, {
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
  })
  self.requests.raise_group_id_cursor(track, initial_group_id)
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
  self.requests.insert_track_request(request_id, {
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
  })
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
