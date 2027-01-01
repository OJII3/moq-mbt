///|
fn max_cache_duration_ms(properties : Bytes) -> UInt64? {
  match
    @protocol.find_track_property_varint(
      properties, @protocol.track_property_max_cache_duration,
    ) {
    Ok(Some(value)) => Some(value)
    _ => None
  }
}

///|
fn track_properties_dynamic_groups(properties : Bytes) -> Bool {
  match
    @protocol.find_track_property_varint(
      properties, @protocol.track_property_dynamic_groups,
    ) {
    Ok(Some(value)) => value == 1UL
    _ => false
  }
}

///|
fn forward_parameter_value(
  parameters : Array[@protocol.MessageParameter],
) -> Bool? {
  for parameter in parameters {
    if parameter is Forward(enabled) {
      return Some(enabled)
    }
  }
  None
}

///|
fn new_group_request_parameter(
  parameters : Array[@protocol.MessageParameter],
) -> UInt64? {
  for parameter in parameters {
    if parameter is NewGroupRequest(value) {
      return Some(value)
    }
  }
  None
}

///|
/// Draft 22 §9.20.19: a relay does not send a NEW_GROUP_REQUEST upstream when a
/// non-zero value is at or below the Largest Group, or when an equal or greater
/// request is already outstanding or pending.
fn new_group_request_suppressed(
  hub : HubTrack,
  outstanding_new_group : (UInt64, UInt64)?,
  pending_new_group : UInt64?,
  value : UInt64,
) -> Bool {
  match hub.largest_object {
    Some((group, _)) => if value != 0UL && value <= group { return true }
    None => ()
  }
  match outstanding_new_group {
    Some((outstanding, _)) => if outstanding >= value { return true }
    None => ()
  }
  match pending_new_group {
    Some(pending) => pending >= value
    None => false
  }
}

///|
fn fill_timeout_ms_parameter(
  parameters : Array[@protocol.MessageParameter],
) -> UInt64? {
  for parameter in parameters {
    if parameter is FillTimeout(value) {
      return Some(value)
    }
  }
  None
}

///|
priv struct PublisherSourceInfo {
  track_key : String
  cache_duration_ms : UInt64?
}

///|
fn publisher_source_for_request(
  conn : RelayConnection,
  request_id : @session.RequestId,
) -> PublisherSourceInfo? {
  match conn.publishers.get(request_id) {
    Some(publisher) =>
      Some({
        track_key: publisher.track_key,
        cache_duration_ms: publisher.cache_duration_ms,
      })
    None =>
      match conn.upstream_subscriptions.get(request_id) {
        Some(subscription) if subscription.accepted =>
          Some({
            track_key: subscription.track_key,
            cache_duration_ms: subscription.cache_duration_ms,
          })
        _ => None
      }
  }
}

///|
fn connection_has_inbound_publisher_for_track(
  conn : RelayConnection,
  key : String,
) -> Bool {
  for request_id in sorted_request_id_keys(conn.publishers) {
    guard conn.publishers.get(request_id) is Some(publisher) else { continue }
    if publisher.track_key == key {
      return true
    }
  }
  false
}

///|
fn connection_has_upstream_subscription_for_track(
  conn : RelayConnection,
  key : String,
) -> Bool {
  for request_id in sorted_request_id_keys(conn.upstream_subscriptions) {
    guard conn.upstream_subscriptions.get(request_id) is Some(subscription) else {
      continue
    }
    if subscription.track_key == key {
      return true
    }
  }
  false
}

///|
/// Minimal upstream SUBSCRIBE parameters: forward the downstream
/// NEW_GROUP_REQUEST (Draft 22 §9.20.19) and normalized Authorization Token,
/// and request the whole Track unpaused.
fn upstream_subscribe_parameters(
  track : @protocol.TrackName,
  downstream_parameters : Array[@protocol.MessageParameter],
) -> Array[@protocol.MessageParameter] {
  ignore(track)
  let result : Array[@protocol.MessageParameter] = []
  for parameter in downstream_parameters {
    match parameter {
      NewGroupRequest(value) => result.push(NewGroupRequest(value))
      AuthorizationToken(token) =>
        match forwardable_auth_token(token) {
          Some(value) => result.push(value)
          None => ()
        }
      _ => ()
    }
  }
  result
}

///|
fn RelayCore::clear_outstanding_new_groups(
  self : RelayCore,
  hub : HubTrack,
) -> Unit {
  for connection_id in sorted_int64_keys(hub.upstream_by_connection) {
    guard hub.upstream_by_connection.get(connection_id) is Some(request_id) else {
      continue
    }
    match self.connections.get(connection_id) {
      Some(conn) =>
        match conn.upstream_subscriptions.get(request_id) {
          Some(subscription) => subscription.source.outstanding_new_group = None
          None => ()
        }
      None => ()
    }
  }
  for source in hub.publishers {
    match self.connections.get(source.connection_id) {
      Some(conn) =>
        match conn.publishers.get(source.request_id) {
          Some(publisher) => publisher.source.outstanding_new_group = None
          None => ()
        }
      None => ()
    }
  }
}
