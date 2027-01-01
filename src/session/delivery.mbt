///|
let delivery_timeout_error_code : UInt64 = 2UL

///|
fn resolve_delivery_timeout(
  properties : Bytes,
  parameters : Array[@protocol.MessageParameter],
  kind : UInt64,
) -> UInt64 {
  let publisher_timeout = track_property_timeout_or_zero(properties, kind)
  for parameter in parameters {
    let value = match parameter {
      ObjectDeliveryTimeout(value) if kind ==
        @protocol.track_property_object_delivery_timeout => Some(value)
      SubgroupDeliveryTimeout(value) if kind ==
        @protocol.track_property_subgroup_delivery_timeout => Some(value)
      _ => None
    }
    match value {
      Some(value) =>
        return @primitives.min_nonzero_timeout(publisher_timeout, value)
      None => ()
    }
  }
  publisher_timeout
}

///|
/// Recompute one delivery timeout after an update only when the update carries
/// that timeout parameter, so an unrelated update keeps the subscription's
/// previously resolved value.
fn update_delivery_timeout(
  current : UInt64,
  properties : Bytes,
  parameters : Array[@protocol.MessageParameter],
  kind : UInt64,
) -> UInt64 {
  let mut present = false
  for parameter in parameters {
    match parameter {
      ObjectDeliveryTimeout(_) if kind ==
        @protocol.track_property_object_delivery_timeout => present = true
      SubgroupDeliveryTimeout(_) if kind ==
        @protocol.track_property_subgroup_delivery_timeout => present = true
      _ => ()
    }
  }
  if present {
    resolve_delivery_timeout(properties, parameters, kind)
  } else {
    current
  }
}

///|
/// Effective PUBLISH_DONE drain wait: at least the larger of the subscription's
/// resolved delivery timeouts (Draft 22 §9.9) and the configured fallback.
fn Session::publish_done_drain_timeout(
  self : Session,
  request : ClientRequest,
) -> UInt64 {
  let delivery_timeout = if request.object_timeout > request.subgroup_timeout {
    request.object_timeout
  } else {
    request.subgroup_timeout
  }
  let configured = self.config.publish_done_drain_timeout_ms
  if configured > delivery_timeout {
    configured
  } else {
    delivery_timeout
  }
}

///|
fn Session::delivery_timeout(
  self : Session,
  subscription_stream : StreamId,
  kind : UInt64,
) -> UInt64 {
  match self.requests.published_subscription(subscription_stream) {
    Some(subscription) =>
      if kind == @protocol.track_property_object_delivery_timeout {
        subscription.object_timeout
      } else if kind == @protocol.track_property_subgroup_delivery_timeout {
        subscription.subgroup_timeout
      } else {
        match self.requests.track_request(subscription.publisher_request_id) {
          Some(request) =>
            resolve_delivery_timeout(
              request.properties,
              subscription.parameters,
              kind,
            )
          None => 0UL
        }
      }
    None => 0UL
  }
}

///|
fn Session::subgroup_deadline(
  self : Session,
  subscription_stream : StreamId,
  finished_ms : UInt64,
) -> UInt64? {
  let duration = self.delivery_timeout(
    subscription_stream, @protocol.track_property_subgroup_delivery_timeout,
  )
  @primitives.deadline_after_optional(finished_ms, duration)
}

///|
fn object_chunk_action_with_timeout(
  stream : StreamId,
  bytes : Bytes,
  first_byte_ms : UInt64,
  duration : UInt64,
) -> SessionAction {
  if duration == 0UL {
    SendChunk(stream, bytes)
  } else {
    SendObjectChunk(
      stream,
      bytes,
      @primitives.deadline_after(first_byte_ms, duration),
    )
  }
}

///|
fn object_datagram_action_with_timeout(
  token : DatagramToken,
  bytes : Bytes,
  first_byte_ms : UInt64,
  object_timeout : UInt64,
  subgroup_timeout : UInt64,
) -> SessionAction {
  let duration = @primitives.min_nonzero_timeout(
    object_timeout, subgroup_timeout,
  )
  if duration == 0UL {
    SendDatagram(token, bytes)
  } else {
    SendObjectDatagram(
      token,
      bytes,
      @primitives.deadline_after(first_byte_ms, duration),
    )
  }
}

///|
fn Session::expire_object_streams(self : Session) -> Array[SessionAction] {
  let now_ms = self.clock.now_ms
  let actions : Array[SessionAction] = []
  for key in self.deadlines.expired(now_ms) {
    match key {
      OutgoingObjectDelivery(stream) => {
        self.deadlines.clear_key(key)
        match
          self.abort_outgoing_object_stream(stream, delivery_timeout_error_code) {
          Ok(extra) => actions.append(extra)
          Err(_) => ()
        }
      }
      PendingObjectFinish(token) => {
        self.deadlines.clear_key(key)
        match self.objects.pending(token) {
          Some(pending) if pending.cancelled_error_code is None =>
            pending.cancelled_error_code = Some(delivery_timeout_error_code)
          _ => ()
        }
      }
      _ => ()
    }
  }
  actions
}

///|
/// Recompute pending unopened Object stream deadlines after a subscription's
/// delivery timeouts change.
fn Session::refresh_pending_object_finish_deadlines(
  self : Session,
  subscription_stream : StreamId,
) -> Unit {
  for (token, pending) in self.objects.pending_object_streams {
    if pending.subscription_stream == subscription_stream &&
      pending.cancelled_error_code is None {
      match pending.finish_time_ms {
        Some(time) =>
          self.deadlines.set(
            PendingObjectFinish(token),
            self.subgroup_deadline(subscription_stream, time),
          )
        None => ()
      }
    }
  }
}

///|
fn Session::object_stream_committed(
  self : Session,
  stream : StreamId,
) -> Result[Array[SessionAction], SessionError] {
  match self.streams.outgoing(stream) {
    Some(outgoing) if outgoing.finishing => {
      let subscription_stream = outgoing.subscription_stream
      self.close_outgoing_object_stream(stream)
      self.emit_notice(Stream(ObjectStreamSendFinishedNotice(stream)))
      Ok(self.finish_failed_subscription(subscription_stream))
    }
    _ => Ok([])
  }
}

///|
/// Set these before opening Object streams. A nonzero Subgroup timeout requires
/// both acknowledgement of all data and FIN, and the ability to reset a stream
/// after FIN has been requested.
pub fn Session::set_stream_delivery_capability(
  self : Session,
  committed~ : Bool,
  abort_after_fin~ : Bool,
) -> Unit {
  self.capabilities.stream_committed_supported = committed
  self.capabilities.abort_after_fin_supported = abort_after_fin
}

///|
/// Require the transport delivery capabilities needed when a non-zero delivery
/// timeout is configured for `property` on `subscription_stream`. A zero
/// timeout needs no committed-delivery or abort-after-FIN support.
fn Session::require_delivery_timeout_capability(
  self : Session,
  subscription_stream : StreamId,
  property : UInt64,
) -> Result[Unit, SessionError] {
  if self.delivery_timeout(subscription_stream, property) != 0UL &&
    (
      !self.capabilities.stream_committed_supported ||
      !self.capabilities.abort_after_fin_supported
    ) {
    Err(DeliveryTimeoutUnsupported)
  } else {
    Ok(())
  }
}

///|
fn Session::ensure_delivery_clock_timeouts(
  self : Session,
  object_timeout : UInt64,
  subgroup_timeout : UInt64,
) -> Result[Unit, SessionError] {
  if !self.clock.initialized &&
    (object_timeout != 0UL || subgroup_timeout != 0UL) {
    Err(ClockNotInitialized)
  } else {
    Ok(())
  }
}

///|
fn Session::ensure_delivery_clock(
  self : Session,
  subscription_stream : StreamId,
) -> Result[Unit, SessionError] {
  if self.clock.initialized {
    return Ok(())
  }
  let object_timeout = self.delivery_timeout(
    subscription_stream, @protocol.track_property_object_delivery_timeout,
  )
  let subgroup_timeout = self.delivery_timeout(
    subscription_stream, @protocol.track_property_subgroup_delivery_timeout,
  )
  self.ensure_delivery_clock_timeouts(object_timeout, subgroup_timeout)
}

///|
fn Session::active_published_subscription(
  self : Session,
  subscription_stream : StreamId,
) -> PublishedSubscription? {
  let active = match self.streams.owner(subscription_stream) {
    Some(owner) =>
      match owner.family() {
        InboundSubscriptionFamily =>
          match self.requests.inbound_subscription(subscription_stream) {
            Some(inbound) => inbound.core.state.is_accepted()
            None => false
          }
        TrackRequestFamily =>
          if owner.is_peer_publication() {
            false
          } else {
            match self.requests.track_request(owner.request_id()) {
              Some(request) => request.kind == Publishing && request.is_active()
              None => false
            }
          }
        _ => false
      }
    None => false
  }
  if !active {
    return None
  }
  match self.requests.published_subscription(subscription_stream) {
    Some(subscription) =>
      if subscription.forward {
        Some(subscription)
      } else {
        None
      }
    None => None
  }
}

///|
fn track_property_timeout_or_zero(
  properties : Bytes,
  wanted : UInt64,
) -> UInt64 {
  match @protocol.find_track_property_varint(properties, wanted) {
    Ok(Some(value)) => value
    _ => 0UL
  }
}
