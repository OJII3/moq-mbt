///|
/// Send-stop error code applied when a Delivery Timeout expires.
let delivery_timeout_error_code : UInt64 = 2UL

///|
fn resolve_delivery_timeout(
  properties : Bytes,
  parameters : Array[@protocol.MessageParameter],
  kind : UInt64,
) -> UInt64 {
  let publisher_timeout = track_property_timeout(properties, kind)
  for parameter in parameters {
    if parameter.kind == kind {
      if parameter.value is VarInt(value) {
        return @moq_core.min_nonzero_timeout(publisher_timeout, value)
      }
    }
  }
  publisher_timeout
}

///|
fn Session::delivery_timeout(
  self : Session,
  subscription_stream : StreamId,
  kind : UInt64,
) -> UInt64 {
  match self.track_requests.published_subscriptions.get(subscription_stream) {
    Some(subscription) =>
      if kind == 0x02UL {
        subscription.object_timeout
      } else if kind == 0x06UL {
        subscription.subgroup_timeout
      } else {
        match
          self.track_requests.requests.get(subscription.publisher_request_id) {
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
  let duration = self.delivery_timeout(subscription_stream, 0x06UL)
  @moq_core.deadline_after_optional(finished_ms, duration)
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
      @moq_core.deadline_after(first_byte_ms, duration),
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
  let duration = @moq_core.min_nonzero_timeout(object_timeout, subgroup_timeout)
  if duration == 0UL {
    SendDatagram(token, bytes)
  } else {
    SendObjectDatagram(
      token,
      bytes,
      @moq_core.deadline_after(first_byte_ms, duration),
    )
  }
}

///|
fn Session::expire_object_streams(self : Session) -> Array[SessionAction] {
  let mut expired : Array[StreamId]? = None
  if self.object_streams.timed_outgoing_streams > 0 {
    let streams : Array[StreamId] = []
    for (stream, outgoing) in self.object_streams.outgoing_object_streams {
      if outgoing.delivery_deadline_ms is Some(deadline) &&
        @moq_core.deadline_reached(self.now_ms, deadline) {
        streams.push(stream)
      }
    }
    if !streams.is_empty() {
      expired = Some(streams)
    }
  }
  if !self.object_streams.pending_object_streams.is_empty() {
    for (_, pending) in self.object_streams.pending_object_streams {
      if pending.cancelled_error_code is None {
        match pending.finish_time_ms {
          Some(time) =>
            if self.subgroup_deadline(pending.subscription_stream, time)
              is Some(deadline) &&
              @moq_core.deadline_reached(self.now_ms, deadline) {
              pending.cancelled_error_code = Some(delivery_timeout_error_code)
            }
          None => ()
        }
      }
    }
  }
  let actions : Array[SessionAction] = []
  match expired {
    Some(streams) =>
      for stream in streams {
        match
          self.abort_outgoing_object_stream(stream, delivery_timeout_error_code) {
          Ok(extra) => actions.append(extra)
          Err(_) => ()
        }
      }
    None => ()
  }
  actions
}

///|
fn Session::object_stream_committed(
  self : Session,
  stream : StreamId,
) -> Result[Array[SessionAction], SessionError] {
  match self.object_streams.outgoing_object_streams.get(stream) {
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
/// Describe transport guarantees. Set these before opening Object streams.
/// A nonzero Subgroup timeout requires both acknowledgement of all data and
/// FIN, and the ability to reset a stream after FIN has been requested.
pub fn Session::set_stream_delivery_capability(
  self : Session,
  committed~ : Bool,
  abort_after_fin~ : Bool,
) -> Unit {
  self.stream_committed_supported = committed
  self.abort_after_fin_supported = abort_after_fin
}

///|
fn Session::ensure_delivery_clock_timeouts(
  self : Session,
  object_timeout : UInt64,
  subgroup_timeout : UInt64,
) -> Result[Unit, SessionError] {
  if !self.clock_initialized &&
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
  if self.clock_initialized {
    return Ok(())
  }
  let object_timeout = self.delivery_timeout(subscription_stream, 0x02UL)
  let subgroup_timeout = self.delivery_timeout(subscription_stream, 0x06UL)
  self.ensure_delivery_clock_timeouts(object_timeout, subgroup_timeout)
}

///|
fn Session::active_published_subscription(
  self : Session,
  subscription_stream : StreamId,
) -> PublishedSubscription? {
  let active = match
    self.request_routing.request_stream_routes.get(subscription_stream) {
    Some(InboundSubscription(_)) =>
      match self.track_requests.inbound_subscriptions.get(subscription_stream) {
        Some(inbound) => inbound.state.is_accepted()
        None => false
      }
    Some(TrackResponse(request_id)) =>
      match self.track_requests.requests.get(request_id) {
        Some(request) => request.kind == Publishing && request.is_active()
        None => false
      }
    _ => false
  }
  if !active {
    return None
  }
  match self.track_requests.published_subscriptions.get(subscription_stream) {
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
/// Publisher Track Properties are validated when the PUBLISH is created.
fn track_property_timeout(properties : Bytes, wanted : UInt64) -> UInt64 {
  match @protocol.find_track_property_varint(properties, wanted) {
    Ok(Some(value)) => value
    _ => 0UL
  }
}
