///|
/// Send-stop error code applied when a Delivery Timeout expires.
let delivery_timeout_error_code : UInt64 = 2UL

///|
fn delivery_deadline(start : UInt64, duration : UInt64) -> UInt64 {
  if duration > 0xffffffffffffffffUL - start {
    0xffffffffffffffffUL
  } else {
    start + duration
  }
}

///|
fn Session::delivery_timeout(
  self : Session,
  subscription_stream : StreamId,
  kind : UInt64,
) -> UInt64 {
  match self.track_requests.published_subscriptions.get(subscription_stream) {
    Some(subscription) => {
      let publisher_timeout = match
        self.subscription_stream_publisher(subscription_stream) {
        Some(publisher) =>
          match
            self.track_requests.requests.get(publisher.publisher_request_id) {
            Some(request) => track_property_timeout(request.properties, kind)
            None => 0UL
          }
        None => 0UL
      }
      for parameter in subscription.parameters {
        if parameter.kind == kind {
          if parameter.value is VarInt(value) {
            if value == 0UL {
              return publisher_timeout
            }
            if publisher_timeout == 0UL || value < publisher_timeout {
              return value
            }
            return publisher_timeout
          }
        }
      }
      publisher_timeout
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
  if duration == 0UL {
    None
  } else {
    Some(delivery_deadline(finished_ms, duration))
  }
}

///|
fn Session::object_chunk_action(
  self : Session,
  stream : StreamId,
  subscription_stream : StreamId,
  bytes : Bytes,
  first_byte_ms : UInt64,
) -> SessionAction {
  let duration = self.delivery_timeout(subscription_stream, 0x02UL)
  if duration == 0UL {
    SendChunk(stream, bytes)
  } else {
    SendObjectChunk(stream, bytes, delivery_deadline(first_byte_ms, duration))
  }
}

///|
fn Session::object_datagram_action(
  self : Session,
  token : DatagramToken,
  subscription_stream : StreamId,
  bytes : Bytes,
  first_byte_ms : UInt64,
) -> SessionAction {
  let object_timeout = self.delivery_timeout(subscription_stream, 0x02UL)
  let subgroup_timeout = self.delivery_timeout(subscription_stream, 0x06UL)
  let duration = if object_timeout == 0UL {
    subgroup_timeout
  } else if subgroup_timeout == 0UL {
    object_timeout
  } else if object_timeout < subgroup_timeout {
    object_timeout
  } else {
    subgroup_timeout
  }
  if duration == 0UL {
    SendDatagram(token, bytes)
  } else {
    SendObjectDatagram(token, bytes, delivery_deadline(first_byte_ms, duration))
  }
}

///|
fn Session::expire_object_streams(self : Session) -> Array[SessionAction] {
  let expired = self.object_streams.outgoing_object_streams
    .iter()
    .filter_map(fn(entry) {
      let (stream, outgoing) = entry
      if outgoing.delivery_deadline_ms is Some(deadline) &&
        self.now_ms >= deadline {
        Some(stream)
      } else {
        None
      }
    })
    .to_array()
  for (_, pending) in self.object_streams.pending_object_streams {
    if pending.cancelled_error_code is None {
      match pending.finish_time_ms {
        Some(time) =>
          if self.subgroup_deadline(pending.subscription_stream, time)
            is Some(deadline) &&
            self.now_ms >= deadline {
            pending.cancelled_error_code = Some(delivery_timeout_error_code)
          }
        None => ()
      }
    }
  }
  let actions : Array[SessionAction] = []
  for stream in expired {
    match
      self.abort_outgoing_object_stream(stream, delivery_timeout_error_code) {
      Ok(extra) => actions.append(extra)
      Err(_) => ()
    }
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
      self.emit_notice(ObjectStreamSendFinished(stream))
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
fn Session::ensure_delivery_clock(
  self : Session,
  subscription_stream : StreamId,
) -> Result[Unit, SessionError] {
  if self.clock_source is None &&
    !self.clock_initialized &&
    (
      self.delivery_timeout(subscription_stream, 0x02UL) != 0UL ||
      self.delivery_timeout(subscription_stream, 0x06UL) != 0UL
    ) {
    Err(ClockNotInitialized)
  } else {
    Ok(())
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
