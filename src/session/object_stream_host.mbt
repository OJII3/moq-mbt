///|
/// The narrow set of session operations an object writer needs. Writers hold
/// this handle (and their token or stream) instead of the whole `Session`, so
/// writer code cannot read or mutate unrelated session state.
priv struct ObjectStreamHost {
  send_frame_op : (ObjectStreamToken, @protocol.SubgroupFrame) -> Result[
    Array[SessionAction],
    SessionError,
  ]
  finish_group_op : (ObjectStreamToken) -> Result[
    Array[SessionAction],
    SessionError,
  ]
  check_abort_op : (ObjectStreamToken) -> Result[Unit, SessionError]
  abort_group_op : (ObjectStreamToken, Bool, UInt64) -> Result[
    Array[SessionAction],
    SessionError,
  ]
  open_group_op : (StreamId, UInt64, Bool) -> Result[
    (ObjectStreamToken, Array[SessionAction]),
    SessionError,
  ]
  begin_object_op : (ObjectStreamToken, UInt64, UInt64, Bytes) -> Result[
    (StreamId, Array[SessionAction]),
    SessionError,
  ]
  write_chunk_op : (StreamId, UInt64, Bytes) -> Result[
    Array[SessionAction],
    SessionError,
  ]
  finish_object_op : (StreamId, UInt64) -> Result[
    Array[SessionAction],
    SessionError,
  ]
  notice_mark_op : () -> Int32
  rollback_notices_op : (Int32) -> Unit
  effects_since_op : (Int32, Array[SessionAction]) -> SessionEffects
}

///|
fn Session::object_stream_host(self : Session) -> ObjectStreamHost {
  {
    send_frame_op: fn(token, frame) { self.send_object_for_token(token, frame) },
    finish_group_op: fn(token) { self.finish_group_for_token(token) },
    check_abort_op: fn(token) { self.check_abort_group(token) },
    abort_group_op: fn(token, finished, code) {
      self.abort_group(token, finished, code)
    },
    open_group_op: fn(subscription_stream, group_id, has_properties) {
      self.open_group(subscription_stream, group_id, false, has_properties)
    },
    begin_object_op: fn(token, object_id, payload_length, properties) {
      self.begin_object_on_token(token, object_id, payload_length, properties)
    },
    write_chunk_op: fn(stream, object_id, chunk) {
      self.write_object_chunk(stream, object_id, chunk)
    },
    finish_object_op: fn(stream, object_id) {
      self.finish_object_chunk(stream, object_id)
    },
    notice_mark_op: fn() { self.notices.length() },
    rollback_notices_op: fn(start) { self.rollback_notices(start) },
    effects_since_op: fn(start, actions) { self.effects_since(start, actions) },
  }
}

///|
fn Session::open_group(
  self : Session,
  subscription_stream : StreamId,
  group_id : UInt64,
  end_of_group : Bool,
  has_properties : Bool,
) -> Result[(ObjectStreamToken, Array[SessionAction]), SessionError] {
  let publisher_request_id = match
    self.subscription_stream_publisher(subscription_stream) {
    Some(publisher) => publisher.publisher_request_id
    None => return Err(UnknownStream)
  }
  let publisher = match self.requests.track_request(publisher_request_id) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  guard publisher.track_alias is Some(track_alias) else {
    return Err(UnknownRequest)
  }
  let header = @protocol.SubgroupHeader::{
    track_alias: track_alias.to_uint64(),
    group_id,
    subgroup_id_mode: Zero,
    publisher_priority: None,
    end_of_group,
    first_object: true,
    has_properties,
  }
  self.open_object_stream(subscription_stream, header)
}

///|
fn Session::send_object_for_token(
  self : Session,
  token : ObjectStreamToken,
  frame : @protocol.SubgroupFrame,
) -> Result[Array[SessionAction], SessionError] {
  match self.objects.stream_for_token(token) {
    Some(stream) => self.send_object(stream, frame)
    None => Err(ObjectStreamNotReady)
  }
}

///|
fn Session::finish_group_for_token(
  self : Session,
  token : ObjectStreamToken,
) -> Result[Array[SessionAction], SessionError] {
  match self.objects.stream_for_token(token) {
    Some(stream) => self.finish_object_stream(stream)
    None => self.finish_pending_group(token)
  }
}

///|
fn Session::check_abort_group(
  self : Session,
  token : ObjectStreamToken,
) -> Result[Unit, SessionError] {
  match self.objects.stream_for_token(token) {
    Some(stream) =>
      match self.objects.outgoing(stream) {
        Some(outgoing) =>
          if outgoing.finishing && !self.capabilities.abort_after_fin_supported {
            Err(DeliveryTimeoutUnsupported)
          } else {
            Ok(())
          }
        None => Ok(())
      }
    None => Ok(())
  }
}

///|
fn Session::abort_group(
  self : Session,
  token : ObjectStreamToken,
  finished : Bool,
  code : UInt64,
) -> Result[Array[SessionAction], SessionError] {
  match self.objects.stream_for_token(token) {
    Some(stream) => self.abort_outgoing_object_stream(stream, code)
    None =>
      if finished && self.objects.pending(token) is None {
        Ok([])
      } else {
        self.cancel_pending_group(token, code)
      }
  }
}

///|
fn Session::begin_object_on_token(
  self : Session,
  token : ObjectStreamToken,
  object_id : UInt64,
  payload_length : UInt64,
  properties : Bytes,
) -> Result[(StreamId, Array[SessionAction]), SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  guard self.objects.stream_for_token(token) is Some(stream) else {
    return Err(ObjectStreamNotReady)
  }
  let outgoing = match self.objects.outgoing(stream) {
    Some(outgoing) => outgoing
    None => return Err(UnknownStream)
  }
  if outgoing.finishing || outgoing.partial_object is Some(_) {
    return Err(UnexpectedMessage)
  }
  if !self.subscription_is_active(outgoing.subscription_stream) {
    return Err(SubscriptionNotAccepted)
  }
  let subscription = match
    self.requests.published_subscription(outgoing.subscription_stream) {
    Some(value) => value
    None => return Err(SubscriptionNotAccepted)
  }
  let subgroup_id = outgoing_subgroup_id(
    outgoing.header,
    outgoing.resolved_subgroup_id,
    object_id,
  )
  if !subscription_allows_object(
      subscription.resolved_filter,
      subscription.resolved_range_filters,
      outgoing.header.group_id,
      object_id,
      subgroup_id,
      outgoing.header.publisher_priority,
      properties,
    ) {
    return Err(SubscriptionNotAccepted)
  }
  if outgoing.resolved_subgroup_id is None {
    outgoing.resolved_subgroup_id = subgroup_id
  }
  let bytes = match
    @protocol.encode_subgroup_object_header(
      outgoing.header,
      outgoing.previous_object_id,
      { object_id, status: Normal, properties, payload_length, },
    ) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  outgoing.previous_object_id = Some(object_id)
  outgoing.partial_object = Some({
    object_id,
    write: @lifecycle.ObjectWriteState::new(payload_length),
    first_byte_ms: None,
  })
  outgoing.pending_send_count = outgoing.pending_send_count + 1UL
  Ok((stream, self.finish_actions([SendChunk(stream, bytes)])))
}

///|
fn Session::write_object_chunk(
  self : Session,
  stream : StreamId,
  object_id : UInt64,
  chunk : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  guard self.objects.outgoing(stream) is Some(outgoing) else {
    return Err(UnknownStream)
  }
  let subscription = match
    self.active_published_subscription(outgoing.subscription_stream) {
    Some(value) => value
    None => return Err(SubscriptionNotAccepted)
  }
  let partial = match outgoing.partial_object {
    Some(value) if value.object_id == object_id => value
    _ => return Err(UnexpectedMessage)
  }
  let chunk_length = chunk.length().to_uint64()
  if chunk_length > partial.write.remaining() {
    return Err(ObjectPayloadLengthMismatch)
  }
  if chunk.is_empty() {
    return Ok([])
  }
  match
    self.ensure_delivery_clock_timeouts(
      subscription.object_timeout,
      subscription.subgroup_timeout,
    ) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let now_ms = self.current_time()
  let first_byte_ms = match partial.first_byte_ms {
    Some(value) => value
    None => {
      partial.first_byte_ms = Some(now_ms)
      now_ms
    }
  }
  match partial.write.write(chunk_length) {
    Ok(next) => partial.write = next
    Err(_) => return Err(ObjectPayloadLengthMismatch)
  }
  outgoing.pending_send_count = outgoing.pending_send_count + 1UL
  Ok(
    self.finish_actions([
      object_chunk_action_with_timeout(
        stream,
        chunk,
        first_byte_ms,
        subscription.object_timeout,
      ),
    ]),
  )
}

///|
fn Session::finish_object_chunk(
  self : Session,
  stream : StreamId,
  object_id : UInt64,
) -> Result[Array[SessionAction], SessionError] {
  guard self.objects.outgoing(stream) is Some(outgoing) else {
    return Err(UnknownStream)
  }
  let partial = match outgoing.partial_object {
    Some(value) if value.object_id == object_id => value
    _ => return Err(UnexpectedMessage)
  }
  if !partial.write.can_finish() {
    return Err(ObjectPayloadLengthMismatch)
  }
  outgoing.partial_object = None
  if self.subscription_stream_publisher(outgoing.subscription_stream)
    is Some(owner) {
    self.note_published_location(
      owner.publisher_request_id,
      outgoing.header.group_id,
      object_id,
    )
  }
  Ok([])
}
