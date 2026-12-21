///|
priv struct PartialObject {
  object_id : UInt64
  mut write : @lifecycle.ObjectWriteState
  mut first_byte_ms : UInt64?
}

///|
/// Incremental payload writer. Each write returns its own send action and does
/// not retain payload bytes in the session. Finish validates the declared length.
struct ObjectWriter {
  session : Session
  stream : StreamId
  object_id : UInt64
  mut finished : Bool
}

///|
/// Begin a normal Object with a declared payload length. The subgroup stream
/// must already be open; ObjectStreamNotReady asks the caller to retry after
/// StreamOpened. Properties require has_properties=true on open_object_group.
/// The returned actions contain only the Object header. The delivery timer
/// starts with the first nonempty payload write, using the latest explicit
/// Clock event.
pub fn ObjectGroupWriter::begin_object(
  self : ObjectGroupWriter,
  payload_length : UInt64,
  properties~ : Bytes = b"",
) -> Result[(ObjectWriter, Array[SessionAction]), SessionError] {
  if self.finished || self.aborted {
    return Err(UnexpectedMessage)
  }
  match self.session.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  guard self.session.object_streams.group_streams.get(self.token)
    is Some(stream) else {
    return Err(ObjectStreamNotReady)
  }
  let outgoing = self.session.object_streams.outgoing_object_streams
    .get(stream)
    .unwrap()
  if outgoing.finishing || outgoing.partial_object is Some(_) {
    return Err(UnexpectedMessage)
  }
  if !self.session.subscription_is_active(outgoing.subscription_stream) {
    return Err(SubscriptionNotAccepted)
  }
  let subscription = match
    self.session.track_requests.published_subscriptions.get(
      outgoing.subscription_stream,
    ) {
    Some(value) => value
    None => return Err(SubscriptionNotAccepted)
  }
  let subgroup_id = outgoing_subgroup_id(
    outgoing.header,
    outgoing.resolved_subgroup_id,
    self.next_object_id,
  )
  if !subscription_allows_object(
      subscription.resolved_filter,
      subscription.resolved_range_filters,
      outgoing.header.group_id,
      self.next_object_id,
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
      self.next_object_id,
      properties,
      payload_length,
    ) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  let object_id = self.next_object_id
  outgoing.previous_object_id = Some(object_id)
  outgoing.partial_object = Some({
    object_id,
    write: @lifecycle.ObjectWriteState::new(payload_length),
    first_byte_ms: None,
  })
  outgoing.pending_send_count = outgoing.pending_send_count + 1UL
  self.next_object_id = object_id + 1UL
  Ok(
    (
      { session: self.session, stream, object_id, finished: false, },
      self.session.finish_actions([SendChunk(stream, bytes)]),
    ),
  )
}

///|
/// Append payload bytes without exceeding the declared length. Empty writes
/// produce no action and do not start the Object delivery timer. Timed writes
/// use the latest Clock event; raw Sans-I/O sessions need a fresh Clock event
/// immediately before every nonempty write.
pub fn ObjectWriter::write(
  self : ObjectWriter,
  chunk : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  if self.finished {
    return Err(UnexpectedMessage)
  }
  match self.session.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  guard self.session.object_streams.outgoing_object_streams.get(self.stream)
    is Some(outgoing) else {
    return Err(UnknownStream)
  }
  let subscription = match
    self.session.active_published_subscription(outgoing.subscription_stream) {
    Some(value) => value
    None => return Err(SubscriptionNotAccepted)
  }
  let partial = match outgoing.partial_object {
    Some(value) if value.object_id == self.object_id => value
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
    self.session.ensure_delivery_clock_timeouts(
      subscription.object_timeout,
      subscription.subgroup_timeout,
    ) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let now_ms = self.session.current_time()
  if partial.first_byte_ms is None {
    partial.first_byte_ms = Some(now_ms)
  }
  match partial.write.write(chunk_length) {
    Ok(next) => partial.write = next
    Err(_) => return Err(ObjectPayloadLengthMismatch)
  }
  outgoing.pending_send_count = outgoing.pending_send_count + 1UL
  Ok(
    self.session.finish_actions([
      object_chunk_action_with_timeout(
        self.stream,
        chunk,
        partial.first_byte_ms.unwrap(),
        subscription.object_timeout,
      ),
    ]),
  )
}

///|
/// End this Object after exactly its declared payload length has been written.
/// An incomplete Object can still be written after this returns a length error.
pub fn ObjectWriter::finish(
  self : ObjectWriter,
) -> Result[Array[SessionAction], SessionError] {
  if self.finished {
    return Err(UnexpectedMessage)
  }
  guard self.session.object_streams.outgoing_object_streams.get(self.stream)
    is Some(outgoing) else {
    return Err(UnknownStream)
  }
  let partial = match outgoing.partial_object {
    Some(value) if value.object_id == self.object_id => value
    _ => return Err(UnexpectedMessage)
  }
  if !partial.write.can_finish() {
    return Err(ObjectPayloadLengthMismatch)
  }
  outgoing.partial_object = None
  self.finished = true
  if self.session.subscription_stream_publisher(outgoing.subscription_stream)
    is Some(owner) {
    self.session.note_published_location(
      owner.publisher_request_id,
      outgoing.header.group_id,
      self.object_id,
    )
  }
  Ok([])
}
