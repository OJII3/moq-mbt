///|
priv struct PartialObject {
  object_id : UInt64
  mut write : @lifecycle.ObjectWriteState
  mut first_byte_ms : UInt64?
}

///|
/// Thin handle for one Object being written incrementally. The session owns the
/// partial Object state; writes do not retain payload bytes in the session.
struct ObjectWriter {
  session : Session
  stream : StreamId
  object_id : UInt64
}

///|
/// Returns `ObjectStreamNotReady` until the subgroup stream is open via
/// `StreamOpened`. Properties require `has_properties=true` on
/// `open_object_group`. The returned actions contain only the Object header;
/// the delivery timer starts with the first nonempty payload write using the
/// latest explicit `Clock` event.
#warnings("-unused_default_value")
/// @effects-api
fn ObjectGroupWriter::begin_object(
  self : ObjectGroupWriter,
  payload_length : UInt64,
  properties~ : Bytes = b"",
) -> Result[(ObjectWriter, Array[SessionAction]), SessionError] {
  let state = match self.session.objects.group_states.get(self.token) {
    Some(value) => value
    None => return Err(ObjectStreamNotReady)
  }
  if state.finished || state.aborted {
    return Err(UnexpectedMessage)
  }
  let object_id = state.next_object_id
  let (stream, actions) = match
    self.session.begin_object_on_token(
      self.token,
      object_id,
      payload_length,
      properties,
    ) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  state.next_object_id = object_id + 1UL
  Ok(({ session: self.session, stream, object_id, }, actions))
}

///|
/// Empty writes produce no action and do not start the Object delivery timer.
/// Timed writes use the latest `Clock` event; raw Sans-I/O sessions need a
/// fresh `Clock` event immediately before every nonempty write.
/// @effects-api
fn ObjectWriter::write(
  self : ObjectWriter,
  chunk : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  match self.session.streams.outgoing(self.stream) {
    Some(outgoing) =>
      match outgoing.partial_object {
        Some(partial) if partial.object_id == self.object_id =>
          self.session.write_object_chunk(self.stream, self.object_id, chunk)
        _ => Err(UnexpectedMessage)
      }
    None => Err(UnknownStream)
  }
}

///|
/// Returns `ObjectPayloadLengthMismatch` unless exactly the declared payload
/// length has been written. An incomplete Object can still be written after
/// that error.
/// @effects-api
fn ObjectWriter::finish(
  self : ObjectWriter,
) -> Result[Array[SessionAction], SessionError] {
  match self.session.streams.outgoing(self.stream) {
    Some(outgoing) =>
      match outgoing.partial_object {
        Some(partial) if partial.object_id == self.object_id =>
          self.session.finish_object_chunk(self.stream, self.object_id)
        _ => Err(UnexpectedMessage)
      }
    None => Err(UnknownStream)
  }
}
