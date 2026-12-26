///|
fn begin_control_frame(kind : UInt64) -> (ByteWriter, Int32) {
  let writer = ByteWriter::new(capacity=64)
  writer.write_vi64(kind)
  let length_offset = writer.length()
  writer.write_byte(b'\x00')
  writer.write_byte(b'\x00')
  (writer, length_offset)
}

///|
fn finish_control_frame(
  writer : ByteWriter,
  length_offset : Int32,
) -> Result[Bytes, CodecError] {
  let payload_length = writer.length() - length_offset - 2
  if payload_length > 65535 {
    return Err(MessageTooLarge)
  }
  writer.set_u16_be(length_offset, payload_length)
  Ok(writer.finish())
}

///|
/// Encode a SUBSCRIBE request (type 0x3).
pub fn encode_subscribe(
  message : SubscribeMessage,
) -> Result[Bytes, CodecError] {
  match validate_parameters_scope(message.parameters, Subscribe) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let (writer, length_offset) = begin_control_frame(3)
  writer.write_vi64(message.request_id)
  match write_track_name(writer, message.track) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match write_parameters(writer, message.parameters) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  finish_control_frame(writer, length_offset)
}

///|
/// TRACK_STATUS (Draft 22 §9.13) uses SUBSCRIBE's fields without creating
/// subscription state.
pub fn encode_track_status(
  message : SubscribeMessage,
) -> Result[Bytes, CodecError] {
  match validate_parameters_scope(message.parameters, TrackStatus) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let (writer, length_offset) = begin_control_frame(0xd)
  writer.write_vi64(message.request_id)
  match write_track_name(writer, message.track) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match write_parameters(writer, message.parameters) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  finish_control_frame(writer, length_offset)
}

///|
/// Encode a PUBLISH request (type 0x1d).
pub fn encode_publish(message : PublishMessage) -> Result[Bytes, CodecError] {
  match validate_parameters_scope(message.parameters, Publish) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let (writer, length_offset) = begin_control_frame(0x1d)
  writer.write_vi64(message.request_id)
  match write_track_name(writer, message.track) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if !valid_object_properties(message.properties) {
    return Err(InvalidTrackProperties)
  }
  writer.write_vi64(message.track_alias)
  match write_parameters(writer, message.parameters) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  writer.write_bytes(message.properties)
  finish_control_frame(writer, length_offset)
}

///|
/// Encode SUBSCRIBE_OK (type 0x4), the first response to SUBSCRIBE.
pub fn encode_subscribe_ok(
  message : SubscribeOkMessage,
) -> Result[Bytes, CodecError] {
  match validate_parameters_scope(message.parameters, SubscribeOk) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if !valid_object_properties(message.properties) {
    return Err(InvalidTrackProperties)
  }
  let (writer, length_offset) = begin_control_frame(4)
  writer.write_vi64(message.track_alias)
  match write_parameters(writer, message.parameters) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  writer.write_bytes(message.properties)
  finish_control_frame(writer, length_offset)
}

///|
/// Encode REQUEST_OK (type 0x7) as the response to a publisher-initiated
/// PUBLISH.
pub fn encode_request_ok(
  message : RequestOkMessage,
) -> Result[Bytes, CodecError] {
  encode_request_ok_for(message, Publish)
}

///|
/// Encode REQUEST_OK for the request type it answers. REQUEST_UPDATE_OK uses
/// this same wire message and permits only EXPIRES and LARGEST_OBJECT.
pub fn encode_request_ok_for(
  message : RequestOkMessage,
  context : RequestOkContext,
) -> Result[Bytes, CodecError] {
  match validate_request_ok(message, context) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let (writer, length_offset) = begin_control_frame(7)
  match write_parameters(writer, message.parameters) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  writer.write_bytes(message.properties)
  finish_control_frame(writer, length_offset)
}

///|
/// Encode a REQUEST_UPDATE. Its Request ID is newly consumed by this update;
/// the request being updated is identified by the bidirectional stream.
pub fn encode_request_update(
  message : RequestUpdateMessage,
) -> Result[Bytes, CodecError] {
  encode_request_update_for(message, RequestStream)
}

///|
/// Encode a REQUEST_UPDATE using the request type's permitted parameter scope.
/// Fails on the control stream.
pub fn encode_request_update_for(
  message : RequestUpdateMessage,
  context : ControlStreamContext,
) -> Result[Bytes, CodecError] {
  if context == ControlStream {
    return Err(MalformedControlMessage)
  }
  let scope : ParameterScope = if context == FetchRequestStream {
    FetchUpdate
  } else {
    RequestUpdate
  }
  match validate_parameters_scope(message.parameters, scope) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let (writer, length_offset) = begin_control_frame(2)
  writer.write_vi64(message.request_id)
  match write_parameters(writer, message.parameters) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  finish_control_frame(writer, length_offset)
}

///|
/// Encode a FETCH request (type 0x16).
/// The range travels in a LOCATION_FILTER parameter.
pub fn encode_fetch(message : FetchMessage) -> Result[Bytes, CodecError] {
  match validate_parameters_scope(message.parameters, Fetch) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let (writer, length_offset) = begin_control_frame(0x16)
  writer.write_vi64(message.request_id)
  match write_track_name(writer, message.track) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match write_parameters(writer, message.parameters) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  finish_control_frame(writer, length_offset)
}

///|
/// Encode FETCH_OK, the first successful response to a FETCH request.
pub fn encode_fetch_ok(message : FetchOkMessage) -> Result[Bytes, CodecError] {
  if message.end_of_track > 1 {
    return Err(InvalidEndOfTrack)
  }
  match validate_parameters_scope(message.parameters, FetchOk) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if !valid_object_properties(message.track_properties) {
    return Err(InvalidTrackProperties)
  }
  let (writer, length_offset) = begin_control_frame(0x18)
  writer.write_byte(message.end_of_track)
  writer.write_vi64(message.end_location.group)
  writer.write_vi64(message.end_location.object)
  match write_parameters(writer, message.parameters) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  writer.write_bytes(message.track_properties)
  finish_control_frame(writer, length_offset)
}

///|
/// Encode a GOAWAY sent on the control stream or a request stream.
pub fn encode_goaway(message : GoAwayMessage) -> Result[Bytes, CodecError] {
  if message.uri.length() > 8192 {
    return Err(InvalidGoAwayUri)
  }
  let (writer, length_offset) = begin_control_frame(0x10)
  writer.write_vi64(message.uri.length().to_uint64())
  writer.write_bytes(message.uri)
  writer.write_vi64(message.timeout_ms)
  finish_control_frame(writer, length_offset)
}

///|
/// Encode a PUBLISH_NAMESPACE request.
pub fn encode_publish_namespace(
  message : NamespaceRequestMessage,
) -> Result[Bytes, CodecError] {
  encode_namespace_request(6, message)
}

///|
/// Encode a SUBSCRIBE_NAMESPACE request.
pub fn encode_subscribe_namespace(
  message : NamespaceRequestMessage,
) -> Result[Bytes, CodecError] {
  encode_namespace_request(0x50, message)
}

///|
/// Encode a SUBSCRIBE_TRACKS request.
pub fn encode_subscribe_tracks(
  message : NamespaceRequestMessage,
) -> Result[Bytes, CodecError] {
  match validate_parameters_scope(message.parameters, SubscribeTracks) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let (writer, length_offset) = begin_control_frame(0x51)
  writer.write_vi64(message.request_id)
  match write_namespace(writer, message.track_namespace) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match write_parameters(writer, message.parameters) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  finish_control_frame(writer, length_offset)
}

///|
fn encode_namespace_request(
  kind : UInt64,
  message : NamespaceRequestMessage,
) -> Result[Bytes, CodecError] {
  match validate_parameters_scope(message.parameters, NamespaceRequest) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let (writer, length_offset) = begin_control_frame(kind)
  writer.write_vi64(message.request_id)
  match write_namespace(writer, message.track_namespace) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match write_parameters(writer, message.parameters) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  finish_control_frame(writer, length_offset)
}

///|
/// Encode a NAMESPACE notification for the message's namespace suffix.
pub fn encode_namespace(
  message : NamespaceSuffixMessage,
) -> Result[Bytes, CodecError] {
  encode_namespace_suffix(8, message)
}

///|
/// Encode a NAMESPACE_DONE notification for the message's namespace suffix.
pub fn encode_namespace_done(
  message : NamespaceSuffixMessage,
) -> Result[Bytes, CodecError] {
  encode_namespace_suffix(0xe, message)
}

///|
fn encode_namespace_suffix(
  kind : UInt64,
  message : NamespaceSuffixMessage,
) -> Result[Bytes, CodecError] {
  let (writer, length_offset) = begin_control_frame(kind)
  match write_namespace(writer, message.track_namespace) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  finish_control_frame(writer, length_offset)
}

///|
/// Encode PUBLISH_SKIPPED (type 0xf).
pub fn encode_publish_skipped(
  message : PublishSkippedMessage,
) -> Result[Bytes, CodecError] {
  let (writer, length_offset) = begin_control_frame(0xf)
  match write_namespace(writer, message.track_namespace_suffix) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  writer.write_vi64(message.track_name.length().to_uint64())
  writer.write_bytes(message.track_name)
  finish_control_frame(writer, length_offset)
}

///|
/// Encode PUBLISH_STATE_NOTIFY (type 0x22).
pub fn encode_publish_state_notify(
  message : PublishStateNotifyMessage,
) -> Result[Bytes, CodecError] {
  match validate_parameters_scope(message.parameters, PublishStateNotify) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let (writer, length_offset) = begin_control_frame(0x22)
  match write_parameters(writer, message.parameters) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  finish_control_frame(writer, length_offset)
}

///|
/// Redirect is present only for REDIRECT.
pub fn encode_request_error(
  message : RequestErrorMessage,
) -> Result[Bytes, CodecError] {
  if message.reason.length() > 1024 {
    return Err(MalformedControlMessage)
  }
  if message.code != 0x34 && !message.redirect.is_empty() {
    return Err(MalformedControlMessage)
  }
  let (writer, length_offset) = begin_control_frame(5)
  writer.write_vi64(message.code)
  writer.write_vi64(message.retry_interval)
  writer.write_vi64(message.reason.length().to_uint64())
  writer.write_bytes(message.reason)
  writer.write_bytes(message.redirect)
  finish_control_frame(writer, length_offset)
}

///|
/// Encode PUBLISH_DONE (type 0xb).
pub fn encode_publish_done(
  message : PublishDoneMessage,
) -> Result[Bytes, CodecError] {
  if message.reason.length() > 1024 {
    return Err(MalformedControlMessage)
  }
  let (writer, length_offset) = begin_control_frame(0x0b)
  writer.write_vi64(message.code)
  writer.write_vi64(message.stream_count)
  writer.write_vi64(message.reason.length().to_uint64())
  writer.write_bytes(message.reason)
  finish_control_frame(writer, length_offset)
}
