///|
/// Decode one complete control message. Bytes after the returned
/// consumed count belong to the next control message on the same stream.
/// This entry point assumes `AnyStream`; use `decode_control_with_context`
/// when the stream position is known.
pub fn decode_control(input : Bytes) -> DecodeResult[ControlMessage] {
  decode_control_view(input)
}

///|
#warnings("-missing_doc")
pub fn decode_control_view(input : BytesView) -> DecodeResult[ControlMessage] {
  decode_control_with_context_view(input, AnyStream)
}

///|
fn control_error(
  cause : CodecError,
  field : DecodeField,
  offset : Int32,
) -> DecodeResult[ControlMessage] {
  Invalid(DecodeError::new(cause, field, offset))
}

///|
/// Return the total byte length of one control message frame from its leading
/// vi64 kind and two-byte length header, without requiring the payload. Returns
/// `Incomplete` with the minimum total input length until the framing header
/// itself is available.
pub fn control_frame_length(input : Bytes) -> DecodeResult[Int32] {
  control_frame_length_view(input)
}

///|
#warnings("-missing_doc")
pub fn control_frame_length_view(input : BytesView) -> DecodeResult[Int32] {
  guard read_vi64_view(input, 0, input.length()) is Some((_, header)) else {
    return Incomplete(vi64_required(input, 0))
  }
  if input.length() - header < control_frame_length_bytes {
    return Incomplete(header + control_frame_length_bytes)
  }
  let length = (input[header].to_int() << 8) | input[header + 1].to_int()
  let end = header + control_frame_length_bytes + length
  Complete(end, end)
}

///|
/// Extracts the Request ID and Track Name from the start of an inbound PUBLISH
/// control message without decoding its parameters or properties. Returns None
/// when the prefix is not a PUBLISH, is truncated, or its Track Name is
/// malformed. Used to attribute a malformed Track Properties list to a track
/// (Draft 22 §12.1).
pub fn peek_publish_identity_view(input : BytesView) -> (UInt64, TrackName)? {
  guard read_vi64_view(input, 0, input.length()) is Some((kind, header)) else {
    return None
  }
  if kind != message_publish {
    return None
  }
  if input.length() - header < control_frame_length_bytes {
    return None
  }
  let length = (input[header].to_int() << 8) | input[header + 1].to_int()
  let start = header + control_frame_length_bytes
  let end = start + length
  if input.length() < end {
    return None
  }
  guard read_vi64_view(input, start, end) is Some((request_id, offset)) else {
    return None
  }
  match read_track_at(input, offset, end) {
    Ok((track, _)) => Some((request_id, track))
    Err(_) => None
  }
}

///|
/// Decode one complete control message using `context` for message placement
/// and REQUEST_OK/REQUEST_UPDATE parameter scope. GOAWAY has one layout
/// (Draft 22 §9.2) and is not context-validated.
pub fn decode_control_with_context(
  input : Bytes,
  context : ControlStreamContext,
) -> DecodeResult[ControlMessage] {
  decode_control_with_context_view(input, context)
}

///|
#warnings("-missing_doc")
pub fn decode_control_with_context_view(
  input : BytesView,
  context : ControlStreamContext,
) -> DecodeResult[ControlMessage] {
  guard read_vi64_view(input, 0, input.length()) is Some((kind, header)) else {
    return Incomplete(vi64_required(input, 0))
  }
  if input.length() - header < control_frame_length_bytes {
    return Incomplete(header + control_frame_length_bytes)
  }
  let length = (input[header].to_int() << 8) | input[header + 1].to_int()
  let start = header + control_frame_length_bytes
  let end = start + length
  if input.length() < end {
    return Incomplete(end)
  }
  if kind == message_subscribe {
    if context == ControlStream {
      return control_error(MalformedControlMessage, ControlMessageField, start)
    }
    guard read_vi64_view(input, start, end) is Some((request_id, offset)) else {
      return control_error(MalformedControlMessage, ControlMessageField, start)
    }
    let (track, offset) = match read_track_at(input, offset, end) {
      Ok(value) => value
      Err(error) => return Invalid(error)
    }
    let (parameters, offset) = match
      read_parameters_at(input, offset, end, true) {
      Ok(value) => value
      Err(error) => return Invalid(error)
    }
    match validate_parameters_scope(parameters, Subscribe) {
      Ok(_) => ()
      Err(error) => return control_error(error, ParameterField, start)
    }
    if offset != end {
      return control_error(MalformedControlMessage, ControlMessageField, offset)
    }
    Complete(Subscribe({ request_id, track, parameters, }), end)
  } else if kind == message_publish {
    if context == ControlStream {
      return control_error(MalformedControlMessage, ControlMessageField, start)
    }
    guard read_vi64_view(input, start, end) is Some((request_id, offset)) else {
      return control_error(MalformedControlMessage, ControlMessageField, start)
    }
    let (track, offset) = match read_track_at(input, offset, end) {
      Ok(value) => value
      Err(error) => return Invalid(error)
    }
    guard read_vi64_view(input, offset, end) is Some((track_alias, offset)) else {
      return control_error(MalformedControlMessage, ControlMessageField, offset)
    }
    let (parameters, offset) = match
      read_parameters_at(input, offset, end, true) {
      Ok(value) => value
      Err(error) => return Invalid(error)
    }
    match validate_parameters_scope(parameters, Publish) {
      Ok(_) => ()
      Err(error) => return control_error(error, ParameterField, start)
    }
    let properties = input[offset:end].to_owned()
    match validate_object_properties(properties) {
      Ok(_) => ()
      Err(error) =>
        return Invalid(
          DecodeError::new(
            error.cause(),
            ObjectPropertiesField,
            offset + error.offset,
          ),
        )
    }
    Complete(
      Publish({ request_id, track, track_alias, parameters, properties, }),
      end,
    )
  } else if kind == message_subscribe_ok {
    if context == ControlStream {
      return control_error(MalformedControlMessage, ControlMessageField, start)
    }
    guard read_vi64_view(input, start, end) is Some((track_alias, offset)) else {
      return control_error(MalformedControlMessage, ControlMessageField, start)
    }
    let (parameters, offset) = match
      read_parameters_at(input, offset, end, true) {
      Ok(value) => value
      Err(error) => return Invalid(error)
    }
    match validate_parameters_scope(parameters, SubscribeOk) {
      Ok(_) => ()
      Err(error) => return control_error(error, ParameterField, start)
    }
    let properties = input[offset:end].to_owned()
    match validate_object_properties(properties) {
      Ok(_) => ()
      Err(error) =>
        return Invalid(
          DecodeError::new(
            error.cause(),
            ObjectPropertiesField,
            offset + error.offset,
          ),
        )
    }
    Complete(SubscribeOk({ track_alias, parameters, properties, }), end)
  } else if kind == message_request_ok {
    let (parameters, offset) = match
      read_parameters_at(input, start, end, true) {
      Ok(value) => value
      Err(error) => return Invalid(error)
    }
    let message = RequestOkMessage::{
      parameters,
      properties: input[offset:end].to_owned(),
    }
    let response_context = match context {
      RequestStreamFor(value) => Some(value)
      FetchRequestStream => Some(FetchUpdate)
      ControlStream | RequestStream =>
        return control_error(
          MalformedControlMessage,
          ControlMessageField,
          start,
        )
      AnyStream => None
    }
    match response_context {
      Some(value) =>
        match validate_request_ok(message, value) {
          Ok(_) => ()
          Err(error) => return control_error(error, ControlMessageField, start)
        }
      None =>
        match validate_request_ok_any_stream(message) {
          Ok(_) => ()
          Err(error) => return control_error(error, ControlMessageField, start)
        }
    }
    Complete(RequestOk(message), end)
  } else if kind == message_request_update {
    if context == ControlStream {
      return control_error(MalformedControlMessage, ControlMessageField, start)
    }
    guard read_vi64_view(input, start, end) is Some((request_id, offset)) else {
      return control_error(MalformedControlMessage, ControlMessageField, start)
    }
    let (parameters, offset) = match
      read_parameters_at(input, offset, end, true) {
      Ok(value) => value
      Err(error) => return Invalid(error)
    }
    let update_context : ParameterScope = if context == FetchRequestStream {
      FetchUpdate
    } else {
      RequestUpdate
    }
    match validate_parameters_scope(parameters, update_context) {
      Ok(_) => ()
      Err(error) => return control_error(error, ParameterField, start)
    }
    if offset != end {
      return control_error(MalformedControlMessage, ControlMessageField, offset)
    }
    Complete(RequestUpdate({ request_id, parameters, }), end)
  } else if kind == message_track_status {
    if context == ControlStream {
      return control_error(MalformedControlMessage, ControlMessageField, start)
    }
    guard read_vi64_view(input, start, end) is Some((request_id, offset)) else {
      return control_error(MalformedControlMessage, ControlMessageField, start)
    }
    let (track, offset) = match read_track_at(input, offset, end) {
      Ok(value) => value
      Err(error) => return Invalid(error)
    }
    let (parameters, offset) = match
      read_parameters_at(input, offset, end, true) {
      Ok(value) => value
      Err(error) => return Invalid(error)
    }
    match validate_parameters_scope(parameters, TrackStatus) {
      Ok(_) => ()
      Err(error) => return control_error(error, ParameterField, start)
    }
    if offset != end {
      return control_error(MalformedControlMessage, ControlMessageField, offset)
    }
    Complete(TrackStatus({ request_id, track, parameters, }), end)
  } else if kind == message_fetch {
    if context == ControlStream {
      return control_error(MalformedControlMessage, ControlMessageField, start)
    }
    guard read_vi64_view(input, start, end) is Some((request_id, offset)) else {
      return control_error(MalformedControlMessage, ControlMessageField, start)
    }
    let (track, offset) = match read_track_at(input, offset, end) {
      Ok(value) => value
      Err(error) => return Invalid(error)
    }
    let (parameters, offset) = match
      read_parameters_at(input, offset, end, true) {
      Ok(value) => value
      Err(error) => return Invalid(error)
    }
    match validate_parameters_scope(parameters, Fetch) {
      Ok(_) => ()
      Err(error) => return control_error(error, ParameterField, start)
    }
    if offset != end {
      return control_error(MalformedControlMessage, ControlMessageField, offset)
    }
    Complete(Fetch({ request_id, track, parameters, }), end)
  } else if kind == message_fetch_ok {
    match context {
      ControlStream | RequestStream =>
        return control_error(
          MalformedControlMessage,
          ControlMessageField,
          start,
        )
      FetchRequestStream => ()
      RequestStreamFor(_) =>
        return control_error(
          MalformedControlMessage,
          ControlMessageField,
          start,
        )
      AnyStream => ()
    }
    if start >= end || input[start] > 1 {
      return control_error(MalformedControlMessage, ControlMessageField, start)
    }
    guard read_vi64_view(input, start + 1, end) is Some((end_group, offset)) else {
      return control_error(
        MalformedControlMessage,
        ControlMessageField,
        start + 1,
      )
    }
    guard read_vi64_view(input, offset, end) is Some((end_object, offset)) else {
      return control_error(MalformedControlMessage, ControlMessageField, offset)
    }
    let (parameters, offset) = match
      read_parameters_at(input, offset, end, true) {
      Ok(value) => value
      Err(error) => return Invalid(error)
    }
    match validate_parameters_scope(parameters, FetchOk) {
      Ok(_) => ()
      Err(error) => return control_error(error, ParameterField, start)
    }
    let track_properties = input[offset:end].to_owned()
    match validate_object_properties(track_properties) {
      Ok(_) => ()
      Err(error) =>
        return Invalid(
          DecodeError::new(
            error.cause(),
            ObjectPropertiesField,
            offset + error.offset,
          ),
        )
    }
    Complete(
      FetchOk({
        end_of_track: input[start],
        end_location: { group: end_group, object: end_object, },
        parameters,
        track_properties,
      }),
      end,
    )
  } else if kind == message_goaway {
    let (uri, offset) = match
      read_bytes_view(input, start, end, ControlMessageField) {
      Ok(value) => value
      Err(error) => return Invalid(error)
    }
    if uri.length() > max_goaway_uri {
      return control_error(MalformedControlMessage, ControlMessageField, start)
    }
    guard read_vi64_view(input, offset, end) is Some((timeout_ms, offset)) else {
      return control_error(MalformedControlMessage, ControlMessageField, offset)
    }
    if offset != end {
      return control_error(MalformedControlMessage, ControlMessageField, offset)
    }
    Complete(GoAway({ uri, timeout_ms, }), end)
  } else if kind == message_request_error {
    if context == ControlStream {
      return control_error(MalformedControlMessage, ControlMessageField, start)
    }
    guard read_vi64_view(input, start, end) is Some((code, offset)) else {
      return control_error(MalformedControlMessage, ControlMessageField, start)
    }
    guard read_vi64_view(input, offset, end) is Some((retry_interval, offset)) else {
      return control_error(MalformedControlMessage, ControlMessageField, offset)
    }
    let (reason, offset) = match read_reason_at(input, offset, end) {
      Ok(value) => value
      Err(error) => return Invalid(error)
    }
    if code != request_error_redirect && offset != end {
      return control_error(MalformedControlMessage, ControlMessageField, offset)
    }
    Complete(
      RequestError({
        code,
        retry_interval,
        reason,
        redirect: input[offset:end].to_owned(),
      }),
      end,
    )
  } else if kind == message_publish_done {
    if context == ControlStream {
      return control_error(MalformedControlMessage, ControlMessageField, start)
    }
    guard read_vi64_view(input, start, end) is Some((code, offset)) else {
      return control_error(MalformedControlMessage, ControlMessageField, start)
    }
    guard read_vi64_view(input, offset, end) is Some((stream_count, offset)) else {
      return control_error(MalformedControlMessage, ControlMessageField, offset)
    }
    let (reason, offset) = match read_reason_at(input, offset, end) {
      Ok(value) => value
      Err(error) => return Invalid(error)
    }
    if offset != end {
      return control_error(MalformedControlMessage, ControlMessageField, offset)
    }
    Complete(PublishDone({ code, stream_count, reason, }), end)
  } else if kind == message_publish_namespace ||
    kind == message_subscribe_namespace ||
    kind == message_subscribe_tracks {
    if context == ControlStream {
      return control_error(MalformedControlMessage, ControlMessageField, start)
    }
    guard read_vi64_view(input, start, end) is Some((request_id, offset)) else {
      return control_error(MalformedControlMessage, ControlMessageField, start)
    }
    let (track_namespace, offset) = match
      read_track_namespace_at(input, offset, end) {
      Ok(value) => value
      Err(error) => return Invalid(error)
    }
    let (parameters, offset) = match
      read_parameters_at(input, offset, end, true) {
      Ok(value) => value
      Err(error) => return Invalid(error)
    }
    let scope = if kind == message_subscribe_tracks {
      ParameterScope::SubscribeTracks
    } else {
      NamespaceRequest
    }
    match validate_parameters_scope(parameters, scope) {
      Ok(_) => ()
      Err(error) => return control_error(error, ParameterField, start)
    }
    if offset != end {
      return control_error(MalformedControlMessage, ControlMessageField, offset)
    }
    let message = NamespaceRequestMessage::{
      request_id,
      track_namespace,
      parameters,
    }
    if kind == message_publish_namespace {
      Complete(PublishNamespace(message), end)
    } else if kind == message_subscribe_namespace {
      Complete(SubscribeNamespace(message), end)
    } else {
      Complete(SubscribeTracks(message), end)
    }
  } else if kind == message_namespace || kind == message_namespace_done {
    if context == ControlStream {
      return control_error(MalformedControlMessage, ControlMessageField, start)
    }
    let (track_namespace, offset) = match
      read_track_namespace_at(input, start, end) {
      Ok(value) => value
      Err(error) => return Invalid(error)
    }
    if offset != end {
      return control_error(MalformedControlMessage, ControlMessageField, offset)
    }
    if kind == message_namespace {
      Complete(Namespace({ track_namespace, }), end)
    } else {
      Complete(NamespaceDone({ track_namespace, }), end)
    }
  } else if kind == message_publish_skipped {
    if context == ControlStream {
      return control_error(MalformedControlMessage, ControlMessageField, start)
    }
    let (track_namespace_suffix, offset) = match
      read_track_namespace_at(input, start, end) {
      Ok(value) => value
      Err(error) => return Invalid(error)
    }
    let (track_name, offset) = match
      read_bytes_view(input, offset, end, ControlMessageField) {
      Ok(value) => value
      Err(error) => return Invalid(error)
    }
    if offset != end {
      return control_error(MalformedControlMessage, ControlMessageField, offset)
    }
    Complete(PublishSkipped({ track_namespace_suffix, track_name, }), end)
  } else if kind == message_publish_state_notify {
    if context == ControlStream {
      return control_error(MalformedControlMessage, ControlMessageField, start)
    }
    let (parameters, offset) = match
      read_parameters_at(input, start, end, true) {
      Ok(value) => value
      Err(error) => return Invalid(error)
    }
    match validate_parameters_scope(parameters, PublishStateNotify) {
      Ok(_) => ()
      Err(error) => return control_error(error, ParameterField, start)
    }
    if offset != end {
      return control_error(MalformedControlMessage, ControlMessageField, offset)
    }
    Complete(PublishStateNotify({ parameters, }), end)
  } else {
    Invalid(
      DecodeError::new(
        UnsupportedControlMessage(kind),
        ControlMessageField,
        start,
      ),
    )
  }
}
