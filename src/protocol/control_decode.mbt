///|
/// Decode one complete control message. Bytes after the returned
/// consumed count belong to the next control message on the same stream.
///
/// This entry point assumes `AnyStream`. Use `decode_control_with_context`
/// when the stream position is known: `REQUEST_OK` parameter scope and
/// `GOAWAY` layout differ between the control stream and request streams.
pub fn decode_control(input : Bytes) -> DecodeResult[ControlMessage] {
  decode_control_with_context(input, AnyStream)
}

///|
/// Read the framing header shared by every control message: a vi64 message
/// kind followed by a two-byte payload length. Returns the kind, payload start
/// offset, and total frame length. Only the leading header bytes are required.
fn control_frame_header(input : Bytes) -> (UInt64, Int32, Int32)? {
  guard read_vi64(input, 0, input.length()) is Some((kind, header)) else {
    return None
  }
  if input.length() - header < 2 {
    return None
  }
  let length = (input[header].to_int() << 8) | input[header + 1].to_int()
  let start = header + 2
  Some((kind, start, start + length))
}

///|
/// Return the total byte length of one control message frame from its leading
/// vi64 kind and two-byte length header, without requiring the payload. Returns
/// `Incomplete` until the framing header itself is available.
pub fn control_frame_length(input : Bytes) -> DecodeResult[Int32] {
  match control_frame_header(input) {
    Some((_, _, end)) => Complete(end, end)
    None => Incomplete
  }
}

///|
/// Decode one control message using its stream and response context. Use this
/// entry point for GOAWAY and REQUEST_OK so their context-specific fields are
/// checked instead of inferred from the payload.
///
/// Context is required when the same message type has a different shape
/// depending on where it appears. `RequestStreamFor(context)` tells the decoder
/// which request type a REQUEST_OK answers; `FetchRequestStream` selects the
/// FETCH update parameter scope.
pub fn decode_control_with_context(
  input : Bytes,
  context : ControlStreamContext,
) -> DecodeResult[ControlMessage] {
  guard control_frame_header(input) is Some((kind, start, end)) else {
    return Incomplete
  }
  if input.length() < end {
    return Incomplete
  }
  let invalid = Invalid(MalformedControlMessage)
  match kind {
    3 => {
      if context == ControlStream {
        return invalid
      }
      guard read_varint_at(input, start, end) is Some((request_id, offset)) else {
        return invalid
      }
      guard read_track_at(input, offset, end) is Some((track, offset)) else {
        return invalid
      }
      let (parameters, offset) = match
        read_parameters_at(input, offset, end, true) {
        Ok(value) => value
        Err(error) => return Invalid(error)
      }
      match validate_parameters_scope(parameters, Subscribe) {
        Ok(_) => ()
        Err(error) => return Invalid(error)
      }
      if offset != end {
        return invalid
      }
      Complete(Subscribe({ request_id, track, parameters, }), end)
    }
    0x1d => {
      if context == ControlStream {
        return invalid
      }
      guard read_varint_at(input, start, end) is Some((request_id, offset)) else {
        return invalid
      }
      guard read_track_at(input, offset, end) is Some((track, offset)) else {
        return invalid
      }
      guard read_varint_at(input, offset, end) is Some((track_alias, offset)) else {
        return invalid
      }
      let (parameters, offset) = match
        read_parameters_at(input, offset, end, true) {
        Ok(value) => value
        Err(error) => return Invalid(error)
      }
      match validate_parameters_scope(parameters, Publish) {
        Ok(_) => ()
        Err(error) => return Invalid(error)
      }
      let properties = input[offset:end].to_owned()
      if !valid_object_properties(properties) {
        return invalid
      }
      Complete(
        Publish({ request_id, track, track_alias, parameters, properties, }),
        end,
      )
    }
    4 => {
      if context == ControlStream {
        return invalid
      }
      guard read_varint_at(input, start, end) is Some((track_alias, offset)) else {
        return invalid
      }
      let (parameters, offset) = match
        read_parameters_at(input, offset, end, true) {
        Ok(value) => value
        Err(error) => return Invalid(error)
      }
      match validate_parameters_scope(parameters, SubscribeOk) {
        Ok(_) => ()
        Err(error) => return Invalid(error)
      }
      let properties = input[offset:end].to_owned()
      if !valid_object_properties(properties) {
        return invalid
      }
      Complete(SubscribeOk({ track_alias, parameters, properties, }), end)
    }
    7 => {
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
        ControlStream | RequestStream => return invalid
        AnyStream => None
      }
      match response_context {
        Some(value) =>
          match validate_request_ok(message, value) {
            Ok(_) => ()
            Err(error) => return Invalid(error)
          }
        None =>
          match validate_request_ok_any_stream(message) {
            Ok(_) => ()
            Err(error) => return Invalid(error)
          }
      }
      Complete(RequestOk(message), end)
    }
    2 => {
      if context == ControlStream {
        return invalid
      }
      guard read_varint_at(input, start, end) is Some((request_id, offset)) else {
        return invalid
      }
      let (parameters, offset) = match
        read_parameters_at(input, offset, end, true) {
        Ok(value) => value
        Err(error) => return Invalid(error)
      }
      let update_context = match context {
        FetchRequestStream => ParameterScope::FetchUpdate
        _ => RequestUpdate
      }
      match validate_parameters_scope(parameters, update_context) {
        Ok(_) => ()
        Err(error) => return Invalid(error)
      }
      if offset != end {
        return invalid
      }
      Complete(RequestUpdate({ request_id, parameters, }), end)
    }
    0xd => {
      if context == ControlStream {
        return invalid
      }
      guard read_varint_at(input, start, end) is Some((request_id, offset)) else {
        return invalid
      }
      guard read_track_at(input, offset, end) is Some((track, offset)) else {
        return invalid
      }
      let (parameters, offset) = match
        read_parameters_at(input, offset, end, true) {
        Ok(value) => value
        Err(error) => return Invalid(error)
      }
      match validate_parameters_scope(parameters, TrackStatus) {
        Ok(_) => ()
        Err(error) => return Invalid(error)
      }
      if offset != end {
        return invalid
      }
      Complete(TrackStatus({ request_id, track, parameters, }), end)
    }
    0x16 => {
      if context == ControlStream {
        return invalid
      }
      guard read_varint_at(input, start, end) is Some((request_id, offset)) else {
        return invalid
      }
      guard read_track_at(input, offset, end) is Some((track, offset)) else {
        return invalid
      }
      let (parameters, offset) = match
        read_parameters_at(input, offset, end, true) {
        Ok(value) => value
        Err(error) => return Invalid(error)
      }
      match validate_parameters_scope(parameters, Fetch) {
        Ok(_) => ()
        Err(error) => return Invalid(error)
      }
      if offset != end {
        return invalid
      }
      Complete(Fetch({ request_id, track, parameters, }), end)
    }
    0x18 => {
      match context {
        ControlStream | RequestStream => return invalid
        FetchRequestStream => ()
        RequestStreamFor(_) => return invalid
        AnyStream => ()
      }
      if start >= end || input[start] > 1 {
        return invalid
      }
      guard read_varint_at(input, start + 1, end) is Some((end_group, offset)) else {
        return invalid
      }
      guard read_varint_at(input, offset, end) is Some((end_object, offset)) else {
        return invalid
      }
      let (parameters, offset) = match
        read_parameters_at(input, offset, end, true) {
        Ok(value) => value
        Err(error) => return Invalid(error)
      }
      match validate_parameters_scope(parameters, FetchOk) {
        Ok(_) => ()
        Err(error) => return Invalid(error)
      }
      let track_properties = input[offset:end].to_owned()
      if !valid_object_properties(track_properties) {
        return invalid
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
    }
    0x10 => {
      guard read_bytes_at(input, start, end) is Some((uri, offset)) else {
        return invalid
      }
      if uri.length() > 8192 {
        return invalid
      }
      guard read_varint_at(input, offset, end) is Some((timeout_ms, offset)) else {
        return invalid
      }
      if offset != end {
        return invalid
      }
      Complete(GoAway({ uri, timeout_ms, }), end)
    }
    5 => {
      if context == ControlStream {
        return invalid
      }
      guard read_varint_at(input, start, end) is Some((code, offset)) else {
        return invalid
      }
      guard read_varint_at(input, offset, end) is Some((retry_interval, offset)) else {
        return invalid
      }
      guard read_reason_at(input, offset, end) is Some((reason, offset)) else {
        return invalid
      }
      if code != 0x34 && offset != end {
        return invalid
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
    }
    0x0b => {
      if context == ControlStream {
        return invalid
      }
      guard read_varint_at(input, start, end) is Some((code, offset)) else {
        return invalid
      }
      guard read_varint_at(input, offset, end) is Some((stream_count, offset)) else {
        return invalid
      }
      guard read_reason_at(input, offset, end) is Some((reason, offset)) else {
        return invalid
      }
      if offset != end {
        return invalid
      }
      Complete(PublishDone({ code, stream_count, reason, }), end)
    }
    6 | 0x50 | 0x51 => {
      if context == ControlStream {
        return invalid
      }
      guard read_varint_at(input, start, end) is Some((request_id, offset)) else {
        return invalid
      }
      guard read_track_namespace_at(input, offset, end)
        is Some((track_namespace, offset)) else {
        return invalid
      }
      let (parameters, offset) = match
        read_parameters_at(input, offset, end, true) {
        Ok(value) => value
        Err(error) => return Invalid(error)
      }
      let scope = if kind == 0x51 {
        ParameterScope::SubscribeTracks
      } else {
        NamespaceRequest
      }
      match validate_parameters_scope(parameters, scope) {
        Ok(_) => ()
        Err(error) => return Invalid(error)
      }
      if offset != end {
        return invalid
      }
      let message = NamespaceRequestMessage::{
        request_id,
        track_namespace,
        parameters,
      }
      if kind == 6 {
        Complete(PublishNamespace(message), end)
      } else if kind == 0x50 {
        Complete(SubscribeNamespace(message), end)
      } else {
        Complete(SubscribeTracks(message), end)
      }
    }
    8 | 0xe => {
      if context == ControlStream {
        return invalid
      }
      guard read_track_namespace_at(input, start, end)
        is Some((track_namespace, offset)) else {
        return invalid
      }
      if offset != end {
        return invalid
      }
      if kind == 8 {
        Complete(Namespace({ track_namespace, }), end)
      } else {
        Complete(NamespaceDone({ track_namespace, }), end)
      }
    }
    0xf => {
      if context == ControlStream {
        return invalid
      }
      guard read_track_namespace_at(input, start, end)
        is Some((track_namespace_suffix, offset)) else {
        return invalid
      }
      guard read_bytes_at(input, offset, end) is Some((track_name, offset)) else {
        return invalid
      }
      if offset != end {
        return invalid
      }
      Complete(PublishSkipped({ track_namespace_suffix, track_name, }), end)
    }
    0x22 => {
      if context == ControlStream {
        return invalid
      }
      let (parameters, offset) = match
        read_parameters_at(input, start, end, true) {
        Ok(value) => value
        Err(error) => return Invalid(error)
      }
      match validate_parameters_scope(parameters, PublishStateNotify) {
        Ok(_) => ()
        Err(error) => return Invalid(error)
      }
      if offset != end {
        return invalid
      }
      Complete(PublishStateNotify({ parameters, }), end)
    }
    _ => Invalid(UnsupportedControlMessage(kind))
  }
}
