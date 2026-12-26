///|
/// Wire-size measurement for protocol values. Every function returns the same
/// byte count as the corresponding encoder, including framing and varint
/// prefixes, and reports the same validation errors. These functions do not
/// allocate an encoded buffer.

///|
/// Encoded byte length of a track name, including its namespace field count,
/// field lengths, and the track name length prefix.
pub fn TrackName::encoded_size(self : TrackName) -> Result[Int32, CodecError] {
  if self.namespace_fields.length() > 32 {
    return Err(InvalidTrackName)
  }
  let mut total = self.name.length()
  for field in self.namespace_fields {
    if field.is_empty() {
      return Err(InvalidTrackName)
    }
    total += field.length()
    if total > 4096 {
      return Err(InvalidTrackName)
    }
  }
  if total > 4096 {
    return Err(InvalidTrackName)
  }
  let mut size = vi64_width(self.namespace_fields.length().to_uint64())
  for field in self.namespace_fields {
    size += vi64_width(field.length().to_uint64()) + field.length()
  }
  size += vi64_width(self.name.length().to_uint64()) + self.name.length()
  Ok(size)
}

///|
/// Encoded byte length of a track namespace, including its field count and
/// each field length prefix.
pub fn TrackNamespace::encoded_size(
  self : TrackNamespace,
) -> Result[Int32, CodecError] {
  if self.fields.length() > 32 {
    return Err(InvalidTrackName)
  }
  let mut total = 0
  for field in self.fields {
    if field.is_empty() {
      return Err(InvalidTrackName)
    }
    total += field.length()
    if total > 4096 {
      return Err(InvalidTrackName)
    }
  }
  let mut size = vi64_width(self.fields.length().to_uint64())
  for field in self.fields {
    size += vi64_width(field.length().to_uint64()) + field.length()
  }
  Ok(size)
}

///|
fn location_filter_encoded_size(
  filter : LocationFilter,
) -> Result[Int32, CodecError] {
  match filter {
    Unfiltered => Ok(vi64_width(0UL))
    RelativeStart(start_group) => Ok(vi64_width(1UL) + vi64_width(start_group))
    AbsoluteStart(start_group, start_object) =>
      Ok(vi64_width(2UL) + vi64_width(start_group) + vi64_width(start_object))
    AbsoluteGroupRange(start_group, start_object, end_group) => {
      if end_group < start_group {
        return Err(InvalidParameterValue(location_filter_parameter_kind))
      }
      Ok(
        vi64_width(3UL) +
        vi64_width(start_group) +
        vi64_width(start_object) +
        vi64_width(end_group - start_group),
      )
    }
    AbsoluteRange(start_group, start_object, end_group, end_object) => {
      if end_group < start_group {
        return Err(InvalidParameterValue(location_filter_parameter_kind))
      }
      Ok(
        vi64_width(4UL) +
        vi64_width(start_group) +
        vi64_width(start_object) +
        vi64_width(end_group - start_group) +
        vi64_width(end_object),
      )
    }
    NextObject => Ok(vi64_width(5UL))
  }
}

///|
fn range_filter_encoded_size(
  kind : UInt64,
  filter : RangeFilter,
) -> Result[Int32, CodecError] {
  match filter.set_id {
    None => {
      if !filter.ranges.is_empty() || filter.property_type is Some(_) {
        return Err(InvalidParameterValue(kind))
      }
      Ok(vi64_width(0UL))
    }
    Some(_) => {
      let body_length = match range_filter_body_length(kind, filter) {
        Ok(length) => length
        Err(error) => return Err(error)
      }
      Ok(vi64_width(body_length.to_uint64()) + body_length)
    }
  }
}

///|
fn parameter_value_encoded_size(
  kind : UInt64,
  value : ParameterValue,
) -> Result[Int32, CodecError] {
  match (kind, value) {
    (0x10, Byte(value)) =>
      if value > 1 {
        Err(InvalidParameterValue(kind))
      } else {
        Ok(1)
      }
    (0x20, Byte(_)) => Ok(1)
    (0x35, Byte(value)) =>
      if value > 1 {
        Err(InvalidParameterValue(kind))
      } else {
        Ok(1)
      }
    (0x22, Byte(value)) =>
      if value < 1 || value > 2 {
        Err(InvalidParameterValue(kind))
      } else {
        Ok(1)
      }
    (0x09, Location(group, object)) =>
      Ok(vi64_width(group) + vi64_width(object))
    (0x02 | 0x04 | 0x06 | 0x08 | 0x0a | 0x32, VarInt(value)) =>
      Ok(vi64_width(value))
    (0x03, Data(value)) =>
      Ok(vi64_width(value.length().to_uint64()) + value.length())
    (0x21, LocationFilter(filter)) => location_filter_encoded_size(filter)
    (0x23, FillParameters(inner)) => {
      match validate_parameters_scope(inner, FillParameters) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      let body_size = match parameters_encoded_size(inner) {
        Ok(size) => size
        Err(error) => return Err(error)
      }
      Ok(vi64_width(body_size.to_uint64()) + body_size)
    }
    (0x25 | 0x26 | 0x27 | 0x28 | 0x29, RangeFilter(filter)) =>
      range_filter_encoded_size(kind, filter)
    (0x34, NamespacePrefix(value)) => value.encoded_size()
    _ => Err(UnsupportedParameter(kind))
  }
}

///|
/// Encoded byte length of a Message Parameter list, including its parameter
/// count. Validates ordering, duplicates, and each value's encoding rules like
/// `write_parameters`.
pub fn parameters_encoded_size(
  parameters : Array[MessageParameter],
) -> Result[Int32, CodecError] {
  let mut size = vi64_width(parameters.length().to_uint64())
  let mut previous = 0UL
  let mut first = true
  for parameter in parameters {
    if parameter.kind < previous {
      return Err(OptionsOutOfOrder)
    }
    if !first &&
      parameter.kind == previous &&
      !parameter_repeatable(parameter.kind) {
      return Err(DuplicateParameter(parameter.kind))
    }
    size += vi64_width(parameter.kind - previous)
    let value_size = match
      parameter_value_encoded_size(parameter.kind, parameter.value) {
      Ok(value) => value
      Err(error) => return Err(error)
    }
    size += value_size
    previous = parameter.kind
    first = false
  }
  Ok(size)
}

///|
/// Encoded byte length of a SETUP frame, including its message type and
/// two-byte length header. Validates option ordering, parity, uniqueness, and
/// the payload size limit like `encode_setup`.
pub fn Setup::encoded_size(self : Setup) -> Result[Int32, CodecError] {
  let mut payload = 0
  let mut previous = 0UL
  let mut first = true
  for option in self.options {
    if option.kind < previous {
      return Err(OptionsOutOfOrder)
    }
    if !first && option.kind == previous && unique_option(option.kind) {
      return Err(DuplicateOption(option.kind))
    }
    let delta = option.kind - previous
    let option_size = match option.value {
      Integer(value) =>
        if (option.kind & 1) != 0 {
          return Err(InvalidOptionValue(option.kind))
        } else {
          vi64_width(delta) + vi64_width(value)
        }
      Data(value) => {
        if (option.kind & 1) == 0 {
          return Err(InvalidOptionValue(option.kind))
        }
        if value.length() > 65535 {
          return Err(MessageTooLarge)
        }
        vi64_width(delta) +
        vi64_width(value.length().to_uint64()) +
        value.length()
      }
    }
    if payload + option_size > 65535 {
      return Err(MessageTooLarge)
    }
    payload += option_size
    previous = option.kind
    first = false
  }
  Ok(vi64_width(0x2f00UL) + 2 + payload)
}

///|
fn control_frame_encoded_size(
  kind : UInt64,
  payload : Int32,
) -> Result[Int32, CodecError] {
  if payload > 65535 {
    Err(MessageTooLarge)
  } else {
    Ok(vi64_width(kind) + 2 + payload)
  }
}

///|
fn subscribe_encoded_size(
  message : SubscribeMessage,
) -> Result[Int32, CodecError] {
  match validate_parameters_scope(message.parameters, Subscribe) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let track = match message.track.encoded_size() {
    Ok(size) => size
    Err(error) => return Err(error)
  }
  let parameters = match parameters_encoded_size(message.parameters) {
    Ok(size) => size
    Err(error) => return Err(error)
  }
  control_frame_encoded_size(
    3,
    vi64_width(message.request_id) + track + parameters,
  )
}

///|
fn track_status_encoded_size(
  message : SubscribeMessage,
) -> Result[Int32, CodecError] {
  match validate_parameters_scope(message.parameters, TrackStatus) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let track = match message.track.encoded_size() {
    Ok(size) => size
    Err(error) => return Err(error)
  }
  let parameters = match parameters_encoded_size(message.parameters) {
    Ok(size) => size
    Err(error) => return Err(error)
  }
  control_frame_encoded_size(
    0xd,
    vi64_width(message.request_id) + track + parameters,
  )
}

///|
fn publish_encoded_size(message : PublishMessage) -> Result[Int32, CodecError] {
  match validate_parameters_scope(message.parameters, Publish) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if !valid_object_properties(message.properties) {
    return Err(InvalidTrackProperties)
  }
  let track = match message.track.encoded_size() {
    Ok(size) => size
    Err(error) => return Err(error)
  }
  let parameters = match parameters_encoded_size(message.parameters) {
    Ok(size) => size
    Err(error) => return Err(error)
  }
  control_frame_encoded_size(
    0x1d,
    vi64_width(message.request_id) +
    track +
    vi64_width(message.track_alias) +
    parameters +
    message.properties.length(),
  )
}

///|
fn subscribe_ok_encoded_size(
  message : SubscribeOkMessage,
) -> Result[Int32, CodecError] {
  match validate_parameters_scope(message.parameters, SubscribeOk) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if !valid_object_properties(message.properties) {
    return Err(InvalidTrackProperties)
  }
  let parameters = match parameters_encoded_size(message.parameters) {
    Ok(size) => size
    Err(error) => return Err(error)
  }
  control_frame_encoded_size(
    4,
    vi64_width(message.track_alias) + parameters + message.properties.length(),
  )
}

///|
fn request_ok_encoded_size(
  message : RequestOkMessage,
  context : RequestOkContext,
) -> Result[Int32, CodecError] {
  match validate_request_ok(message, context) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let parameters = match parameters_encoded_size(message.parameters) {
    Ok(size) => size
    Err(error) => return Err(error)
  }
  control_frame_encoded_size(7, parameters + message.properties.length())
}

///|
fn request_update_encoded_size(
  message : RequestUpdateMessage,
  context : ControlStreamContext,
) -> Result[Int32, CodecError] {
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
  let parameters = match parameters_encoded_size(message.parameters) {
    Ok(size) => size
    Err(error) => return Err(error)
  }
  control_frame_encoded_size(2, vi64_width(message.request_id) + parameters)
}

///|
fn fetch_encoded_size(message : FetchMessage) -> Result[Int32, CodecError] {
  match validate_parameters_scope(message.parameters, Fetch) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let track = match message.track.encoded_size() {
    Ok(size) => size
    Err(error) => return Err(error)
  }
  let parameters = match parameters_encoded_size(message.parameters) {
    Ok(size) => size
    Err(error) => return Err(error)
  }
  control_frame_encoded_size(
    0x16,
    vi64_width(message.request_id) + track + parameters,
  )
}

///|
fn fetch_ok_encoded_size(message : FetchOkMessage) -> Result[Int32, CodecError] {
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
  let parameters = match parameters_encoded_size(message.parameters) {
    Ok(size) => size
    Err(error) => return Err(error)
  }
  control_frame_encoded_size(
    0x18,
    1 +
    vi64_width(message.end_location.group) +
    vi64_width(message.end_location.object) +
    parameters +
    message.track_properties.length(),
  )
}

///|
fn goaway_encoded_size(message : GoAwayMessage) -> Result[Int32, CodecError] {
  if message.uri.length() > 8192 {
    return Err(InvalidGoAwayUri)
  }
  control_frame_encoded_size(
    0x10,
    vi64_width(message.uri.length().to_uint64()) +
    message.uri.length() +
    vi64_width(message.timeout_ms),
  )
}

///|
fn request_error_encoded_size(
  message : RequestErrorMessage,
) -> Result[Int32, CodecError] {
  if message.reason.length() > 1024 {
    return Err(MalformedControlMessage)
  }
  if message.code != 0x34 && !message.redirect.is_empty() {
    return Err(MalformedControlMessage)
  }
  control_frame_encoded_size(
    5,
    vi64_width(message.code) +
    vi64_width(message.retry_interval) +
    vi64_width(message.reason.length().to_uint64()) +
    message.reason.length() +
    message.redirect.length(),
  )
}

///|
fn publish_done_encoded_size(
  message : PublishDoneMessage,
) -> Result[Int32, CodecError] {
  if message.reason.length() > 1024 {
    return Err(MalformedControlMessage)
  }
  control_frame_encoded_size(
    0x0b,
    vi64_width(message.code) +
    vi64_width(message.stream_count) +
    vi64_width(message.reason.length().to_uint64()) +
    message.reason.length(),
  )
}

///|
fn namespace_request_encoded_size(
  kind : UInt64,
  message : NamespaceRequestMessage,
) -> Result[Int32, CodecError] {
  match validate_parameters_scope(message.parameters, NamespaceRequest) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let track_namespace = match message.track_namespace.encoded_size() {
    Ok(size) => size
    Err(error) => return Err(error)
  }
  let parameters = match parameters_encoded_size(message.parameters) {
    Ok(size) => size
    Err(error) => return Err(error)
  }
  control_frame_encoded_size(
    kind,
    vi64_width(message.request_id) + track_namespace + parameters,
  )
}

///|
fn subscribe_tracks_encoded_size(
  message : NamespaceRequestMessage,
) -> Result[Int32, CodecError] {
  match validate_parameters_scope(message.parameters, SubscribeTracks) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let track_namespace = match message.track_namespace.encoded_size() {
    Ok(size) => size
    Err(error) => return Err(error)
  }
  let parameters = match parameters_encoded_size(message.parameters) {
    Ok(size) => size
    Err(error) => return Err(error)
  }
  control_frame_encoded_size(
    0x51,
    vi64_width(message.request_id) + track_namespace + parameters,
  )
}

///|
fn namespace_suffix_encoded_size(
  kind : UInt64,
  message : NamespaceSuffixMessage,
) -> Result[Int32, CodecError] {
  let track_namespace = match message.track_namespace.encoded_size() {
    Ok(size) => size
    Err(error) => return Err(error)
  }
  control_frame_encoded_size(kind, track_namespace)
}

///|
fn publish_skipped_encoded_size(
  message : PublishSkippedMessage,
) -> Result[Int32, CodecError] {
  let track_namespace_suffix = match
    message.track_namespace_suffix.encoded_size() {
    Ok(size) => size
    Err(error) => return Err(error)
  }
  control_frame_encoded_size(
    0xf,
    track_namespace_suffix +
    vi64_width(message.track_name.length().to_uint64()) +
    message.track_name.length(),
  )
}

///|
fn publish_state_notify_encoded_size(
  message : PublishStateNotifyMessage,
) -> Result[Int32, CodecError] {
  match validate_parameters_scope(message.parameters, PublishStateNotify) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let parameters = match parameters_encoded_size(message.parameters) {
    Ok(size) => size
    Err(error) => return Err(error)
  }
  control_frame_encoded_size(0x22, parameters)
}

///|
/// Encoded byte length of a REQUEST_ERROR frame.
pub fn RequestErrorMessage::encoded_size(
  self : RequestErrorMessage,
) -> Result[Int32, CodecError] {
  request_error_encoded_size(self)
}

///|
/// Encoded byte length of a REQUEST_OK frame for the given response context.
pub fn RequestOkMessage::encoded_size(
  self : RequestOkMessage,
  context : RequestOkContext,
) -> Result[Int32, CodecError] {
  request_ok_encoded_size(self, context)
}

///|
/// Encoded byte length of a FETCH_OK frame.
pub fn FetchOkMessage::encoded_size(
  self : FetchOkMessage,
) -> Result[Int32, CodecError] {
  fetch_ok_encoded_size(self)
}

///|
/// Encoded byte length of a PUBLISH_DONE frame.
pub fn PublishDoneMessage::encoded_size(
  self : PublishDoneMessage,
) -> Result[Int32, CodecError] {
  publish_done_encoded_size(self)
}

///|
/// Encoded byte length of a control message frame. REQUEST_OK uses the
/// `Publish` response context, matching `encode_request_ok`; callers that know
/// another context use `RequestOkMessage::encoded_size` directly.
pub fn ControlMessage::encoded_size(
  self : ControlMessage,
) -> Result[Int32, CodecError] {
  match self {
    Subscribe(value) => subscribe_encoded_size(value)
    TrackStatus(value) => track_status_encoded_size(value)
    Publish(value) => publish_encoded_size(value)
    SubscribeOk(value) => subscribe_ok_encoded_size(value)
    RequestOk(value) => request_ok_encoded_size(value, Publish)
    RequestUpdate(value) => request_update_encoded_size(value, RequestStream)
    Fetch(value) => fetch_encoded_size(value)
    FetchOk(value) => fetch_ok_encoded_size(value)
    GoAway(value) => goaway_encoded_size(value)
    RequestError(value) => request_error_encoded_size(value)
    PublishDone(value) => publish_done_encoded_size(value)
    PublishNamespace(value) => namespace_request_encoded_size(6, value)
    SubscribeNamespace(value) => namespace_request_encoded_size(0x50, value)
    SubscribeTracks(value) => subscribe_tracks_encoded_size(value)
    Namespace(value) => namespace_suffix_encoded_size(8, value)
    NamespaceDone(value) => namespace_suffix_encoded_size(0xe, value)
    PublishSkipped(value) => publish_skipped_encoded_size(value)
    PublishStateNotify(value) => publish_state_notify_encoded_size(value)
  }
}
