///|
/// A zero object ID and a nil publisher priority use their omitted wire forms;
/// Normal status is implicit when the payload is non-empty.
#derive(Debug, Eq)
pub(all) struct ObjectDatagram {
  track_alias : UInt64
  group_id : UInt64
  object_id : UInt64
  publisher_priority : Byte?
  end_of_group : Bool
  properties : Bytes
  status : ObjectStatus
  payload : Bytes
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum ReceivedDatagram {
  Object(ObjectDatagram)
  Padding
}

///|
pub extend ReceivedDatagram with Debug::{to_repr}

///|
pub extend ReceivedDatagram with Eq::{equal, not_equal}

///|
pub extend ObjectDatagram with Debug::{to_repr}

///|
pub extend ObjectDatagram with Eq::{equal, not_equal}

///|
#warnings("-missing_doc")
pub fn encode_object_datagram(
  datagram : ObjectDatagram,
) -> Result[Bytes, EncodeError] {
  let writer = ByteWriter::new(capacity=32)
  match write_object_datagram(writer, datagram) {
    Ok(_) => Ok(writer.finish())
    Err(error) => Err(EncodeError::new(error))
  }
}

///|
#warnings("-missing_doc")
pub fn ObjectDatagram::encoded_size(
  self : ObjectDatagram,
) -> Result[Int32, EncodeError] {
  let writer = ByteWriter::new_counter()
  match write_object_datagram(writer, self) {
    Ok(_) => Ok(writer.length())
    Err(error) => Err(EncodeError::new(error))
  }
}

///|
fn write_object_datagram(
  writer : ByteWriter,
  datagram : ObjectDatagram,
) -> Result[Unit, CodecError] {
  if !valid_object_property_values(datagram.properties) {
    return Err(InvalidDatagram)
  }
  if !valid_prior_gap_values(
      datagram.properties,
      datagram.group_id,
      datagram.object_id,
    ) {
    return Err(InvalidDatagram)
  }
  let has_properties = !datagram.properties.is_empty()
  let has_status = datagram.status != Normal || datagram.payload.is_empty()
  if has_status && datagram.end_of_group {
    return Err(InvalidDatagram)
  }
  if datagram.status != Normal &&
    (!datagram.payload.is_empty() || has_properties) {
    return Err(InvalidDatagram)
  }
  let mut kind = 0UL
  if has_properties {
    kind = kind | datagram_flag_has_properties
  }
  if datagram.end_of_group {
    kind = kind | datagram_flag_end_of_group
  }
  if datagram.object_id == 0UL {
    kind = kind | datagram_flag_zero_object_id
  }
  if datagram.publisher_priority is None {
    kind = kind | datagram_flag_default_priority
  }
  if has_status {
    kind = kind | datagram_flag_has_status
  }
  let status_value = match datagram.status {
    Normal => object_status_normal
    EndOfGroup => object_status_end_of_group
    EndOfTrack => object_status_end_of_track
  }
  writer.write_vi64(kind)
  writer.write_vi64(datagram.track_alias)
  writer.write_vi64(datagram.group_id)
  if datagram.object_id != 0UL {
    writer.write_vi64(datagram.object_id)
  }
  if datagram.publisher_priority is Some(priority) {
    writer.write_byte(priority)
  }
  if has_properties {
    writer.write_vi64(datagram.properties.length().to_uint64())
    writer.write_bytes(datagram.properties)
  }
  if has_status {
    writer.write_vi64(status_value)
  } else {
    writer.write_bytes(datagram.payload)
  }
  Ok(())
}

///|
#warnings("-missing_doc")
pub fn decode_datagram(input : Bytes) -> DecodeResult[ReceivedDatagram] {
  decode_datagram_view(input)
}

///|
#warnings("-missing_doc")
pub fn decode_datagram_view(
  input : BytesView,
) -> DecodeResult[ReceivedDatagram] {
  guard read_vi64_view(input, 0, input.length()) is Some((kind, after_kind)) else {
    return Incomplete(vi64_required(input, 0))
  }
  if kind == datagram_padding_type {
    return Complete(Padding, input.length())
  }
  if kind > datagram_type_max ||
    (kind & datagram_flag_reserved_mask) != 0UL ||
    (
      (kind & datagram_flag_has_status) != 0UL &&
      (kind & datagram_flag_end_of_group) != 0UL
    ) {
    return Invalid(DecodeError::new(InvalidDatagram, DatagramField, 0))
  }
  guard read_vi64_view(input, after_kind, input.length())
    is Some((track_alias, after_alias)) else {
    return Incomplete(vi64_required(input, after_kind))
  }
  guard read_vi64_view(input, after_alias, input.length())
    is Some((group_id, after_group)) else {
    return Incomplete(vi64_required(input, after_alias))
  }
  let mut next = after_group
  let object_id = if (kind & datagram_flag_zero_object_id) != 0UL {
    0UL
  } else {
    guard read_vi64_view(input, next, input.length())
      is Some((value, after_value)) else {
      return Incomplete(vi64_required(input, next))
    }
    next = after_value
    value
  }
  let publisher_priority = if (kind & datagram_flag_default_priority) != 0UL {
    None
  } else {
    if next >= input.length() {
      return Incomplete(next + 1)
    }
    let value = Some(input[next])
    next = next + 1
    value
  }
  let properties = if (kind & datagram_flag_has_properties) != 0UL {
    guard read_vi64_view(input, next, input.length())
      is Some((length, after_length)) else {
      return Incomplete(vi64_required(input, next))
    }
    if length == 0UL || length > (input.length() - after_length).to_uint64() {
      return Invalid(DecodeError::new(InvalidDatagram, DatagramField, next))
    }
    let end = after_length + length.to_int()
    let value = input[after_length:end].to_owned()
    match validate_object_property_values(value) {
      Ok(_) => ()
      Err(error) =>
        return Invalid(
          DecodeError::new(
            object_property_decode_cause(error, InvalidDatagram),
            ObjectPropertiesField,
            after_length + error.offset,
          ),
        )
    }
    match validate_prior_gap_values(value, group_id, object_id) {
      Ok(_) => ()
      Err(error) =>
        return Invalid(
          DecodeError::new(
            object_property_decode_cause(error, InvalidDatagram),
            ObjectPropertiesField,
            after_length + error.offset,
          ),
        )
    }
    next = end
    value
  } else {
    b""
  }
  let status = if (kind & datagram_flag_has_status) != 0UL {
    guard read_vi64_view(input, next, input.length())
      is Some((value, after_status)) else {
      return Incomplete(vi64_required(input, next))
    }
    if after_status != input.length() {
      return Invalid(
        DecodeError::new(InvalidDatagram, DatagramField, after_status),
      )
    }
    if value == object_status_normal {
      Normal
    } else if value == object_status_end_of_group {
      EndOfGroup
    } else if value == object_status_end_of_track {
      EndOfTrack
    } else {
      return Invalid(DecodeError::new(InvalidDatagram, DatagramField, next))
    }
  } else {
    if next == input.length() {
      return Invalid(DecodeError::new(InvalidDatagram, DatagramField, next))
    }
    Normal
  }
  if status != Normal && !properties.is_empty() {
    return Invalid(DecodeError::new(InvalidDatagram, DatagramField, next))
  }
  let payload = if (kind & datagram_flag_has_status) != 0UL {
    b""
  } else {
    input[next:].to_owned()
  }
  Complete(
    Object({
      track_alias,
      group_id,
      object_id,
      publisher_priority,
      end_of_group: (kind & datagram_flag_end_of_group) != 0UL,
      properties,
      status,
      payload,
    }),
    input.length(),
  )
}

///|
/// Preserves the specific malformed-track property causes through datagram and
/// FETCH object decoding; other property errors keep the caller's wire error.
fn object_property_decode_cause(
  error : DecodeError,
  fallback : CodecError,
) -> CodecError {
  match error.cause() {
    NestedImmutableProperties
    | DuplicateImmutableProperties
    | MalformedPriorGroupIdGap
    | MalformedPriorObjectIdGap => error.cause()
    _ => fallback
  }
}

///|
fn validate_object_properties(input : Bytes) -> Result[Unit, DecodeError] {
  validate_track_properties(input)
}

///|
fn validate_object_property_values(input : Bytes) -> Result[Unit, DecodeError] {
  match validate_property_list(input) {
    Err(error) => return Err(error)
    Ok(_) => ()
  }
  match has_mandatory_object_property(input) {
    Err(error) => return Err(error)
    Ok(true) =>
      return Err(
        DecodeError::new(InvalidTrackProperties, ObjectPropertiesField, 0),
      )
    Ok(false) => ()
  }
  match prior_group_id_gap(input) {
    Err(error) => return Err(error)
    Ok(_) => ()
  }
  match prior_object_id_gap(input) {
    Err(error) => return Err(error)
    Ok(_) => ()
  }
  Ok(())
}

///|
fn validate_property_list(input : Bytes) -> Result[Unit, DecodeError] {
  walk_properties(input, fn(_kind, _value, _offset) { false })
}

///|
fn valid_object_properties(input : Bytes) -> Bool {
  match validate_object_properties(input) {
    Ok(_) => true
    Err(_) => false
  }
}

///|
fn valid_object_property_values(input : Bytes) -> Bool {
  match validate_object_property_values(input) {
    Ok(_) => true
    Err(_) => false
  }
}

///|
fn valid_prior_gap_values(
  properties : Bytes,
  group_id : UInt64,
  object_id : UInt64,
) -> Bool {
  match validate_prior_gap_values(properties, group_id, object_id) {
    Ok(_) => true
    Err(_) => false
  }
}

///|
/// Reads the Track Alias from an Object Datagram prefix without decoding its
/// properties or payload, so a malformed Object Properties list can be
/// attributed to a track (Draft 22 §12.1). Returns None for padding, an
/// invalid kind, or a truncated prefix.
pub fn peek_object_datagram_track_alias(input : Bytes) -> UInt64? {
  guard read_vi64(input, 0, input.length()) is Some((kind, after_kind)) else {
    return None
  }
  if kind == datagram_padding_type ||
    kind > datagram_type_max ||
    (kind & datagram_flag_reserved_mask) != 0UL ||
    (
      (kind & datagram_flag_has_status) != 0UL &&
      (kind & datagram_flag_end_of_group) != 0UL
    ) {
    return None
  }
  match read_vi64(input, after_kind, input.length()) {
    Some((track_alias, _)) => Some(track_alias)
    None => None
  }
}

///|
#warnings("-missing_doc")
pub fn decode_object_datagram(input : Bytes) -> DecodeResult[ObjectDatagram] {
  decode_object_datagram_view(input)
}

///|
#warnings("-missing_doc")
pub fn decode_object_datagram_view(
  input : BytesView,
) -> DecodeResult[ObjectDatagram] {
  match decode_datagram_view(input) {
    Complete(Object(datagram), consumed) => Complete(datagram, consumed)
    Complete(Padding, _) =>
      Invalid(DecodeError::new(InvalidDatagram, DatagramField, 0))
    Incomplete(needed) => Incomplete(needed)
    Invalid(error) => Invalid(error)
  }
}
