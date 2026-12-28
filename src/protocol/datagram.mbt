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
/// Wire size of an Object Datagram, using the same validation as the encoder.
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
  if !valid_object_properties(datagram.properties) {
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
/// View-based `decode_datagram`.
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
    match validate_object_properties(value) {
      Ok(_) => ()
      Err(error) =>
        return Invalid(
          DecodeError::new(
            InvalidDatagram,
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
/// Validate a Draft 22 KVP property list and report the failing offset.
fn validate_object_properties(input : Bytes) -> Result[Unit, DecodeError] {
  let mut next = 0
  let mut previous = 0UL
  while next < input.length() {
    guard read_vi64(input, next, input.length()) is Some((delta, after_delta)) else {
      return Err(
        DecodeError::new(InvalidTrackProperties, ObjectPropertiesField, next),
      )
    }
    if delta > max_vi64_value - previous {
      return Err(
        DecodeError::new(InvalidTrackProperties, ObjectPropertiesField, next),
      )
    }
    let kind = previous + delta
    next = after_delta
    if (kind & 1UL) == 0UL {
      guard read_vi64(input, next, input.length()) is Some((_, after_value)) else {
        return Err(
          DecodeError::new(InvalidTrackProperties, ObjectPropertiesField, next),
        )
      }
      next = after_value
    } else {
      guard read_vi64(input, next, input.length())
        is Some((length, after_length)) else {
        return Err(
          DecodeError::new(InvalidTrackProperties, ObjectPropertiesField, next),
        )
      }
      if length > max_track_property_blob ||
        length > (input.length() - after_length).to_uint64() {
        return Err(
          DecodeError::new(InvalidTrackProperties, ObjectPropertiesField, next),
        )
      }
      next = after_length + length.to_int()
    }
    previous = kind
  }
  Ok(())
}

///|
/// Boolean form used by encoders that only need to reject malformed values.
fn valid_object_properties(input : Bytes) -> Bool {
  match validate_object_properties(input) {
    Ok(_) => true
    Err(_) => false
  }
}

///|
#warnings("-missing_doc")
pub fn decode_object_datagram(input : Bytes) -> DecodeResult[ObjectDatagram] {
  decode_object_datagram_view(input)
}

///|
/// View-based `decode_object_datagram`.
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
