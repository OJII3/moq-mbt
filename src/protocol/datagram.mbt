///|
/// One Object carried by a Draft 22 OBJECT_DATAGRAM. A zero object ID and a
/// nil publisher priority use their omitted wire forms; Normal status is
/// implicit when the payload is non-empty.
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
/// A datagram received on the MOQT transport.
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
/// Encode one Draft 22 OBJECT_DATAGRAM.
pub fn encode_object_datagram(
  datagram : ObjectDatagram,
) -> Result[Bytes, CodecError] {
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
    kind = kind | 0x01UL
  }
  if datagram.end_of_group {
    kind = kind | 0x02UL
  }
  if datagram.object_id == 0UL {
    kind = kind | 0x04UL
  }
  if datagram.publisher_priority is None {
    kind = kind | 0x08UL
  }
  if has_status {
    kind = kind | 0x20UL
  }
  let status_value = match datagram.status {
    Normal => 0UL
    EndOfGroup => 3UL
    EndOfTrack => 4UL
  }
  let mut capacity = vi64_width(kind) +
    vi64_width(datagram.track_alias) +
    vi64_width(datagram.group_id)
  if datagram.object_id != 0UL {
    capacity += vi64_width(datagram.object_id)
  }
  if datagram.publisher_priority is Some(_) {
    capacity += 1
  }
  if has_properties {
    capacity += vi64_width(datagram.properties.length().to_uint64()) +
      datagram.properties.length()
  }
  if has_status {
    capacity += vi64_width(status_value)
  } else {
    capacity += datagram.payload.length()
  }
  let writer = ByteWriter::new(capacity~)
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
  Ok(writer.finish())
}

///|
/// Decode one complete Draft 22 OBJECT_DATAGRAM or padding datagram.
pub fn decode_datagram(input : Bytes) -> DecodeResult[ReceivedDatagram] {
  guard read_vi64(input, 0, input.length()) is Some((kind, after_kind)) else {
    return Incomplete
  }
  if kind == 0x132b3e29UL {
    return Complete(Padding, input.length())
  }
  if kind > 0x2fUL ||
    (kind & 0xd0UL) != 0UL ||
    ((kind & 0x20UL) != 0UL && (kind & 0x02UL) != 0UL) {
    return Invalid(InvalidDatagram)
  }
  guard read_vi64(input, after_kind, input.length())
    is Some((track_alias, after_alias)) else {
    return Incomplete
  }
  guard read_vi64(input, after_alias, input.length())
    is Some((group_id, after_group)) else {
    return Incomplete
  }
  let mut next = after_group
  let object_id = if (kind & 0x04UL) != 0UL {
    0UL
  } else {
    guard read_vi64(input, next, input.length()) is Some((value, after_value)) else {
      return Incomplete
    }
    next = after_value
    value
  }
  let publisher_priority = if (kind & 0x08UL) != 0UL {
    None
  } else {
    if next >= input.length() {
      return Incomplete
    }
    let value = Some(input[next])
    next = next + 1
    value
  }
  let properties = if (kind & 0x01UL) != 0UL {
    guard read_vi64(input, next, input.length()) is Some((length, after_length)) else {
      return Incomplete
    }
    if length == 0UL || length > (input.length() - after_length).to_uint64() {
      return Invalid(InvalidDatagram)
    }
    let end = after_length + length.to_int()
    let value = input[after_length:end].to_owned()
    if !valid_object_properties(value) {
      return Invalid(InvalidDatagram)
    }
    next = end
    value
  } else {
    b""
  }
  let status = if (kind & 0x20UL) != 0UL {
    guard read_vi64(input, next, input.length()) is Some((value, after_status)) else {
      return Incomplete
    }
    if after_status != input.length() {
      return Invalid(InvalidDatagram)
    }
    match value {
      0UL => Normal
      3UL => EndOfGroup
      4UL => EndOfTrack
      _ => return Invalid(InvalidDatagram)
    }
  } else {
    if next == input.length() {
      return Invalid(InvalidDatagram)
    }
    Normal
  }
  if status != Normal && !properties.is_empty() {
    return Invalid(InvalidDatagram)
  }
  let payload = if (kind & 0x20UL) != 0UL {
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
      end_of_group: (kind & 0x02UL) != 0UL,
      properties,
      status,
      payload,
    }),
    input.length(),
  )
}

///|
/// Validate the generic Key-Value-Pair syntax used by Object Properties.
/// Unknown property types remain valid when their wire structure is valid.
fn valid_object_properties(input : Bytes) -> Bool {
  let mut next = 0
  let mut previous = 0UL
  while next < input.length() {
    guard read_vi64(input, next, input.length()) is Some((delta, after_delta)) else {
      return false
    }
    if delta > 0xffffffffffffffffUL - previous {
      return false
    }
    let kind = previous + delta
    next = after_delta
    if (kind & 1UL) == 0UL {
      guard read_vi64(input, next, input.length()) is Some((_, after_value)) else {
        return false
      }
      next = after_value
    } else {
      guard read_vi64(input, next, input.length())
        is Some((length, after_length)) else {
        return false
      }
      if length > 65535UL ||
        length > (input.length() - after_length).to_uint64() {
        return false
      }
      next = after_length + length.to_int()
    }
    previous = kind
  }
  true
}

///|
/// Decode one complete Draft 22 OBJECT_DATAGRAM.
pub fn decode_object_datagram(input : Bytes) -> DecodeResult[ObjectDatagram] {
  match decode_datagram(input) {
    Complete(Object(datagram), consumed) => Complete(datagram, consumed)
    Complete(Padding, _) => Invalid(InvalidDatagram)
    Incomplete => Incomplete
    Invalid(error) => Invalid(error)
  }
}
