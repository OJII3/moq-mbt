///|
/// FETCH data streams begin with a request-scoped header instead of a
/// Track Alias routed Subgroup header.
#derive(Debug, Eq)
pub(all) struct FetchHeader {
  request_id : UInt64
}

///|
/// Encode the FETCH_HEADER that starts a FETCH data stream.
pub fn encode_fetch_header(header : FetchHeader) -> Bytes {
  let writer = ByteWriter::new(
    capacity=vi64_width(0x05UL) + vi64_width(header.request_id),
  )
  writer.write_vi64(0x05UL)
  writer.write_vi64(header.request_id)
  writer.finish()
}

///|
/// Decode a FETCH_HEADER and report the number of consumed bytes.
pub fn decode_fetch_header(input : Bytes) -> DecodeResult[FetchHeader] {
  guard read_vi64(input, 0, input.length()) is Some((kind, after_kind)) else {
    return Incomplete
  }
  if kind != 0x05UL {
    return Invalid(UnexpectedMessageType(kind))
  }
  guard read_vi64(input, after_kind, input.length()) is Some((request_id, end)) else {
    return Incomplete
  }
  Complete({ request_id, }, end)
}

///|
/// The direction in which Group IDs advance in a FETCH data stream.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum FetchGroupOrder {
  Ascending
  Descending
}

///|
/// Object contents carried by a FETCH data stream. `subgroup_id` is nil for
/// datagram-forwarded Objects; publisher priority is resolved from stream state.
#derive(Debug, Eq)
pub(all) struct FetchObject {
  group_id : UInt64
  subgroup_id : UInt64?
  object_id : UInt64
  publisher_priority : Byte
  datagram_forwarding : Bool
  properties : Bytes
  payload : Bytes
}

///|
/// The reason a FETCH range ended without another Object.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum FetchRangeKind {
  EndOfNonExistentRange
  EndOfUnknownRange
  EndOfTimedOutRange
}

///|
/// An explicit end marker for a FETCH range.
#derive(Debug, Eq)
pub(all) struct FetchRangeEnd {
  group_id : UInt64
  object_id : UInt64
  kind : FetchRangeKind
}

///|
/// One frame in a FETCH data stream: an Object or a range end marker.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum FetchDataFrame {
  FetchDataObject(FetchObject)
  FetchDataRangeEnd(FetchRangeEnd)
}

///|
/// FETCH frame flag bit carrying an explicit group delta.
pub let fetch_group_delta_flag : UInt64 = 0x08UL

///|
/// FETCH frame flag bit carrying an explicit object delta.
pub let fetch_object_delta_flag : UInt64 = 0x04UL

///|
fn fetch_range_end_flags(kind : FetchRangeKind) -> UInt64 {
  let kind_bits = match kind {
    EndOfNonExistentRange => 0x80UL
    EndOfUnknownRange => 0x100UL
    EndOfTimedOutRange => 0x200UL
  }
  kind_bits | fetch_group_delta_flag | fetch_object_delta_flag
}

///|
/// Return the range-end kind encoded in FETCH frame flags, or `None` when the
/// flags do not carry a range-end marker.
pub fn fetch_range_end_kind(flags : UInt64) -> FetchRangeKind? {
  if flags == fetch_range_end_flags(EndOfNonExistentRange) {
    Some(EndOfNonExistentRange)
  } else if flags == fetch_range_end_flags(EndOfUnknownRange) {
    Some(EndOfUnknownRange)
  } else if flags == fetch_range_end_flags(EndOfTimedOutRange) {
    Some(EndOfTimedOutRange)
  } else {
    None
  }
}

///|
/// Stateful parser for the sequence following a FETCH_HEADER. Each call
/// consumes at most one complete frame; incomplete input leaves all state
/// unchanged so the same bytes can be retried after more data arrives.
pub struct FetchDataDecoder {
  group_order : FetchGroupOrder
  priv mut previous_group_id : UInt64?
  priv mut previous_object_id : UInt64?
  priv mut previous_subgroup_id : UInt64?
  priv mut previous_priority : Byte?
}

///|
/// Create a decoder for the frames that follow a FETCH_HEADER.
pub fn FetchDataDecoder::new(group_order : FetchGroupOrder) -> FetchDataDecoder {
  {
    group_order,
    previous_group_id: None,
    previous_object_id: None,
    previous_subgroup_id: None,
    previous_priority: None,
  }
}

///|
/// Decode the next complete frame. Incomplete input does not advance the
/// decoder, so callers can append bytes and retry the same frame.
pub fn FetchDataDecoder::decode_next(
  self : FetchDataDecoder,
  input : Bytes,
) -> DecodeResult[FetchDataFrame] {
  self.decode_next_view(input.exact_view())
}

///|
/// Decode the next complete frame from a byte view. Only the frame's
/// properties and payload are copied out.
pub fn FetchDataDecoder::decode_next_view(
  self : FetchDataDecoder,
  input : BytesView,
) -> DecodeResult[FetchDataFrame] {
  self.decode_next_inner(input, None)
}

///|
/// Decode the next frame from its header view and an already-owned payload.
/// The header must end immediately before the payload.
pub fn FetchDataDecoder::decode_next_with_payload(
  self : FetchDataDecoder,
  header : BytesView,
  payload : Bytes,
) -> DecodeResult[FetchDataFrame] {
  self.decode_next_inner(header, Some(payload))
}

///|
fn FetchDataDecoder::decode_next_inner(
  self : FetchDataDecoder,
  input : BytesView,
  payload_override : Bytes?,
) -> DecodeResult[FetchDataFrame] {
  guard read_vi64_view(input, 0, input.length()) is Some((flags, after_flags)) else {
    return Incomplete
  }
  let range_kind = fetch_range_end_kind(flags)
  if flags > 0x7fUL && range_kind is None {
    return Invalid(InvalidFetchObject)
  }
  let has_group_delta = (flags & fetch_group_delta_flag) != 0UL
  let has_object_delta = (flags & fetch_object_delta_flag) != 0UL
  let subgroup_mode = flags & 0x03UL
  let is_range_end = range_kind is Some(_)
  if is_range_end && (!has_group_delta || !has_object_delta) {
    return Invalid(InvalidFetchObject)
  }
  if self.previous_group_id is None && (!has_group_delta || !has_object_delta) {
    return Invalid(InvalidFetchObject)
  }
  if self.previous_group_id is None &&
    !is_range_end &&
    (
      (
        (flags & 0x40UL) == 0UL &&
        (subgroup_mode == 1UL || subgroup_mode == 2UL)
      ) ||
      (flags & 0x10UL) == 0UL
    ) {
    return Invalid(InvalidFetchObject)
  }
  let mut next = after_flags
  let group_value = if has_group_delta {
    guard read_vi64_view(input, next, input.length()) is Some((value, end)) else {
      return Incomplete
    }
    next = end
    Some(value)
  } else {
    None
  }
  let explicit_subgroup = if !is_range_end &&
    (flags & 0x40UL) == 0UL &&
    subgroup_mode == 3UL {
    guard read_vi64_view(input, next, input.length()) is Some((value, end)) else {
      return Incomplete
    }
    next = end
    Some(value)
  } else {
    None
  }
  let object_delta = if has_object_delta {
    guard read_vi64_view(input, next, input.length()) is Some((value, end)) else {
      return Incomplete
    }
    next = end
    Some(value)
  } else {
    None
  }
  let priority = if !is_range_end && (flags & 0x10UL) != 0UL {
    if next >= input.length() {
      return Incomplete
    }
    let value = input[next]
    next += 1
    Some(value)
  } else {
    None
  }
  let properties = if !is_range_end && (flags & 0x20UL) != 0UL {
    match read_bytes_view(input, next, input.length()) {
      Some((value, end)) => {
        if !valid_object_properties(value) {
          return Invalid(InvalidFetchObject)
        }
        next = end
        value
      }
      None => return Incomplete
    }
  } else {
    b""
  }
  let group_id = if is_range_end {
    group_value.unwrap()
  } else {
    match (self.previous_group_id, group_value) {
      (None, Some(value)) => value
      (Some(_), None) => self.previous_group_id.unwrap()
      (Some(previous), Some(delta)) =>
        match self.group_order {
          Ascending => {
            if delta >= 0xffffffffffffffffUL - previous {
              return Invalid(InvalidFetchObject)
            }
            previous + delta + 1UL
          }
          Descending => {
            if delta >= previous {
              return Invalid(InvalidFetchObject)
            }
            previous - delta - 1UL
          }
        }
      _ => return Invalid(InvalidFetchObject)
    }
  }
  let object_id = match (self.previous_object_id, object_delta) {
    (None, Some(value)) => value
    (Some(_), Some(delta)) if has_group_delta => delta
    (Some(previous), Some(delta)) => {
      if delta > 0xffffffffffffffffUL - previous {
        return Invalid(InvalidFetchObject)
      }
      previous + delta
    }
    (Some(previous), None) => {
      if previous == 0xffffffffffffffffUL {
        return Invalid(InvalidFetchObject)
      }
      previous + 1UL
    }
    _ => return Invalid(InvalidFetchObject)
  }
  if !is_range_end &&
    self.previous_group_id == Some(group_id) &&
    self.previous_object_id is Some(previous) &&
    object_id <= previous {
    return Invalid(InvalidFetchObject)
  }
  if is_range_end {
    if payload_override is Some(_) || next != input.length() {
      return Invalid(InvalidFetchObject)
    }
    let range = FetchDataRangeEnd({
      group_id,
      object_id,
      kind: range_kind.unwrap(),
    })
    self.previous_group_id = Some(group_id)
    self.previous_object_id = Some(object_id)
    return Complete(range, next)
  }
  let datagram_forwarding = (flags & 0x40UL) != 0UL
  let subgroup_id = if datagram_forwarding {
    None
  } else {
    match subgroup_mode {
      0UL => Some(0UL)
      1UL => self.previous_subgroup_id
      2UL =>
        match self.previous_subgroup_id {
          Some(previous) if previous < 0xffffffffffffffffUL =>
            Some(previous + 1UL)
          _ => None
        }
      _ => explicit_subgroup
    }
  }
  if !datagram_forwarding && subgroup_id is None {
    return Invalid(InvalidFetchObject)
  }
  let publisher_priority = if (flags & 0x10UL) != 0UL {
    priority
  } else {
    self.previous_priority
  }
  guard publisher_priority is Some(publisher_priority) else {
    return Invalid(InvalidFetchObject)
  }
  guard read_vi64_view(input, next, input.length())
    is Some((payload_length, after_payload_length)) else {
    return Incomplete
  }
  next = after_payload_length
  let payload = match payload_override {
    None => {
      if payload_length > (input.length() - next).to_uint64() {
        return Incomplete
      }
      let end = next + payload_length.to_int()
      input[next:end].to_owned()
    }
    Some(value) => {
      if payload_length != value.length().to_uint64() || next != input.length() {
        return Invalid(InvalidFetchObject)
      }
      value
    }
  }
  let end = next + payload_length.to_int()
  let frame = FetchDataObject({
    group_id,
    subgroup_id,
    object_id,
    publisher_priority,
    datagram_forwarding,
    properties,
    payload,
  })
  self.previous_group_id = Some(group_id)
  self.previous_object_id = Some(object_id)
  if !datagram_forwarding {
    self.previous_subgroup_id = subgroup_id
  }
  self.previous_priority = Some(publisher_priority)
  Complete(frame, end)
}

///|
/// A graceful FIN is valid only at a frame boundary.
pub fn FetchDataDecoder::finish(
  self : FetchDataDecoder,
  trailing : Bytes,
) -> Result[Unit, CodecError] {
  let check = FetchDataDecoder::{
    group_order: self.group_order,
    previous_group_id: self.previous_group_id,
    previous_object_id: self.previous_object_id,
    previous_subgroup_id: self.previous_subgroup_id,
    previous_priority: self.previous_priority,
  }
  let mut offset = 0
  while offset < trailing.length() {
    match check.decode_next_view(trailing[offset:]) {
      Incomplete => return Err(InvalidFetchObject)
      Invalid(error) => return Err(error)
      Complete(_, consumed) => offset += consumed
    }
  }
  Ok(())
}

///|
/// Stateful encoder counterpart to FetchDataDecoder.
pub struct FetchDataEncoder {
  group_order : FetchGroupOrder
  priv mut previous_group_id : UInt64?
  priv mut previous_object_id : UInt64?
  priv mut previous_subgroup_id : UInt64?
  priv mut previous_priority : Byte?
}

///|
/// Create an encoder for the frames that follow a FETCH_HEADER.
pub fn FetchDataEncoder::new(group_order : FetchGroupOrder) -> FetchDataEncoder {
  {
    group_order,
    previous_group_id: None,
    previous_object_id: None,
    previous_subgroup_id: None,
    previous_priority: None,
  }
}

///|
/// Encode one frame and advance the encoder's delta state.
pub fn FetchDataEncoder::encode(
  self : FetchDataEncoder,
  frame : FetchDataFrame,
) -> Result[Bytes, CodecError] {
  match frame {
    FetchDataObject(object) =>
      if !valid_object_properties(object.properties) {
        return Err(InvalidFetchObject)
      }
    FetchDataRangeEnd(_) => ()
  }
  let mut flags = 0UL
  let group_id = match frame {
    FetchDataObject(object) => object.group_id
    FetchDataRangeEnd(range) => range.group_id
  }
  let object_id = match frame {
    FetchDataObject(object) => object.object_id
    FetchDataRangeEnd(range) => range.object_id
  }
  let is_range_end = frame is FetchDataRangeEnd(_)
  let group_delta = if is_range_end {
    group_id
  } else {
    match self.previous_group_id {
      None => group_id
      Some(previous) =>
        if self.group_order == Ascending {
          if group_id <= previous {
            if group_id != previous {
              return Err(InvalidFetchObject)
            }
            0UL
          } else {
            group_id - previous - 1UL
          }
        } else if group_id >= previous {
          if group_id != previous {
            return Err(InvalidFetchObject)
          }
          0UL
        } else {
          previous - group_id - 1UL
        }
    }
  }
  let group_changed = self.previous_group_id is None ||
    group_id != self.previous_group_id.unwrap()
  if group_changed {
    flags = flags | fetch_group_delta_flag
  }
  match frame {
    FetchDataRangeEnd(range) => {
      flags = fetch_range_end_flags(range.kind)
      let capacity = vi64_width(flags) +
        vi64_width(group_delta) +
        vi64_width(object_id)
      let writer = ByteWriter::new(capacity~)
      writer.write_vi64(flags)
      writer.write_vi64(group_delta)
      writer.write_vi64(object_id)
      self.previous_group_id = Some(group_id)
      self.previous_object_id = Some(object_id)
      Ok(writer.finish())
    }
    FetchDataObject(object) => {
      let subgroup_mode = if object.datagram_forwarding {
        0UL
      } else {
        match (self.previous_subgroup_id, object.subgroup_id) {
          (_, Some(0UL)) => 0UL
          (Some(previous), Some(current)) if previous == current => 1UL
          (Some(previous), Some(current)) if previous < 0xffffffffffffffffUL &&
            current == previous + 1UL => 2UL
          (_, Some(_)) => 3UL
          _ => return Err(InvalidFetchObject)
        }
      }
      flags = flags | subgroup_mode
      if object.datagram_forwarding {
        flags = flags | 0x40UL
      }
      let object_delta = match self.previous_object_id {
        None => {
          flags = flags | fetch_object_delta_flag
          object.object_id
        }
        Some(_) if group_changed => {
          flags = flags | fetch_object_delta_flag
          object.object_id
        }
        Some(previous) => {
          if object.object_id <= previous {
            return Err(InvalidFetchObject)
          }
          object.object_id - previous
        }
      }
      if !group_changed && self.previous_object_id is None {
        return Err(InvalidFetchObject)
      }
      if group_changed || self.previous_group_id is None {
        flags = flags | fetch_group_delta_flag
      }
      let include_priority = self.previous_priority is None ||
        Some(object.publisher_priority) != self.previous_priority
      if include_priority {
        flags = flags | 0x10UL
      }
      let has_properties = !object.properties.is_empty()
      if has_properties {
        flags = flags | 0x20UL
      }
      if (flags & fetch_object_delta_flag) == 0UL && object_delta != 1UL {
        flags = flags | fetch_object_delta_flag
      }
      let include_group_delta = group_changed || self.previous_group_id is None
      let include_explicit_subgroup = subgroup_mode == 3UL &&
        !object.datagram_forwarding
      let include_object_delta = (flags & fetch_object_delta_flag) != 0UL
      let mut capacity = vi64_width(flags)
      if include_group_delta {
        capacity += vi64_width(group_delta)
      }
      if include_explicit_subgroup {
        capacity += vi64_width(object.subgroup_id.unwrap())
      }
      if include_object_delta {
        capacity += vi64_width(object_delta)
      }
      if include_priority {
        capacity += 1
      }
      if has_properties {
        capacity += vi64_width(object.properties.length().to_uint64()) +
          object.properties.length()
      }
      capacity += vi64_width(object.payload.length().to_uint64()) +
        object.payload.length()
      let writer = ByteWriter::new(capacity~)
      writer.write_vi64(flags)
      if include_group_delta {
        writer.write_vi64(group_delta)
      }
      if include_explicit_subgroup {
        writer.write_vi64(object.subgroup_id.unwrap())
      }
      if include_object_delta {
        writer.write_vi64(object_delta)
      }
      if include_priority {
        writer.write_byte(object.publisher_priority)
      }
      if has_properties {
        writer.write_vi64(object.properties.length().to_uint64())
        writer.write_bytes(object.properties)
      }
      writer.write_vi64(object.payload.length().to_uint64())
      writer.write_bytes(object.payload)
      self.previous_group_id = Some(group_id)
      self.previous_object_id = Some(object_id)
      if !object.datagram_forwarding {
        self.previous_subgroup_id = object.subgroup_id
      }
      self.previous_priority = Some(object.publisher_priority)
      Ok(writer.finish())
    }
  }
}

///|
pub extend FetchHeader with Debug::{to_repr}

///|
pub extend FetchHeader with Eq::{equal, not_equal}

///|
pub extend FetchGroupOrder with Debug::{to_repr}

///|
pub extend FetchGroupOrder with Eq::{equal, not_equal}

///|
pub extend FetchObject with Debug::{to_repr}

///|
pub extend FetchObject with Eq::{equal, not_equal}

///|
pub extend FetchRangeKind with Debug::{to_repr}

///|
pub extend FetchRangeKind with Eq::{equal, not_equal}

///|
pub extend FetchRangeEnd with Debug::{to_repr}

///|
pub extend FetchRangeEnd with Eq::{equal, not_equal}

///|
pub extend FetchDataFrame with Debug::{to_repr}

///|
pub extend FetchDataFrame with Eq::{equal, not_equal}
