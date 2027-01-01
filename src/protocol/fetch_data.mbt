///|
#warnings("-missing_doc")
#derive(Debug, Eq)
pub(all) struct FetchHeader {
  request_id : UInt64
}

///|
#warnings("-missing_doc")
pub fn encode_fetch_header(header : FetchHeader) -> Bytes {
  let writer = ByteWriter::new(capacity=16)
  writer.write_vi64(data_fetch_header)
  writer.write_vi64(header.request_id)
  writer.finish()
}

///|
#warnings("-missing_doc")
pub fn FetchHeader::encoded_size(self : FetchHeader) -> Int32 {
  let writer = ByteWriter::new_counter()
  writer.write_vi64(data_fetch_header)
  writer.write_vi64(self.request_id)
  writer.length()
}

///|
#warnings("-missing_doc")
pub fn decode_fetch_header(input : Bytes) -> DecodeResult[FetchHeader] {
  decode_fetch_header_view(input)
}

///|
#warnings("-missing_doc")
pub fn decode_fetch_header_view(input : BytesView) -> DecodeResult[FetchHeader] {
  guard read_vi64_view(input, 0, input.length()) is Some((kind, after_kind)) else {
    return Incomplete(vi64_required(input, 0))
  }
  if kind != data_fetch_header {
    return Invalid(
      DecodeError::new(UnexpectedMessageType(kind), FetchHeaderField, 0),
    )
  }
  guard read_vi64_view(input, after_kind, input.length())
    is Some((request_id, end)) else {
    return Incomplete(vi64_required(input, after_kind))
  }
  Complete({ request_id, }, end)
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum FetchGroupOrder {
  Ascending
  Descending
}

///|
/// `subgroup_id` is nil for datagram-forwarded Objects; publisher priority is
/// resolved from stream state.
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
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum FetchRangeKind {
  EndOfNonExistentRange
  EndOfUnknownRange
  EndOfTimedOutRange
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
pub(all) struct FetchRangeEnd {
  group_id : UInt64
  object_id : UInt64
  kind : FetchRangeKind
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum FetchDataFrame {
  FetchDataObject(FetchObject)
  FetchDataRangeEnd(FetchRangeEnd)
}

///|
#warnings("-missing_doc")
pub let fetch_group_delta_flag : UInt64 = fetch_flag_group_delta

///|
#warnings("-missing_doc")
pub let fetch_object_delta_flag : UInt64 = fetch_flag_object_delta

///|
fn fetch_range_end_flags(kind : FetchRangeKind) -> UInt64 {
  let kind_bits = match kind {
    EndOfNonExistentRange => fetch_range_end_non_existent
    EndOfUnknownRange => fetch_range_end_unknown
    EndOfTimedOutRange => fetch_range_end_timed_out
  }
  kind_bits | fetch_flag_group_delta | fetch_flag_object_delta
}

///|
/// Returns the range-end kind encoded in the FETCH frame flags, or `None` when
/// the flags carry no range-end marker.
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
/// Structural header of one FETCH data frame (flags and header fields up to the
/// Properties slice), shared by the frame scanner and the decoder.
priv struct FetchFrameHeader {
  flags : UInt64
  range_kind : FetchRangeKind?
  is_range_end : Bool
  has_group_delta : Bool
  has_object_delta : Bool
  subgroup_mode : UInt64
  datagram_forwarding : Bool
  after_flags : Int32
  group_value : UInt64?
  explicit_subgroup : UInt64?
  object_delta : UInt64?
  priority : Byte?
  properties_start : Int32
  properties_end : Int32
  next : Int32
}

///|
fn parse_fetch_data_frame_header(
  input : BytesView,
) -> DecodeResult[FetchFrameHeader] {
  guard read_vi64_view(input, 0, input.length()) is Some((flags, after_flags)) else {
    return Incomplete(vi64_required(input, 0))
  }
  let range_kind = fetch_range_end_kind(flags)
  if flags > fetch_flag_max_non_range_end && range_kind is None {
    return Invalid(DecodeError::new(InvalidFetchObject, FetchDataFrameField, 0))
  }
  let has_group_delta = (flags & fetch_flag_group_delta) != 0UL
  let has_object_delta = (flags & fetch_flag_object_delta) != 0UL
  let subgroup_mode = flags & fetch_flag_subgroup_mode_mask
  let is_range_end = range_kind is Some(_)
  if is_range_end && (!has_group_delta || !has_object_delta) {
    return Invalid(DecodeError::new(InvalidFetchObject, FetchDataFrameField, 0))
  }
  let datagram_forwarding = (flags & fetch_flag_datagram_forwarding) != 0UL
  let mut next = after_flags
  let group_value = if has_group_delta {
    guard read_vi64_view(input, next, input.length()) is Some((value, end)) else {
      return Incomplete(vi64_required(input, next))
    }
    next = end
    Some(value)
  } else {
    None
  }
  let explicit_subgroup = if !is_range_end &&
    !datagram_forwarding &&
    subgroup_mode == fetch_flag_subgroup_mode_explicit {
    guard read_vi64_view(input, next, input.length()) is Some((value, end)) else {
      return Incomplete(vi64_required(input, next))
    }
    next = end
    Some(value)
  } else {
    None
  }
  let object_delta = if has_object_delta {
    guard read_vi64_view(input, next, input.length()) is Some((value, end)) else {
      return Incomplete(vi64_required(input, next))
    }
    next = end
    Some(value)
  } else {
    None
  }
  let priority = if !is_range_end && (flags & fetch_flag_priority) != 0UL {
    if next >= input.length() {
      return Incomplete(next + 1)
    }
    let value = input[next]
    next += 1
    Some(value)
  } else {
    None
  }
  let mut properties_start = next
  let mut properties_end = next
  if !is_range_end && (flags & fetch_flag_properties) != 0UL {
    guard read_vi64_view(input, next, input.length())
      is Some((length, after_length)) else {
      return Incomplete(vi64_required(input, next))
    }
    if length > (input.length() - after_length).to_uint64() {
      return Incomplete(saturating_frame_end_offset(after_length, length))
    }
    properties_start = after_length
    properties_end = after_length + length.to_int()
    next = properties_end
  }
  Complete(
    {
      flags,
      range_kind,
      is_range_end,
      has_group_delta,
      has_object_delta,
      subgroup_mode,
      datagram_forwarding,
      after_flags,
      group_value,
      explicit_subgroup,
      object_delta,
      priority,
      properties_start,
      properties_end,
      next,
    },
    next,
  )
}

///|
/// Structural payload layout of one FETCH data frame (Payload Length and total
/// frame extent). Range-end markers have no payload.
priv struct FetchFramePayload {
  payload_start : Int32
  payload_length : UInt64
  header_validation_length : Int32
  total_length : Int32
}

///|
fn parse_fetch_data_frame_payload(
  input : BytesView,
  header : FetchFrameHeader,
) -> DecodeResult[FetchFramePayload] {
  if header.is_range_end {
    return Complete(
      {
        payload_start: header.next,
        payload_length: 0UL,
        header_validation_length: header.next,
        total_length: header.next,
      },
      header.next,
    )
  }
  guard read_vi64_view(input, header.next, input.length())
    is Some((payload_length, after_payload_length)) else {
    return Incomplete(vi64_required(input, header.next))
  }
  let total = saturating_frame_end_offset(after_payload_length, payload_length)
  Complete(
    {
      payload_start: after_payload_length,
      payload_length,
      header_validation_length: after_payload_length,
      total_length: total,
    },
    total,
  )
}

///|
/// Each call consumes at most one complete frame; incomplete input leaves all
/// state unchanged so the same bytes can be retried after more data arrives.
/// Decoded frames own their `properties` and `payload` bytes; the input view is
/// only borrowed for the call.
pub struct FetchDataDecoder {
  group_order : FetchGroupOrder
  priv mut previous_group_id : UInt64?
  priv mut previous_object_id : UInt64?
  priv mut previous_subgroup_id : UInt64?
  priv mut previous_priority : Byte?
}

///|
#warnings("-missing_doc")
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
/// Incomplete input does not advance the decoder, so callers can append bytes
/// and retry the same frame.
pub fn FetchDataDecoder::decode_next(
  self : FetchDataDecoder,
  input : Bytes,
  limits~ : CodecLimits = CodecLimits::default(),
) -> DecodeResult[FetchDataFrame] {
  self.decode_next_view(input, limits~)
}

///|
/// Only the frame's properties and payload are copied out.
pub fn FetchDataDecoder::decode_next_view(
  self : FetchDataDecoder,
  input : BytesView,
  limits~ : CodecLimits = CodecLimits::default(),
) -> DecodeResult[FetchDataFrame] {
  self.decode_next_inner(input, None, limits)
}

///|
/// The header must end immediately before the payload.
pub fn FetchDataDecoder::decode_next_with_payload(
  self : FetchDataDecoder,
  header : BytesView,
  payload : Bytes,
  limits~ : CodecLimits = CodecLimits::default(),
) -> DecodeResult[FetchDataFrame] {
  self.decode_next_inner(header, Some(payload), limits)
}

///|
fn FetchDataDecoder::decode_next_inner(
  self : FetchDataDecoder,
  input : BytesView,
  payload_override : Bytes?,
  limits : CodecLimits,
) -> DecodeResult[FetchDataFrame] {
  let header = match parse_fetch_data_frame_header(input) {
    Complete(value, _) => value
    Incomplete(needed) => return Incomplete(needed)
    Invalid(error) => return Invalid(error)
  }
  if self.previous_group_id is None &&
    (!header.has_group_delta || !header.has_object_delta) {
    return Invalid(DecodeError::new(InvalidFetchObject, FetchDataFrameField, 0))
  }
  if self.previous_group_id is None &&
    !header.is_range_end &&
    (
      (
        !header.datagram_forwarding &&
        (
          header.subgroup_mode == fetch_flag_subgroup_mode_prior ||
          header.subgroup_mode == fetch_flag_subgroup_mode_prior_plus_one
        )
      ) ||
      (header.flags & fetch_flag_priority) == 0UL
    ) {
    return Invalid(DecodeError::new(InvalidFetchObject, FetchDataFrameField, 0))
  }
  let properties = if header.properties_end > header.properties_start {
    input[header.properties_start:header.properties_end].to_owned()
  } else {
    b""
  }
  if !properties.is_empty() {
    match validate_object_property_values(properties, limits) {
      Ok(_) => ()
      Err(error) =>
        return Invalid(
          DecodeError::new(
            error.cause(),
            ObjectPropertiesField,
            header.properties_start + error.offset,
          ),
        )
    }
  }
  let group_id = if header.is_range_end {
    header.group_value.unwrap()
  } else {
    match (self.previous_group_id, header.group_value) {
      (None, Some(value)) => value
      (Some(_), None) => self.previous_group_id.unwrap()
      (Some(previous), Some(delta)) =>
        match self.group_order {
          Ascending => {
            if delta >= max_vi64_value - previous {
              return Invalid(
                DecodeError::new(
                  InvalidFetchObject,
                  FetchDataFrameField,
                  header.after_flags,
                ),
              )
            }
            previous + delta + 1UL
          }
          Descending => {
            if delta >= previous {
              return Invalid(
                DecodeError::new(
                  InvalidFetchObject,
                  FetchDataFrameField,
                  header.after_flags,
                ),
              )
            }
            previous - delta - 1UL
          }
        }
      _ =>
        return Invalid(
          DecodeError::new(InvalidFetchObject, FetchDataFrameField, 0),
        )
    }
  }
  let object_id = match (self.previous_object_id, header.object_delta) {
    (None, Some(value)) => value
    (Some(_), Some(delta)) if header.has_group_delta => delta
    (Some(previous), Some(delta)) => {
      if delta > max_vi64_value - previous {
        return Invalid(
          DecodeError::new(
            InvalidFetchObject,
            FetchDataFrameField,
            header.after_flags,
          ),
        )
      }
      previous + delta
    }
    (Some(previous), None) => {
      if previous == max_vi64_value {
        return Invalid(
          DecodeError::new(
            InvalidFetchObject,
            FetchDataFrameField,
            header.after_flags,
          ),
        )
      }
      previous + 1UL
    }
    _ =>
      return Invalid(
        DecodeError::new(InvalidFetchObject, FetchDataFrameField, 0),
      )
  }
  if !header.is_range_end {
    match validate_prior_gap_values(properties, group_id, object_id, limits~) {
      Ok(_) => ()
      Err(error) =>
        return Invalid(
          DecodeError::new(
            error.cause(),
            ObjectPropertiesField,
            header.properties_start + error.offset,
          ),
        )
    }
  }
  if !header.is_range_end &&
    self.previous_group_id == Some(group_id) &&
    self.previous_object_id is Some(previous) &&
    object_id <= previous {
    return Invalid(
      DecodeError::new(
        InvalidFetchObject,
        FetchDataFrameField,
        header.after_flags,
      ),
    )
  }
  if header.is_range_end {
    if payload_override is Some(_) || header.next != input.length() {
      return Invalid(
        DecodeError::new(InvalidFetchObject, FetchDataFrameField, header.next),
      )
    }
    let range = FetchDataRangeEnd({
      group_id,
      object_id,
      kind: header.range_kind.unwrap(),
    })
    self.previous_group_id = Some(group_id)
    self.previous_object_id = Some(object_id)
    return Complete(range, header.next)
  }
  let datagram_forwarding = header.datagram_forwarding
  let subgroup_id = if datagram_forwarding {
    None
  } else if header.subgroup_mode == 0UL {
    Some(0UL)
  } else if header.subgroup_mode == fetch_flag_subgroup_mode_prior {
    self.previous_subgroup_id
  } else if header.subgroup_mode == fetch_flag_subgroup_mode_prior_plus_one {
    match self.previous_subgroup_id {
      Some(previous) if previous < max_vi64_value => Some(previous + 1UL)
      _ => None
    }
  } else {
    header.explicit_subgroup
  }
  if !datagram_forwarding && subgroup_id is None {
    return Invalid(
      DecodeError::new(
        InvalidFetchObject,
        FetchDataFrameField,
        header.after_flags,
      ),
    )
  }
  let publisher_priority = if (header.flags & fetch_flag_priority) != 0UL {
    header.priority
  } else {
    self.previous_priority
  }
  guard publisher_priority is Some(publisher_priority) else {
    return Invalid(
      DecodeError::new(
        InvalidFetchObject,
        FetchDataFrameField,
        header.after_flags,
      ),
    )
  }
  let payload_layout = match parse_fetch_data_frame_payload(input, header) {
    Complete(value, _) => value
    Incomplete(needed) => return Incomplete(needed)
    Invalid(error) => return Invalid(error)
  }
  let payload = match payload_override {
    None => {
      if payload_layout.payload_length >
        (input.length() - payload_layout.payload_start).to_uint64() {
        return Incomplete(
          saturating_frame_end_offset(
            payload_layout.payload_start,
            payload_layout.payload_length,
          ),
        )
      }
      let end = payload_layout.payload_start +
        payload_layout.payload_length.to_int()
      input[payload_layout.payload_start:end].to_owned()
    }
    Some(value) => {
      if payload_layout.payload_length != value.length().to_uint64() ||
        payload_layout.payload_start != input.length() {
        return Invalid(
          DecodeError::new(
            InvalidFetchObject,
            FetchDataFrameField,
            payload_layout.payload_start,
          ),
        )
      }
      value
    }
  }
  let end = payload_layout.payload_start +
    payload_layout.payload_length.to_int()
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
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Unit, DecodeError] {
  let check = FetchDataDecoder::{
    group_order: self.group_order,
    previous_group_id: self.previous_group_id,
    previous_object_id: self.previous_object_id,
    previous_subgroup_id: self.previous_subgroup_id,
    previous_priority: self.previous_priority,
  }
  let mut offset = 0
  while offset < trailing.length() {
    match check.decode_next_view(trailing[offset:], limits~) {
      Incomplete(_) =>
        return Err(
          DecodeError::new(InvalidFetchObject, FetchDataFrameField, offset),
        )
      Invalid(error) => return Err(error)
      Complete(_, consumed) => offset += consumed
    }
  }
  Ok(())
}

///|
#warnings("-missing_doc")
pub struct FetchDataEncoder {
  group_order : FetchGroupOrder
  priv mut previous_group_id : UInt64?
  priv mut previous_object_id : UInt64?
  priv mut previous_subgroup_id : UInt64?
  priv mut previous_priority : Byte?
}

///|
#warnings("-missing_doc")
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
/// Advances the encoder's delta state.
pub fn FetchDataEncoder::encode(
  self : FetchDataEncoder,
  frame : FetchDataFrame,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Bytes, EncodeError] {
  let writer = ByteWriter::new(capacity=64)
  match self.write_frame(writer, frame, limits) {
    Ok(_) => Ok(writer.finish())
    Err(error) => Err(error)
  }
}

///|
/// Size of the next frame without advancing the encoder state.
pub fn FetchDataEncoder::encoded_size(
  self : FetchDataEncoder,
  frame : FetchDataFrame,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Int32, EncodeError] {
  let snapshot = FetchDataEncoder::{
    group_order: self.group_order,
    previous_group_id: self.previous_group_id,
    previous_object_id: self.previous_object_id,
    previous_subgroup_id: self.previous_subgroup_id,
    previous_priority: self.previous_priority,
  }
  let writer = ByteWriter::new_counter()
  match snapshot.write_frame(writer, frame, limits) {
    Ok(_) => Ok(writer.length())
    Err(error) => Err(error)
  }
}

///|
fn FetchDataEncoder::write_frame(
  self : FetchDataEncoder,
  writer : ByteWriter,
  frame : FetchDataFrame,
  limits : CodecLimits,
) -> Result[Unit, EncodeError] {
  match frame {
    FetchDataObject(object) =>
      match validate_object_property_values(object.properties, limits) {
        Err(error) => return Err(EncodeError::from_decode(error))
        Ok(_) => ()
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
  match frame {
    FetchDataObject(object) =>
      match
        validate_prior_gap_values(
          object.properties,
          group_id,
          object_id,
          limits~,
        ) {
        Ok(_) => ()
        Err(error) => return Err(EncodeError::from_decode(error))
      }
    FetchDataRangeEnd(_) => ()
  }
  let group_delta = if is_range_end {
    group_id
  } else {
    match self.previous_group_id {
      None => group_id
      Some(previous) =>
        if self.group_order == Ascending {
          if group_id <= previous {
            if group_id != previous {
              return Err(EncodeError::new(InvalidFetchObject))
            }
            0UL
          } else {
            group_id - previous - 1UL
          }
        } else if group_id >= previous {
          if group_id != previous {
            return Err(EncodeError::new(InvalidFetchObject))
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
    flags = flags | fetch_flag_group_delta
  }
  match frame {
    FetchDataRangeEnd(range) => {
      flags = fetch_range_end_flags(range.kind)
      writer.write_vi64(flags)
      writer.write_vi64(group_delta)
      writer.write_vi64(object_id)
      self.previous_group_id = Some(group_id)
      self.previous_object_id = Some(object_id)
      Ok(())
    }
    FetchDataObject(object) => {
      let subgroup_mode = if object.datagram_forwarding {
        0UL
      } else {
        match (self.previous_subgroup_id, object.subgroup_id) {
          (_, Some(0UL)) => 0UL
          (Some(previous), Some(current)) if previous == current =>
            fetch_flag_subgroup_mode_prior
          (Some(previous), Some(current)) if previous < max_vi64_value &&
            current == previous + 1UL => fetch_flag_subgroup_mode_prior_plus_one
          (_, Some(_)) => fetch_flag_subgroup_mode_explicit
          _ => return Err(EncodeError::new(InvalidFetchObject))
        }
      }
      flags = flags | subgroup_mode
      if object.datagram_forwarding {
        flags = flags | fetch_flag_datagram_forwarding
      }
      let object_delta = match self.previous_object_id {
        None => {
          flags = flags | fetch_flag_object_delta
          object.object_id
        }
        Some(_) if group_changed => {
          flags = flags | fetch_flag_object_delta
          object.object_id
        }
        Some(previous) => {
          if object.object_id <= previous {
            return Err(EncodeError::new(InvalidFetchObject))
          }
          object.object_id - previous
        }
      }
      if !group_changed && self.previous_object_id is None {
        return Err(EncodeError::new(InvalidFetchObject))
      }
      if group_changed || self.previous_group_id is None {
        flags = flags | fetch_flag_group_delta
      }
      let include_priority = self.previous_priority is None ||
        Some(object.publisher_priority) != self.previous_priority
      if include_priority {
        flags = flags | fetch_flag_priority
      }
      let has_properties = !object.properties.is_empty()
      if has_properties {
        flags = flags | fetch_flag_properties
      }
      if (flags & fetch_flag_object_delta) == 0UL && object_delta != 1UL {
        flags = flags | fetch_flag_object_delta
      }
      let include_group_delta = group_changed || self.previous_group_id is None
      let include_explicit_subgroup = subgroup_mode ==
        fetch_flag_subgroup_mode_explicit &&
        !object.datagram_forwarding
      let include_object_delta = (flags & fetch_flag_object_delta) != 0UL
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
      Ok(())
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
