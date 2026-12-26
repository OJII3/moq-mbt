///|
/// How the Subgroup ID is represented by a Subgroup stream header.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum SubgroupIdMode {
  Zero
  FirstObject
  Explicit(UInt64)
}

///|
/// Status values defined by Draft 22 for subscription Objects.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum ObjectStatus {
  Normal
  EndOfGroup
  EndOfTrack
}

///|
/// The decoded Subgroup stream header. A nil publisher priority means the
/// stream inherits the priority negotiated by the subscription.
#derive(Debug, Eq)
pub(all) struct SubgroupHeader {
  track_alias : UInt64
  group_id : UInt64
  subgroup_id_mode : SubgroupIdMode
  publisher_priority : Byte?
  end_of_group : Bool
  first_object : Bool
  has_properties : Bool
}

///|
/// One Object frame on a Subgroup stream. object_id is absolute in memory;
/// the wire format encodes it as an ID or a delta depending on stream position.
#derive(Debug, Eq)
pub(all) struct SubgroupFrame {
  object_id : UInt64
  status : ObjectStatus
  properties : Bytes
  payload : Bytes
}

///|
fn subgroup_header_stream_type(header : SubgroupHeader) -> UInt64 {
  let mode = match header.subgroup_id_mode {
    Zero => 0UL
    FirstObject => 1UL
    Explicit(_) => 2UL
  }
  let mut stream_type = 0x10UL | (mode << 1)
  if header.has_properties {
    stream_type = stream_type | 0x01UL
  }
  if header.end_of_group {
    stream_type = stream_type | 0x08UL
  }
  if header.publisher_priority is None {
    stream_type = stream_type | 0x20UL
  }
  if header.first_object {
    stream_type = stream_type | 0x40UL
  }
  stream_type
}

///|
fn subgroup_header_wire_length(header : SubgroupHeader) -> Int32 {
  let mut length = vi64_width(subgroup_header_stream_type(header)) +
    vi64_width(header.track_alias) +
    vi64_width(header.group_id)
  match header.subgroup_id_mode {
    Explicit(subgroup_id) => length += vi64_width(subgroup_id)
    _ => ()
  }
  if header.publisher_priority is Some(_) {
    length += 1
  }
  length
}

///|
fn write_subgroup_header(writer : ByteWriter, header : SubgroupHeader) -> Unit {
  writer.write_vi64(subgroup_header_stream_type(header))
  writer.write_vi64(header.track_alias)
  writer.write_vi64(header.group_id)
  match header.subgroup_id_mode {
    Explicit(subgroup_id) => writer.write_vi64(subgroup_id)
    _ => ()
  }
  if header.publisher_priority is Some(priority) {
    writer.write_byte(priority)
  }
}

///|
/// Encode a Subgroup stream header according to Draft 22.
pub fn encode_subgroup_header(header : SubgroupHeader) -> Bytes {
  let writer = ByteWriter::new(capacity=subgroup_header_wire_length(header))
  write_subgroup_header(writer, header)
  writer.finish()
}

///|
/// Read one variable-length integer from a byte view without materializing
/// the input.
fn read_vi64_view(
  input : BytesView,
  offset : Int32,
  end : Int32,
) -> (UInt64, Int32)? {
  if offset >= end {
    return None
  }
  let first = input[offset].to_int()
  let width = @vi64.decoded_width(first)
  if end - offset < width {
    return None
  }
  let mut value = (first & (0xff >> width)).to_uint64()
  for i = 1; i < width; i = i + 1 {
    value = (value << 8) | input[offset + i].to_uint64()
  }
  Some((value, offset + width))
}

///|
/// Read a length-prefixed byte field from a view, copying only that field.
fn read_bytes_view(
  input : BytesView,
  offset : Int32,
  end : Int32,
) -> (Bytes, Int32)? {
  guard read_vi64_view(input, offset, end) is Some((length, next)) else {
    return None
  }
  if length > (end - next).to_uint64() {
    return None
  }
  let value_end = next + length.to_int()
  Some((input[next:value_end].to_owned(), value_end))
}

///|
/// Decode a Subgroup stream header from a view and report the number of
/// consumed bytes.
pub fn decode_subgroup_header_view(
  input : BytesView,
) -> DecodeResult[SubgroupHeader] {
  guard read_vi64_view(input, 0, input.length())
    is Some((stream_type, first_next)) else {
    return Incomplete
  }
  let subgroup_id_mode = (stream_type & 0x06UL) >> 1
  if stream_type > 0x7fUL ||
    (stream_type & 0x10UL) == 0UL ||
    subgroup_id_mode == 3UL {
    return Invalid(InvalidSubgroup)
  }
  guard read_vi64_view(input, first_next, input.length())
    is Some((track_alias, after_alias)) else {
    return Incomplete
  }
  guard read_vi64_view(input, after_alias, input.length())
    is Some((group_id, after_group)) else {
    return Incomplete
  }
  let mut next = after_group
  let subgroup_id_mode = match subgroup_id_mode {
    0UL => Zero
    1UL => FirstObject
    _ => {
      guard read_vi64_view(input, next, input.length())
        is Some((subgroup_id, after_subgroup_id)) else {
        return Incomplete
      }
      next = after_subgroup_id
      Explicit(subgroup_id)
    }
  }
  let publisher_priority = if (stream_type & 0x20UL) != 0UL {
    None
  } else {
    if next >= input.length() {
      return Incomplete
    }
    let priority = input[next]
    next += 1
    Some(priority)
  }
  Complete(
    {
      track_alias,
      group_id,
      subgroup_id_mode,
      publisher_priority,
      end_of_group: (stream_type & 0x08UL) != 0UL,
      first_object: (stream_type & 0x40UL) != 0UL,
      has_properties: (stream_type & 0x01UL) != 0UL,
    },
    next,
  )
}

///|
/// Decode a Subgroup stream header and report the number of consumed bytes.
pub fn decode_subgroup_header(input : Bytes) -> DecodeResult[SubgroupHeader] {
  decode_subgroup_header_view(input.exact_view())
}

///|
/// Stateful decoder for the Object frames following one Subgroup header.
pub struct SubgroupDecoder {
  header : SubgroupHeader
  priv mut previous_object_id : UInt64?
  priv mut resolved_subgroup_id : UInt64?
}

///|
/// Create a decoder for the Object frames that follow `header`.
pub fn SubgroupDecoder::new(header : SubgroupHeader) -> SubgroupDecoder {
  let resolved_subgroup_id = match header.subgroup_id_mode {
    Zero => Some(0UL)
    Explicit(subgroup_id) => Some(subgroup_id)
    FirstObject => None
  }
  { header, previous_object_id: None, resolved_subgroup_id, }
}

///|
/// Return the subgroup ID once it can be determined from the header and first
/// Object. It is nil until the first Object for FirstObject mode.
pub fn SubgroupDecoder::subgroup_id(self : SubgroupDecoder) -> UInt64? {
  self.resolved_subgroup_id
}

///|
/// Decode the next complete Object frame. Incomplete input does not advance
/// the decoder, so callers can append bytes and retry the same frame.
pub fn SubgroupDecoder::decode_next(
  self : SubgroupDecoder,
  input : Bytes,
) -> DecodeResult[SubgroupFrame] {
  self.decode_next_view(input.exact_view())
}

///|
/// Decode the next complete Object frame from a byte view. Only the frame's
/// properties and payload are copied out.
pub fn SubgroupDecoder::decode_next_view(
  self : SubgroupDecoder,
  input : BytesView,
) -> DecodeResult[SubgroupFrame] {
  self.decode_next_inner(input, None)
}

///|
/// Decode the next Object frame from its header view and an already-owned
/// payload. The header must end immediately before the payload, or include
/// the status varint for zero-length payloads.
pub fn SubgroupDecoder::decode_next_with_payload(
  self : SubgroupDecoder,
  header : BytesView,
  payload : Bytes,
) -> DecodeResult[SubgroupFrame] {
  self.decode_next_inner(header, Some(payload))
}

///|
fn SubgroupDecoder::decode_next_inner(
  self : SubgroupDecoder,
  input : BytesView,
  payload_override : Bytes?,
) -> DecodeResult[SubgroupFrame] {
  guard read_vi64_view(input, 0, input.length())
    is Some((object_id_delta, after_delta)) else {
    return Incomplete
  }
  let object_id = match self.previous_object_id {
    None => object_id_delta
    Some(previous) => {
      let max = 0xffffffffffffffffUL
      if previous == max || object_id_delta > max - previous - 1UL {
        return Invalid(InvalidSubgroup)
      }
      previous + object_id_delta + 1UL
    }
  }
  let mut next = after_delta
  let properties = if self.header.has_properties {
    guard read_vi64_view(input, next, input.length())
      is Some((properties_length, after_properties_length)) else {
      return Incomplete
    }
    if properties_length >
      (input.length() - after_properties_length).to_uint64() {
      return Incomplete
    }
    let properties_end = after_properties_length + properties_length.to_int()
    let value = input[after_properties_length:properties_end].to_owned()
    next = properties_end
    value
  } else {
    b""
  }
  guard read_vi64_view(input, next, input.length())
    is Some((payload_length, after_payload_length)) else {
    return Incomplete
  }
  next = after_payload_length
  let status = if payload_length == 0UL {
    guard read_vi64_view(input, next, input.length())
      is Some((status_value, after_status)) else {
      return Incomplete
    }
    next = after_status
    match status_value {
      0UL => Normal
      3UL => EndOfGroup
      4UL => EndOfTrack
      _ => return Invalid(InvalidSubgroup)
    }
  } else {
    Normal
  }
  if status != Normal && !properties.is_empty() {
    return Invalid(InvalidSubgroup)
  }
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
        return Invalid(InvalidSubgroup)
      }
      value
    }
  }
  let end = next + payload_length.to_int()
  let frame = SubgroupFrame::{ object_id, status, properties, payload, }
  self.previous_object_id = Some(object_id)
  if self.resolved_subgroup_id is None {
    self.resolved_subgroup_id = Some(object_id)
  }
  Complete(frame, end)
}

///|
fn subgroup_frame_status_value(status : ObjectStatus) -> UInt64 {
  match status {
    Normal => 0UL
    EndOfGroup => 3UL
    EndOfTrack => 4UL
  }
}

///|
fn subgroup_frame_delta(
  header : SubgroupHeader,
  previous_object_id : UInt64?,
  frame : SubgroupFrame,
) -> Result[UInt64, CodecError] {
  if !header.has_properties && !frame.properties.is_empty() {
    return Err(InvalidSubgroup)
  }
  if frame.status != Normal &&
    (!frame.payload.is_empty() || !frame.properties.is_empty()) {
    return Err(InvalidSubgroup)
  }
  match previous_object_id {
    None => Ok(frame.object_id)
    Some(previous) => {
      if frame.object_id <= previous {
        return Err(InvalidSubgroup)
      }
      Ok(frame.object_id - previous - 1UL)
    }
  }
}

///|
fn subgroup_frame_wire_length(
  header : SubgroupHeader,
  frame : SubgroupFrame,
  delta : UInt64,
) -> Int32 {
  let mut length = vi64_width(delta)
  if header.has_properties {
    let properties_length = frame.properties.length()
    length += vi64_width(properties_length.to_uint64()) + properties_length
  }
  let payload_length = frame.payload.length()
  length += vi64_width(payload_length.to_uint64())
  if payload_length == 0 {
    length += vi64_width(subgroup_frame_status_value(frame.status))
  }
  length + payload_length
}

///|
fn write_subgroup_frame_with_delta(
  writer : ByteWriter,
  header : SubgroupHeader,
  delta : UInt64,
  frame : SubgroupFrame,
) -> Unit {
  writer.write_vi64(delta)
  if header.has_properties {
    writer.write_vi64(frame.properties.length().to_uint64())
    writer.write_bytes(frame.properties)
  }
  writer.write_vi64(frame.payload.length().to_uint64())
  if frame.payload.is_empty() {
    writer.write_vi64(subgroup_frame_status_value(frame.status))
  }
  writer.write_bytes(frame.payload)
}

///|
/// Encode one Object frame after a Subgroup header. Object IDs are absolute in
/// memory and encoded as Draft 22 deltas on the wire.
pub fn encode_subgroup_frame(
  header : SubgroupHeader,
  previous_object_id : UInt64?,
  frame : SubgroupFrame,
) -> Result[Bytes, CodecError] {
  let delta = match subgroup_frame_delta(header, previous_object_id, frame) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  let writer = ByteWriter::new(
    capacity=subgroup_frame_wire_length(header, frame, delta),
  )
  write_subgroup_frame_with_delta(writer, header, delta, frame)
  Ok(writer.finish())
}

///|
/// Encode the header of a normal Object whose payload is written separately.
/// The caller must append exactly `payload_length` bytes before another frame.
pub fn encode_subgroup_object_header(
  header : SubgroupHeader,
  previous_object_id : UInt64?,
  object_id : UInt64,
  properties : Bytes,
  payload_length : UInt64,
) -> Result[Bytes, CodecError] {
  if !header.has_properties && !properties.is_empty() {
    return Err(InvalidSubgroup)
  }
  let delta = match previous_object_id {
    None => object_id
    Some(previous) => {
      if object_id <= previous {
        return Err(InvalidSubgroup)
      }
      object_id - previous - 1UL
    }
  }
  let mut capacity = vi64_width(delta)
  if header.has_properties {
    capacity += vi64_width(properties.length().to_uint64()) +
      properties.length()
  }
  capacity += vi64_width(payload_length)
  if payload_length == 0UL {
    capacity += vi64_width(0UL)
  }
  let writer = ByteWriter::new(capacity~)
  writer.write_vi64(delta)
  if header.has_properties {
    writer.write_vi64(properties.length().to_uint64())
    writer.write_bytes(properties)
  }
  writer.write_vi64(payload_length)
  if payload_length == 0UL {
    writer.write_vi64(0UL)
  }
  Ok(writer.finish())
}

///|
/// Encode one or more Objects with a Subgroup header. Object IDs are absolute
/// in `frames` and encoded as Draft 22 deltas on the wire.
pub fn encode_subgroup_stream(
  header : SubgroupHeader,
  frames : Array[SubgroupFrame],
) -> Result[Bytes, CodecError] {
  let mut capacity = subgroup_header_wire_length(header)
  let mut previous_object_id : UInt64? = None
  for frame in frames {
    let delta = match subgroup_frame_delta(header, previous_object_id, frame) {
      Ok(value) => value
      Err(error) => return Err(error)
    }
    capacity += subgroup_frame_wire_length(header, frame, delta)
    previous_object_id = Some(frame.object_id)
  }
  let writer = ByteWriter::new(capacity~)
  write_subgroup_header(writer, header)
  previous_object_id = None
  for frame in frames {
    let delta = match previous_object_id {
      None => frame.object_id
      Some(previous) => frame.object_id - previous - 1UL
    }
    write_subgroup_frame_with_delta(writer, header, delta, frame)
    previous_object_id = Some(frame.object_id)
  }
  Ok(writer.finish())
}

///|
pub extend SubgroupIdMode with Debug::{to_repr}

///|
pub extend SubgroupIdMode with Eq::{equal, not_equal}

///|
pub extend ObjectStatus with Debug::{to_repr}

///|
pub extend ObjectStatus with Eq::{equal, not_equal}

///|
pub extend SubgroupHeader with Debug::{to_repr}

///|
pub extend SubgroupHeader with Eq::{equal, not_equal}

///|
pub extend SubgroupFrame with Debug::{to_repr}

///|
pub extend SubgroupFrame with Eq::{equal, not_equal}
