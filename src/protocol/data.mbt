///|
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum SubgroupIdMode {
  Zero
  FirstObject
  Explicit(UInt64)
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum ObjectStatus {
  Normal
  EndOfGroup
  EndOfTrack
}

///|
/// A nil publisher priority means the stream inherits the priority negotiated
/// by the subscription.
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
/// object_id is absolute in memory; the wire format encodes it as an ID or a
/// delta depending on stream position.
#derive(Debug, Eq)
pub(all) struct SubgroupFrame {
  object_id : UInt64
  status : ObjectStatus
  properties : Bytes
  payload : Bytes
}

///|
/// The streaming Object header, including the status that is carried when the
/// declared payload length is zero.
#derive(Debug, Eq)
pub(all) struct SubgroupObjectHeader {
  object_id : UInt64
  status : ObjectStatus
  properties : Bytes
  payload_length : UInt64
}

///|
fn subgroup_header_stream_type(header : SubgroupHeader) -> UInt64 {
  let mode = match header.subgroup_id_mode {
    Zero => subgroup_id_mode_zero
    FirstObject => subgroup_id_mode_first_object
    Explicit(_) => subgroup_id_mode_explicit
  }
  let mut stream_type = stream_type_subgroup_base |
    (mode << subgroup_id_mode_shift)
  if header.has_properties {
    stream_type = stream_type | subgroup_flag_has_properties
  }
  if header.end_of_group {
    stream_type = stream_type | subgroup_flag_end_of_group
  }
  if header.publisher_priority is None {
    stream_type = stream_type | subgroup_flag_default_priority
  }
  if header.first_object {
    stream_type = stream_type | subgroup_flag_first_object
  }
  stream_type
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
#warnings("-missing_doc")
pub fn encode_subgroup_header(header : SubgroupHeader) -> Bytes {
  let writer = ByteWriter::new(capacity=header.encoded_size())
  write_subgroup_header(writer, header)
  writer.finish()
}

///|
#warnings("-missing_doc")
pub fn SubgroupHeader::encoded_size(self : SubgroupHeader) -> Int32 {
  let writer = ByteWriter::new_counter()
  write_subgroup_header(writer, self)
  writer.length()
}

///|
/// `Incomplete` carries the minimum total input length needed. The returned
/// header owns no bytes from `input`.
#warnings("-missing_doc")
pub fn decode_subgroup_header_view(
  input : BytesView,
) -> DecodeResult[SubgroupHeader] {
  guard read_vi64_view(input, 0, input.length())
    is Some((stream_type, first_next)) else {
    return Incomplete(vi64_required(input, 0))
  }
  let subgroup_id_mode = (stream_type & subgroup_id_mode_mask) >>
    subgroup_id_mode_shift
  if stream_type > subgroup_stream_type_max ||
    (stream_type & stream_type_subgroup_base) == 0UL ||
    subgroup_id_mode == subgroup_id_mode_invalid {
    return Invalid(DecodeError::new(InvalidSubgroup, SubgroupHeaderField, 0))
  }
  guard read_vi64_view(input, first_next, input.length())
    is Some((track_alias, after_alias)) else {
    return Incomplete(vi64_required(input, first_next))
  }
  guard read_vi64_view(input, after_alias, input.length())
    is Some((group_id, after_group)) else {
    return Incomplete(vi64_required(input, after_alias))
  }
  let mut next = after_group
  let subgroup_id_mode = if subgroup_id_mode == subgroup_id_mode_zero {
    Zero
  } else if subgroup_id_mode == subgroup_id_mode_first_object {
    FirstObject
  } else {
    guard read_vi64_view(input, next, input.length())
      is Some((subgroup_id, after_subgroup_id)) else {
      return Incomplete(vi64_required(input, next))
    }
    next = after_subgroup_id
    Explicit(subgroup_id)
  }
  let publisher_priority = if (stream_type & subgroup_flag_default_priority) !=
    0UL {
    None
  } else {
    if next >= input.length() {
      return Incomplete(next + 1)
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
      end_of_group: (stream_type & subgroup_flag_end_of_group) != 0UL,
      first_object: (stream_type & subgroup_flag_first_object) != 0UL,
      has_properties: (stream_type & subgroup_flag_has_properties) != 0UL,
    },
    next,
  )
}

///|
#warnings("-missing_doc")
pub fn decode_subgroup_header(input : Bytes) -> DecodeResult[SubgroupHeader] {
  decode_subgroup_header_view(input)
}

///|
priv struct SubgroupFrameHeader {
  object_id_delta : UInt64
  after_delta : Int32
  properties_start : Int32
  properties_end : Int32
  next : Int32
}

///|
fn parse_subgroup_frame_header(
  input : BytesView,
  has_properties : Bool,
) -> DecodeResult[SubgroupFrameHeader] {
  guard read_vi64_view(input, 0, input.length()) is Some((delta, after_delta)) else {
    return Incomplete(vi64_required(input, 0))
  }
  let mut next = after_delta
  let mut properties_start = next
  let mut properties_end = next
  if has_properties {
    guard read_vi64_view(input, next, input.length())
      is Some((length, after_length)) else {
      return Incomplete(vi64_required(input, next))
    }
    if length > (input.length() - after_length).to_uint64() {
      return Incomplete(saturating_frame_end_offset(after_length, length))
    }
    properties_start = after_length
    properties_end = properties_start + length.to_int()
    next = properties_end
  }
  Complete(
    {
      object_id_delta: delta,
      after_delta,
      properties_start,
      properties_end,
      next,
    },
    next,
  )
}

///|
priv struct SubgroupFramePayload {
  payload_length : UInt64
  payload_start : Int32
  status_value : UInt64?
  header_validation_length : Int32
  total_length : Int32
}

///|
fn parse_subgroup_frame_payload(
  input : BytesView,
  header : SubgroupFrameHeader,
) -> DecodeResult[SubgroupFramePayload] {
  guard read_vi64_view(input, header.next, input.length())
    is Some((payload_length, after_payload_length)) else {
    return Incomplete(vi64_required(input, header.next))
  }
  if payload_length == 0UL {
    guard read_vi64_view(input, after_payload_length, input.length())
      is Some((status_value, after_status)) else {
      return Incomplete(vi64_required(input, after_payload_length))
    }
    if status_value != object_status_normal &&
      status_value != object_status_end_of_group &&
      status_value != object_status_end_of_track {
      return Invalid(
        DecodeError::new(InvalidSubgroup, SubgroupFrameField, after_status),
      )
    }
    if status_value != object_status_normal &&
      header.properties_end > header.properties_start {
      return Invalid(
        DecodeError::new(
          InvalidSubgroup,
          SubgroupFrameField,
          header.after_delta,
        ),
      )
    }
    Complete(
      {
        payload_length,
        payload_start: after_status,
        status_value: Some(status_value),
        header_validation_length: after_status,
        total_length: after_status,
      },
      after_status,
    )
  } else {
    let total = saturating_frame_end_offset(
      after_payload_length, payload_length,
    )
    Complete(
      {
        payload_length,
        payload_start: after_payload_length,
        status_value: None,
        header_validation_length: after_payload_length,
        total_length: total,
      },
      total,
    )
  }
}

///|
/// Decoded frames own their `properties` and `payload` bytes; the input view is
/// only borrowed for the call.
#warnings("-missing_doc")
pub struct SubgroupDecoder {
  header : SubgroupHeader
  priv mut previous_object_id : UInt64?
  priv mut resolved_subgroup_id : UInt64?
}

///|
#warnings("-missing_doc")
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
/// Incomplete input does not advance the decoder, so callers can append bytes
/// and retry the same frame.
pub fn SubgroupDecoder::decode_next(
  self : SubgroupDecoder,
  input : Bytes,
  limits~ : CodecLimits = CodecLimits::default(),
) -> DecodeResult[SubgroupFrame] {
  self.decode_next_view(input, limits~)
}

///|
/// Only the frame's properties and payload are copied out.
pub fn SubgroupDecoder::decode_next_view(
  self : SubgroupDecoder,
  input : BytesView,
  limits~ : CodecLimits = CodecLimits::default(),
) -> DecodeResult[SubgroupFrame] {
  self.decode_next_inner(input, None, limits)
}

///|
/// The header must end immediately before the payload, or include the status
/// varint for zero-length payloads.
pub fn SubgroupDecoder::decode_next_with_payload(
  self : SubgroupDecoder,
  header : BytesView,
  payload : Bytes,
  limits~ : CodecLimits = CodecLimits::default(),
) -> DecodeResult[SubgroupFrame] {
  self.decode_next_inner(header, Some(payload), limits)
}

///|
fn SubgroupDecoder::decode_next_inner(
  self : SubgroupDecoder,
  input : BytesView,
  payload_override : Bytes?,
  limits : CodecLimits,
) -> DecodeResult[SubgroupFrame] {
  let header = match
    parse_subgroup_frame_header(input, self.header.has_properties) {
    Complete(value, _) => value
    Incomplete(needed) => return Incomplete(needed)
    Invalid(error) => return Invalid(error)
  }
  let object_id = match self.previous_object_id {
    None => header.object_id_delta
    Some(previous) => {
      let max = max_vi64_value
      if previous == max || header.object_id_delta > max - previous - 1UL {
        return Invalid(DecodeError::new(InvalidSubgroup, SubgroupFrameField, 0))
      }
      previous + header.object_id_delta + 1UL
    }
  }
  let properties = if self.header.has_properties {
    let value = input[header.properties_start:header.properties_end].to_owned()
    match
      validate_object_property_values_only(
        value,
        self.header.group_id,
        object_id,
        limits,
      ) {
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
    value
  } else {
    b""
  }
  let payload_layout = match parse_subgroup_frame_payload(input, header) {
    Complete(value, _) => value
    Incomplete(needed) => return Incomplete(needed)
    Invalid(error) => return Invalid(error)
  }
  let status = match payload_layout.status_value {
    None => Normal
    Some(value) =>
      if value == object_status_normal {
        Normal
      } else if value == object_status_end_of_group {
        EndOfGroup
      } else {
        EndOfTrack
      }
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
            InvalidSubgroup,
            SubgroupFrameField,
            payload_layout.payload_start,
          ),
        )
      }
      value
    }
  }
  let end = payload_layout.payload_start +
    payload_layout.payload_length.to_int()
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
    Normal => object_status_normal
    EndOfGroup => object_status_end_of_group
    EndOfTrack => object_status_end_of_track
  }
}

///|
fn object_header_delta(
  header : SubgroupHeader,
  previous_object_id : UInt64?,
  object_header : SubgroupObjectHeader,
  limits : CodecLimits,
) -> Result[UInt64, EncodeError] {
  if !header.has_properties && !object_header.properties.is_empty() {
    return Err(EncodeError::new(InvalidSubgroup))
  }
  match
    validate_object_property_values_only(
      object_header.properties,
      header.group_id,
      object_header.object_id,
      limits,
    ) {
    Err(error) => return Err(EncodeError::from_decode(error))
    Ok(_) => ()
  }
  if object_header.status != Normal &&
    (
      object_header.payload_length != 0UL ||
      !object_header.properties.is_empty()
    ) {
    return Err(EncodeError::new(InvalidSubgroup))
  }
  match previous_object_id {
    None => Ok(object_header.object_id)
    Some(previous) => {
      if object_header.object_id <= previous {
        return Err(EncodeError::new(InvalidSubgroup))
      }
      Ok(object_header.object_id - previous - 1UL)
    }
  }
}

///|
fn subgroup_frame_delta(
  header : SubgroupHeader,
  previous_object_id : UInt64?,
  frame : SubgroupFrame,
  limits : CodecLimits,
) -> Result[UInt64, EncodeError] {
  let object_header = SubgroupObjectHeader::{
    object_id: frame.object_id,
    status: frame.status,
    properties: frame.properties,
    payload_length: frame.payload.length().to_uint64(),
  }
  object_header_delta(header, previous_object_id, object_header, limits)
}

///|
fn write_subgroup_object_header(
  writer : ByteWriter,
  header : SubgroupHeader,
  delta : UInt64,
  object_header : SubgroupObjectHeader,
) -> Unit {
  writer.write_vi64(delta)
  if header.has_properties {
    writer.write_vi64(object_header.properties.length().to_uint64())
    writer.write_bytes(object_header.properties)
  }
  writer.write_vi64(object_header.payload_length)
  if object_header.payload_length == 0UL {
    writer.write_vi64(subgroup_frame_status_value(object_header.status))
  }
}

///|
fn write_subgroup_frame_with_delta(
  writer : ByteWriter,
  header : SubgroupHeader,
  delta : UInt64,
  frame : SubgroupFrame,
) -> Unit {
  let object_header = SubgroupObjectHeader::{
    object_id: frame.object_id,
    status: frame.status,
    properties: frame.properties,
    payload_length: frame.payload.length().to_uint64(),
  }
  write_subgroup_object_header(writer, header, delta, object_header)
  writer.write_bytes(frame.payload)
}

///|
fn subgroup_object_header_encoded_size(
  header : SubgroupHeader,
  delta : UInt64,
  object_header : SubgroupObjectHeader,
) -> Int32 {
  let writer = ByteWriter::new_counter()
  write_subgroup_object_header(writer, header, delta, object_header)
  writer.length()
}

///|
fn subgroup_frame_header_encoded_size(
  header : SubgroupHeader,
  delta : UInt64,
  frame : SubgroupFrame,
) -> Int32 {
  let object_header = SubgroupObjectHeader::{
    object_id: frame.object_id,
    status: frame.status,
    properties: frame.properties,
    payload_length: frame.payload.length().to_uint64(),
  }
  subgroup_object_header_encoded_size(header, delta, object_header)
}

///|
#warnings("-missing_doc")
pub struct SubgroupEncoder {
  header : SubgroupHeader
  priv mut previous_object_id : UInt64?
}

///|
#warnings("-missing_doc")
pub fn SubgroupEncoder::new(header : SubgroupHeader) -> SubgroupEncoder {
  { header, previous_object_id: None, }
}

///|
/// The previous Object ID encoded on this stream, or nil before the first.
pub fn SubgroupEncoder::previous_object_id(self : SubgroupEncoder) -> UInt64? {
  self.previous_object_id
}

///|
#warnings("-missing_doc")
pub fn SubgroupEncoder::encode(
  self : SubgroupEncoder,
  frame : SubgroupFrame,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Bytes, EncodeError] {
  let delta = match
    subgroup_frame_delta(self.header, self.previous_object_id, frame, limits) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  let capacity = subgroup_frame_header_encoded_size(self.header, delta, frame) +
    frame.payload.length()
  let writer = ByteWriter::new(capacity~)
  write_subgroup_frame_with_delta(writer, self.header, delta, frame)
  self.previous_object_id = Some(frame.object_id)
  Ok(writer.finish())
}

///|
/// The caller must append exactly `payload_length` bytes before encoding another
/// Object.
pub fn SubgroupEncoder::encode_object_header(
  self : SubgroupEncoder,
  object_header : SubgroupObjectHeader,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Bytes, EncodeError] {
  let delta = match
    object_header_delta(
      self.header,
      self.previous_object_id,
      object_header,
      limits,
    ) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  let capacity = subgroup_object_header_encoded_size(
    self.header,
    delta,
    object_header,
  )
  let writer = ByteWriter::new(capacity~)
  write_subgroup_object_header(writer, self.header, delta, object_header)
  self.previous_object_id = Some(object_header.object_id)
  Ok(writer.finish())
}

///|
/// Size of the next frame without advancing the encoder state.
pub fn SubgroupEncoder::encoded_size(
  self : SubgroupEncoder,
  frame : SubgroupFrame,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Int32, EncodeError] {
  let delta = match
    subgroup_frame_delta(self.header, self.previous_object_id, frame, limits) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  let writer = ByteWriter::new_counter()
  write_subgroup_frame_with_delta(writer, self.header, delta, frame)
  Ok(writer.length())
}

///|
/// Object IDs are absolute in memory and encoded as Draft 22 deltas on the
/// wire.
pub fn encode_subgroup_frame(
  header : SubgroupHeader,
  previous_object_id : UInt64?,
  frame : SubgroupFrame,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Bytes, EncodeError] {
  let delta = match
    subgroup_frame_delta(header, previous_object_id, frame, limits) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  let capacity = subgroup_frame_header_encoded_size(header, delta, frame) +
    frame.payload.length()
  let writer = ByteWriter::new(capacity~)
  write_subgroup_frame_with_delta(writer, header, delta, frame)
  Ok(writer.finish())
}

///|
#warnings("-missing_doc")
pub fn subgroup_frame_encoded_size(
  header : SubgroupHeader,
  previous_object_id : UInt64?,
  frame : SubgroupFrame,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Int32, EncodeError] {
  let delta = match
    subgroup_frame_delta(header, previous_object_id, frame, limits) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  let writer = ByteWriter::new_counter()
  write_subgroup_frame_with_delta(writer, header, delta, frame)
  Ok(writer.length())
}

///|
/// The caller must append exactly `payload_length` bytes before another frame.
pub fn encode_subgroup_object_header(
  header : SubgroupHeader,
  previous_object_id : UInt64?,
  object_header : SubgroupObjectHeader,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Bytes, EncodeError] {
  let delta = match
    object_header_delta(header, previous_object_id, object_header, limits) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  let capacity = subgroup_object_header_encoded_size(
    header, delta, object_header,
  )
  let writer = ByteWriter::new(capacity~)
  write_subgroup_object_header(writer, header, delta, object_header)
  Ok(writer.finish())
}

///|
/// Object IDs are absolute in `frames` and encoded as Draft 22 deltas on the
/// wire.
pub fn encode_subgroup_stream(
  header : SubgroupHeader,
  frames : Array[SubgroupFrame],
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Bytes, EncodeError] {
  let counter = ByteWriter::new_counter()
  write_subgroup_header(counter, header)
  let deltas : Array[UInt64] = []
  let mut previous_object_id : UInt64? = None
  for frame in frames {
    let delta = match
      subgroup_frame_delta(header, previous_object_id, frame, limits) {
      Ok(value) => value
      Err(error) => return Err(error)
    }
    deltas.push(delta)
    write_subgroup_frame_with_delta(counter, header, delta, frame)
    previous_object_id = Some(frame.object_id)
  }
  let writer = ByteWriter::new(capacity=counter.length())
  write_subgroup_header(writer, header)
  for index in 0..<frames.length() {
    write_subgroup_frame_with_delta(
      writer,
      header,
      deltas[index],
      frames[index],
    )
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

///|
pub extend SubgroupObjectHeader with Debug::{to_repr}

///|
pub extend SubgroupObjectHeader with Eq::{equal, not_equal}
