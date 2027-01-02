///|
/// Draft 22 codecs, using vi64 rather than QUIC's 62-bit varint.
///
/// Unknown-extension policy by namespace (Draft 22):
/// - Control message types: rejected with `UnsupportedControlMessage`
///   (§9: an endpoint that receives an unknown message type MUST close the
///   session).
/// - Message Parameter types: rejected with `UnsupportedParameter` (§9.20: an
///   endpoint that receives an unknown Message Parameter MUST close the session
///   with PROTOCOL_VIOLATION; parameters have no length prefix to skip).
/// - SETUP options: unknown options are ignored and retained generically as
///   `SetupOption { kind, value }` in `Setup.options` (§9.1: receivers MUST
///   ignore unrecognized Setup Options and MUST allow duplicates of unknown
///   ones).
/// - Track and Object Properties: unknown properties are ignored and retained
///   in the raw `properties` bytes, which re-encode unchanged (§8.4, §10).
///   Unknown Mandatory Track Properties are still rejected (§3.7).
/// - Stream and datagram types: rejected with `InvalidSubgroup` /
///   `InvalidDatagram` (§6.4.1, §11.2).
///
/// Decoders borrow their input only for the duration of the call; decoded
/// messages and frames always own their variable-length `properties` and
/// `payload` bytes.
#derive(Debug, Eq)
pub(all) enum CodecError {
  UnexpectedMessageType(UInt64)
  MalformedOptions
  OptionTypeOverflow
  DuplicateOption(UInt64)
  DuplicateParameter(UInt64)
  InvalidOptionValue(UInt64)
  OptionsOutOfOrder
  ParametersOutOfOrder
  MessageTooLarge
  MalformedControlMessage
  UnsupportedControlMessage(UInt64)
  UnsupportedParameter(UInt64)
  InvalidParameterScope(UInt64)
  InvalidParameterValue(UInt64)
  InvalidRequestOkProperties
  InvalidFetchRange
  InvalidEndOfTrack
  InvalidTrackProperties
  InvalidGoAwayUri
  InvalidTrackName
  InvalidSubgroup
  InvalidFetchObject
  InvalidDatagram
  InvalidAuthTokenStructure
  NestedImmutableProperties
  DuplicateImmutableProperties
  MalformedPriorGroupIdGap
  MalformedPriorObjectIdGap
  InvalidTrackPropertyValue
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
pub(all) enum CodecErrorClass {
  Malformed
  UnsupportedControlMessage
  UnsupportedParameter
  ParameterScope
  InvalidValue
  Ordering
  TooLarge
}

///|
#warnings("-missing_doc")
pub fn CodecError::classification(self : CodecError) -> CodecErrorClass {
  match self {
    UnsupportedControlMessage(_) => UnsupportedControlMessage
    UnsupportedParameter(_) => UnsupportedParameter
    InvalidParameterScope(_) => ParameterScope
    InvalidOptionValue(_)
    | InvalidParameterValue(_)
    | InvalidRequestOkProperties
    | InvalidFetchRange
    | InvalidEndOfTrack
    | InvalidTrackProperties
    | InvalidGoAwayUri
    | InvalidTrackName
    | InvalidSubgroup
    | InvalidFetchObject
    | NestedImmutableProperties
    | DuplicateImmutableProperties
    | MalformedPriorGroupIdGap
    | MalformedPriorObjectIdGap
    | InvalidTrackPropertyValue
    | OptionTypeOverflow => InvalidValue
    DuplicateOption(_)
    | DuplicateParameter(_)
    | OptionsOutOfOrder
    | ParametersOutOfOrder => Ordering
    MessageTooLarge => TooLarge
    UnexpectedMessageType(_)
    | MalformedOptions
    | MalformedControlMessage
    | InvalidDatagram
    | InvalidAuthTokenStructure => Malformed
  }
}

///|
/// Returns the wire type carried by the error, or `None` when it carries none.
pub fn CodecError::offending_type(self : CodecError) -> UInt64? {
  match self {
    UnexpectedMessageType(kind)
    | DuplicateOption(kind)
    | DuplicateParameter(kind)
    | InvalidOptionValue(kind)
    | UnsupportedControlMessage(kind)
    | UnsupportedParameter(kind)
    | InvalidParameterScope(kind)
    | InvalidParameterValue(kind) => Some(kind)
    _ => None
  }
}

///|
/// A user-facing description of the error, including the offending message,
/// parameter, option, or property kind when the error carries one.
pub fn CodecError::message(self : CodecError) -> String {
  match self {
    UnexpectedMessageType(kind) => "Unexpected control message type \{kind}"
    MalformedOptions => "SETUP options are malformed"
    OptionTypeOverflow => "SETUP option type overflows the supported range"
    DuplicateOption(kind) => "Duplicate SETUP option \{kind}"
    DuplicateParameter(kind) => "Duplicate message parameter \{kind}"
    InvalidOptionValue(kind) => "Invalid value for SETUP option \{kind}"
    OptionsOutOfOrder => "SETUP options are out of order"
    ParametersOutOfOrder => "Message parameters are out of order"
    MessageTooLarge => "Protocol message exceeds its size limit"
    MalformedControlMessage => "Control message is malformed"
    UnsupportedControlMessage(kind) =>
      "Unsupported control message type \{kind}"
    UnsupportedParameter(kind) => "Unsupported message parameter type \{kind}"
    InvalidParameterScope(kind) =>
      "Message parameter \{kind} is not allowed in this message"
    InvalidParameterValue(kind) => "Invalid value for message parameter \{kind}"
    InvalidRequestOkProperties => "REQUEST_OK properties are invalid"
    InvalidFetchRange => "Fetch range is invalid"
    InvalidEndOfTrack => "End of track is invalid"
    InvalidTrackProperties =>
      "Track properties are malformed or contain an invalid value"
    InvalidGoAwayUri => "GOAWAY New Session URI exceeds the 8192-byte limit"
    InvalidTrackName => "Track name or namespace is invalid"
    InvalidSubgroup => "Subgroup stream header is invalid"
    InvalidFetchObject => "Fetch object is invalid"
    InvalidDatagram => "Datagram is invalid"
    InvalidAuthTokenStructure => "Authorization Token structure is malformed"
    NestedImmutableProperties => "Immutable Properties must not be nested"
    DuplicateImmutableProperties =>
      "Immutable Properties appears more than once"
    MalformedPriorGroupIdGap => "Prior Group ID Gap property is malformed"
    MalformedPriorObjectIdGap => "Prior Object ID Gap property is malformed"
    InvalidTrackPropertyValue => "Track property value is invalid"
  }
}

///|
/// An error found while encoding a locally constructed value. Encoding errors
/// are local API misuse or invalid values, not peer protocol violations.
/// `field` and `offset` locate the offending value inside the encoded content
/// when the failure came from validating a property list or another nested
/// structure; they are `None` and 0 for errors without a structural location.
#derive(Debug, Eq)
pub(all) struct EncodeError {
  cause : CodecError
  field : DecodeField?
  offset : Int32
}

///|
#warnings("-missing_doc")
pub fn EncodeError::new(cause : CodecError) -> EncodeError {
  { cause, field: None, offset: 0, }
}

///|
#warnings("-missing_doc")
pub fn EncodeError::at(
  cause : CodecError,
  field : DecodeField,
  offset : Int32,
) -> EncodeError {
  { cause, field: Some(field), offset, }
}

///|
#warnings("-missing_doc")
pub fn EncodeError::from_decode(error : DecodeError) -> EncodeError {
  { cause: error.cause, field: Some(error.field), offset: error.offset, }
}

///|
#warnings("-missing_doc")
pub fn EncodeError::cause(self : EncodeError) -> CodecError {
  self.cause
}

///|
#warnings("-missing_doc")
pub fn EncodeError::field(self : EncodeError) -> DecodeField? {
  self.field
}

///|
#warnings("-missing_doc")
pub fn EncodeError::offset(self : EncodeError) -> Int32 {
  self.offset
}

///|
#warnings("-missing_doc")
pub fn EncodeError::classification(self : EncodeError) -> CodecErrorClass {
  self.cause.classification()
}

///|
#warnings("-missing_doc")
pub fn EncodeError::offending_type(self : EncodeError) -> UInt64? {
  self.cause.offending_type()
}

///|
/// A user-facing description of the error, including the cause and the field
/// and offset of the offending value when known.
pub fn EncodeError::message(self : EncodeError) -> String {
  match self.field {
    Some(field) =>
      "\{self.cause.message()} (field \{decode_field_name(field)} at offset \{self.offset})"
    None => "\{self.cause.message()} (offset \{self.offset})"
  }
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum DecodeField {
  ControlFrameField
  ControlMessageField
  ControlPayloadField
  ParameterField
  LocationFilterField
  RangeFilterField
  TrackNameField
  TrackNamespaceField
  ReasonField
  ObjectPropertiesField
  SetupField
  SetupOptionField
  SubgroupHeaderField
  SubgroupFrameField
  FetchHeaderField
  FetchDataFrameField
  DatagramField
  AuthTokenField
}

///|
fn decode_field_name(field : DecodeField) -> String {
  match field {
    ControlFrameField => "control frame"
    ControlMessageField => "control message"
    ControlPayloadField => "control payload"
    ParameterField => "message parameter"
    LocationFilterField => "location filter"
    RangeFilterField => "range filter"
    TrackNameField => "track name"
    TrackNamespaceField => "track namespace"
    ReasonField => "reason"
    ObjectPropertiesField => "object properties"
    SetupField => "SETUP"
    SetupOptionField => "SETUP option"
    SubgroupHeaderField => "subgroup header"
    SubgroupFrameField => "subgroup frame"
    FetchHeaderField => "fetch header"
    FetchDataFrameField => "fetch data frame"
    DatagramField => "datagram"
    AuthTokenField => "authorization token"
  }
}

///|
/// `offset` is the byte offset in the decoder input where the failure was detected.
#derive(Debug, Eq)
pub(all) struct DecodeError {
  cause : CodecError
  field : DecodeField
  offset : Int32
}

///|
#warnings("-missing_doc")
pub fn DecodeError::new(
  cause : CodecError,
  field : DecodeField,
  offset : Int32,
) -> DecodeError {
  { cause, field, offset, }
}

///|
#warnings("-missing_doc")
pub fn DecodeError::cause(self : DecodeError) -> CodecError {
  self.cause
}

///|
/// The structural field where decoding failed.
pub fn DecodeError::field(self : DecodeError) -> DecodeField {
  self.field
}

///|
/// The byte offset in the decoder input where decoding failed.
pub fn DecodeError::offset(self : DecodeError) -> Int32 {
  self.offset
}

///|
#warnings("-missing_doc")
pub fn DecodeError::classification(self : DecodeError) -> CodecErrorClass {
  self.cause.classification()
}

///|
#warnings("-missing_doc")
pub fn DecodeError::offending_type(self : DecodeError) -> UInt64? {
  self.cause.offending_type()
}

///|
/// A user-facing description of the error, including the cause and the field
/// and byte offset where decoding failed.
pub fn DecodeError::message(self : DecodeError) -> String {
  "\{self.cause.message()} (field \{decode_field_name(self.field)} at offset \{self.offset})"
}

///|
/// Complete includes the number of consumed input bytes.
#derive(Debug, Eq)
pub(all) enum DecodeResult[T] {
  Complete(T, Int32)
  /// The minimum total input length needed to retry the decode.
  Incomplete(Int32)
  Invalid(DecodeError)
}

///|
fn vi64_width(value : UInt64) -> Int32 {
  @vi64.Vi64Width::from_encoded(value).to_int()
}

///|
/// Encode a non-negative integer with the Draft 22 variable-length prefix form.
pub fn encode_vi64(value : UInt64) -> Bytes {
  @vi64.encode_vi64(value)
}

///|
priv struct ByteWriter {
  mut data : FixedArray[Byte]
  mut len : Int32
  counting : Bool
}

///|
fn ByteWriter::new(capacity~ : Int32) -> ByteWriter {
  { data: FixedArray::make(capacity, b'\x00'), len: 0, counting: false, }
}

///|
fn ByteWriter::new_counter() -> ByteWriter {
  { data: [], len: 0, counting: true, }
}

///|
fn ByteWriter::length(self : ByteWriter) -> Int32 {
  self.len
}

///|
fn ByteWriter::ensure(self : ByteWriter, extra : Int32) -> Unit {
  let required = self.len + extra
  if required <= self.data.length() {
    return
  }
  let current = self.data.length()
  let mut capacity = if current == 0 { 8 } else { current }
  while capacity < required {
    let next = capacity * 2
    capacity = if next <= capacity { required } else { next }
  }
  self.data = FixedArray::make_and_blit(
    self.data,
    allocate_len=capacity,
    init=b'\x00',
    len=self.len,
  )
}

///|
fn ByteWriter::write_byte(self : ByteWriter, value : Byte) -> Unit {
  if self.counting {
    self.len += 1
    return
  }
  let offset = self.len
  if offset == self.data.length() {
    self.ensure(1)
  }
  self.data[offset] = value
  self.len = offset + 1
}

///|
fn ByteWriter::write_vi64(self : ByteWriter, value : UInt64) -> Unit {
  let width = @vi64.Vi64Width::from_encoded(value).to_int()
  if self.counting {
    self.len += width
    return
  }
  self.ensure(width)
  let offset = self.len
  ignore(@vi64.write_vi64_at(self.data, offset, value))
  self.len = offset + width
}

///|
fn ByteWriter::write_bytes(self : ByteWriter, value : Bytes) -> Unit {
  let length = value.length()
  if length == 0 {
    return
  }
  if self.counting {
    self.len += length
    return
  }
  self.ensure(length)
  let offset = self.len
  self.data.blit_from_bytes(offset, value, 0, length)
  self.len = offset + length
}

///|
fn ByteWriter::write_writer(self : ByteWriter, other : ByteWriter) -> Unit {
  let length = other.len
  if length == 0 {
    return
  }
  if self.counting {
    self.len += length
    return
  }
  self.ensure(length)
  let offset = self.len
  other.data.blit_to(self.data, len=length, dst_offset=offset)
  self.len = offset + length
}

///|
fn ByteWriter::set_u16_be(
  self : ByteWriter,
  offset : Int32,
  value : Int32,
) -> Unit {
  if self.counting {
    return
  }
  self.data[offset] = (value >> 8).to_byte()
  self.data[offset + 1] = value.to_byte()
}

///|
#trust_unsafe
fn ByteWriter::finish(self : ByteWriter) -> Bytes {
  if self.counting {
    return b""
  }
  let length = self.len
  if length == 0 {
    return b""
  }
  if length == self.data.length() {
    self.data.unsafe_reinterpret_as_bytes()
  } else {
    FixedArray::make_and_blit(
      self.data,
      allocate_len=length,
      init=b'\x00',
      len=length,
    ).unsafe_reinterpret_as_bytes()
  }
}

///|
fn read_vi64(input : Bytes, offset : Int32, end : Int32) -> (UInt64, Int32)? {
  @vi64.decode_vi64(input, offset, end)
}

///|
fn read_vi64_view(
  input : BytesView,
  offset : Int32,
  end : Int32,
) -> (UInt64, Int32)? {
  @vi64.decode_vi64_view(input, offset, end)
}

///|
priv enum KeyValue {
  VarInt(UInt64)
  /// Start and end byte offsets of the blob value within the root property list.
  Blob(Int32, Int32)
}

///|
fn read_key_value_at(
  input : Bytes,
  offset : Int32,
  end : Int32,
  previous : UInt64,
  limits : CodecLimits,
) -> (UInt64, KeyValue, Int32)? {
  guard read_vi64(input, offset, end) is Some((delta, after_delta)) else {
    return None
  }
  if delta > max_vi64_value - previous {
    return None
  }
  let kind = previous + delta
  guard read_vi64(input, after_delta, end) is Some((number, next)) else {
    return None
  }
  if (kind & 1UL) == 0UL {
    Some((kind, VarInt(number), next))
  } else {
    if number > track_property_blob_limit(limits) ||
      number > (end - next).to_uint64() {
      return None
    }
    let value_end = next + number.to_int()
    Some((kind, Blob(next, value_end), value_end))
  }
}

///|
/// Walks one Key-Value-Pair list in root between start and end, descending
/// into Immutable Properties (0x0B) when allow_immutable is true. Nested
/// Immutable Properties and more than one Immutable Properties in one list are
/// rejected (Draft 22 §10.7). visit receives offsets relative to root.
fn walk_property_list(
  root : Bytes,
  start : Int32,
  end : Int32,
  allow_immutable : Bool,
  visit : (UInt64, KeyValue, Int32) -> Bool,
  limits : CodecLimits,
) -> Result[Bool, DecodeError] {
  let mut next = start
  let mut previous = 0UL
  let mut immutable_seen = false
  while next < end {
    guard read_key_value_at(root, next, end, previous, limits)
      is Some((kind, value, after)) else {
      return Err(
        DecodeError::new(InvalidTrackProperties, ObjectPropertiesField, next),
      )
    }
    let value_offset = match read_vi64(root, next, end) {
      Some((_, offset)) => offset
      None => after
    }
    if kind == property_immutable_properties_kind {
      if !allow_immutable {
        return Err(
          DecodeError::new(
            NestedImmutableProperties,
            ObjectPropertiesField,
            next,
          ),
        )
      }
      if immutable_seen {
        return Err(
          DecodeError::new(
            DuplicateImmutableProperties,
            ObjectPropertiesField,
            next,
          ),
        )
      }
      immutable_seen = true
      match value {
        Blob(blob_start, blob_end) => {
          let stop = visit(kind, value, value_offset)
          match
            walk_property_list(root, blob_start, blob_end, false, visit, limits) {
            Err(error) => return Err(error)
            Ok(true) => return Ok(true)
            Ok(false) => ()
          }
          if stop {
            return Ok(true)
          }
        }
        VarInt(_) =>
          return Err(
            DecodeError::new(
              InvalidTrackProperties,
              ObjectPropertiesField,
              value_offset,
            ),
          )
      }
    } else if visit(kind, value, value_offset) {
      return Ok(true)
    }
    next = after
    previous = kind
  }
  Ok(false)
}

///|
/// Walks mutable and Immutable Properties in serialization order (Draft 22
/// §10.7). The visit callback receives each entry's kind, value, and value
/// offset relative to the input; returning true stops the walk.
fn walk_properties(
  properties : Bytes,
  visit : (UInt64, KeyValue, Int32) -> Bool,
  limits : CodecLimits,
) -> Result[Unit, DecodeError] {
  match
    walk_property_list(properties, 0, properties.length(), true, visit, limits) {
    Err(error) => Err(error)
    Ok(_) => Ok(())
  }
}

///|
fn find_track_property_varint_at(
  properties : Bytes,
  wanted : UInt64,
  limits : CodecLimits,
) -> Result[(UInt64, Int32)?, DecodeError] {
  let mut found : (UInt64, Int32)? = None
  let mut blob_offset : Int32 = 0
  let mut blob_found = false
  match
    walk_properties(
      properties,
      fn(kind, value, offset) {
        if kind == wanted {
          match value {
            VarInt(number) => {
              found = Some((number, offset))
              true
            }
            Blob(_, _) => {
              blob_found = true
              blob_offset = offset
              true
            }
          }
        } else {
          false
        }
      },
      limits,
    ) {
    Err(error) => Err(error)
    Ok(_) =>
      if blob_found {
        Err(
          DecodeError::new(
            InvalidTrackProperties,
            ObjectPropertiesField,
            blob_offset,
          ),
        )
      } else {
        Ok(found)
      }
  }
}

///|
/// `Err` reports a malformed list; `Ok(None)` means the kind is absent.
pub fn find_track_property_varint(
  properties : Bytes,
  wanted : UInt64,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[UInt64?, DecodeError] {
  match find_track_property_varint_at(properties, wanted, limits) {
    Ok(Some((value, _))) => Ok(Some(value))
    Ok(None) => Ok(None)
    Err(error) => Err(error)
  }
}

///|
/// `Err` reports a malformed list.
pub fn property_varint_values(
  properties : Bytes,
  wanted : UInt64,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Array[UInt64], DecodeError] {
  let values : Array[UInt64] = []
  match
    walk_properties(
      properties,
      fn(kind, value, _offset) {
        if kind == wanted {
          match value {
            VarInt(number) => values.push(number)
            Blob(_, _) => ()
          }
        }
        false
      },
      limits,
    ) {
    Err(error) => Err(error)
    Ok(_) => Ok(values)
  }
}

///|
/// `Err` reports a malformed list.
pub fn property_varint_matches_spans(
  properties : Bytes,
  wanted : UInt64,
  spans : FixedArray[FilterSpan],
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Bool, DecodeError] {
  let mut matched = false
  match
    walk_properties(
      properties,
      fn(kind, value, _offset) {
        if kind == wanted && !matched {
          match value {
            VarInt(number) =>
              if value_in_filter_spans(number, spans) {
                matched = true
              }
            Blob(_, _) => ()
          }
        }
        false
      },
      limits,
    ) {
    Err(error) => Err(error)
    Ok(_) => Ok(matched)
  }
}

///|
/// Track Property kinds supported at Track scope (all below the Mandatory Track
/// Property range 0x4000-0x7FFF). A Mandatory Track Property outside this set
/// is rejected (Draft 22 §3.7).
pub let supported_track_property_kinds : FixedArray[UInt64] = [
  track_property_object_delivery_timeout_kind, track_property_max_cache_duration_kind,
  track_property_subgroup_delivery_timeout_kind, property_immutable_properties_kind,
  track_property_default_publisher_priority_kind, track_property_default_publisher_group_order_kind,
  track_property_dynamic_groups_kind,
]

///|
#warnings("-missing_doc")
pub fn is_supported_track_property(kind : UInt64) -> Bool {
  for entry in supported_track_property_kinds {
    if entry == kind {
      return true
    }
  }
  false
}

///|
/// Returns the first Mandatory Track Property kind (0x4000-0x7FFF) absent from
/// the supported set (`supported_track_property_kinds`), or `None` when every
/// mandatory property is supported.
pub fn unknown_mandatory_track_property(
  properties : Bytes,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[UInt64?, DecodeError] {
  let mut unknown : UInt64? = None
  match
    walk_properties(
      properties,
      fn(kind, _value, _offset) {
        if kind >= track_property_mandatory_min &&
          kind <= track_property_mandatory_max &&
          !is_supported_track_property(kind) {
          unknown = Some(kind)
          true
        } else {
          false
        }
      },
      limits,
    ) {
    Err(error) => Err(error)
    Ok(_) => Ok(unknown)
  }
}

///|
/// Whether an Object Property list contains a Mandatory Track Property kind
/// (0x4000-0x7FFF). Such an object is malformed (Draft 22 §3.7).
pub fn has_mandatory_object_property(
  properties : Bytes,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Bool, DecodeError] {
  let mut mandatory = false
  match
    walk_properties(
      properties,
      fn(kind, _value, _offset) {
        if kind >= track_property_mandatory_min &&
          kind <= track_property_mandatory_max {
          mandatory = true
          true
        } else {
          false
        }
      },
      limits,
    ) {
    Err(error) => Err(error)
    Ok(_) => Ok(mandatory)
  }
}

///|
/// Returns `Incomplete` when the prefix or its payload is truncated.
pub fn decode_vi64(input : Bytes) -> DecodeResult[UInt64] {
  match read_vi64(input, 0, input.length()) {
    Some((value, end)) => Complete(value, end)
    None => Incomplete(vi64_required(input, 0))
  }
}

///|
fn vi64_required(input : BytesView, offset : Int32) -> Int32 {
  if offset >= input.length() {
    offset + 1
  } else {
    offset + @vi64.Vi64Width::from_decoded(input[offset].to_int()).to_int()
  }
}

///|
fn saturating_frame_end_offset(base : Int32, extra : UInt64) -> Int32 {
  let max = 2147483647
  if extra > (max - base).to_uint64() {
    max
  } else {
    base + extra.to_int()
  }
}

///|
fn read_bytes_view(
  input : BytesView,
  offset : Int32,
  end : Int32,
  field : DecodeField,
) -> Result[(Bytes, Int32), DecodeError] {
  guard read_vi64_view(input, offset, end) is Some((length, next)) else {
    return Err(DecodeError::new(MalformedControlMessage, field, offset))
  }
  if length > (end - next).to_uint64() {
    return Err(DecodeError::new(MalformedControlMessage, field, offset))
  }
  let value_end = next + length.to_int()
  Ok((input[next:value_end].to_owned(), value_end))
}

///|
pub extend CodecError with Debug::{to_repr}

///|
pub extend CodecError with Eq::{equal, not_equal}

///|
pub extend DecodeResult with Debug::{to_repr}

///|
pub extend DecodeResult with Eq::{equal, not_equal}

///|
pub impl Show for CodecError with fn output(self, logger) {
  logger.write_string(self.message())
}

///|
pub extend CodecError with Show::{output}

///|
pub extend CodecError with Show::{to_string}

///|
pub impl Show for DecodeError with fn output(self, logger) {
  logger.write_string(self.message())
}

///|
pub extend DecodeError with Show::{output}

///|
pub extend DecodeError with Show::{to_string}

///|
pub impl Show for EncodeError with fn output(self, logger) {
  logger.write_string(self.message())
}

///|
pub extend EncodeError with Show::{output}

///|
pub extend EncodeError with Show::{to_string}
