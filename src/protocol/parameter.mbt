///|
/// One full track name. Namespace fields and track names are opaque bytes.
#derive(Debug, Eq)
pub(all) struct TrackName {
  namespace_fields : Array[Bytes]
  name : Bytes
}

///|
/// Build a track name with a single namespace field, for the common
/// `namespace/track` shape.
pub fn TrackName::from_utf8_field(
  namespace_field : String,
  name : String,
) -> TrackName {
  {
    namespace_fields: [@utf8.encode(namespace_field)],
    name: @utf8.encode(name),
  }
}

///|
/// Build a track name from UTF-8 strings when the namespace has several fields.
pub fn TrackName::from_utf8_fields(
  namespace_fields : Array[String],
  name : String,
) -> TrackName {
  {
    namespace_fields: namespace_fields.map(fn(field) { @utf8.encode(field) }),
    name: @utf8.encode(name),
  }
}

///|
/// Render the track name as `namespace/field/.../track` for logs and display.
/// This is not a canonical identifier: distinct namespace field splits can
/// render to the same string. Byte fields that are not valid UTF-8 are decoded
/// lossily; use the struct fields when exact bytes matter.
pub fn TrackName::to_display_string(self : TrackName) -> String {
  let parts = self.namespace_fields.map(fn(field) { @utf8.decode_lossy(field) })
  parts.push(@utf8.decode_lossy(self.name))
  parts.join("/")
}

///|
/// A namespace is an opaque tuple of non-empty byte fields.
#derive(Debug, Eq)
pub(all) struct TrackNamespace {
  fields : Array[Bytes]
}

///|
/// A LOCATION_FILTER selector. Draft 22 carries an explicit type that
/// determines which fields follow the parameter type.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum LocationFilter {
  /// No filter (type 0x00).
  Unfiltered
  /// Start `StartGroup` groups before the Next Group (type 0x01).
  RelativeStart(UInt64)
  /// Start at an absolute Location (type 0x02).
  AbsoluteStart(UInt64, UInt64)
  /// Start at an absolute Location and end with StartGroup's group (type 0x03).
  AbsoluteGroupRange(UInt64, UInt64, UInt64)
  /// Start and end at absolute Locations, both inclusive (type 0x04).
  AbsoluteRange(UInt64, UInt64, UInt64, UInt64)
  /// Start at the Next Object (type 0x05).
  NextObject
}

///|
/// One inclusive Range in a Range Filter. Only the last Range may omit its
/// end, which leaves the filter open-ended.
#derive(Debug, Eq)
pub(all) struct PropertyRange {
  start : UInt64
  end : UInt64?
}

///|
/// A Range Filter parameter. A nil set_id is the zero-length form that removes
/// the filter in REQUEST_UPDATE.
#derive(Debug, Eq)
pub(all) struct RangeFilter {
  set_id : Byte?
  property_type : UInt64?
  ranges : Array[PropertyRange]
}

///|
/// A SUBSCRIBE parameter value. The encoding depends on the parameter kind.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum ParameterValue {
  VarInt(UInt64)
  Byte(Byte)
  Data(Bytes)
  Location(UInt64, UInt64)
  LocationFilter(LocationFilter)
  NamespacePrefix(TrackNamespace)
  FillParameters(Array[MessageParameter])
  RangeFilter(RangeFilter)
}

///|
/// One key-value parameter attached to a control message.
#derive(Debug, Eq)
pub(all) struct MessageParameter {
  kind : UInt64
  value : ParameterValue
}

///|
let forward_parameter_kind : UInt64 = 0x10

///|
/// Location Filter parameter type.
pub let location_filter_parameter_kind : UInt64 = 0x21

///|
/// Fill Parameters parameter type.
pub let fill_parameters_parameter_kind : UInt64 = 0x23

///|
/// Whether a subscription asks the publisher to forward Objects. The FORWARD
/// parameter defaults to true when it is absent.
pub fn forward_requested(parameters : Array[MessageParameter]) -> Bool {
  for parameter in parameters {
    if parameter.kind == forward_parameter_kind {
      match parameter.value {
        Byte(value) => return value != 0
        _ => return false
      }
    }
  }
  true
}

///|
/// Whether a request asks for Track Properties in its response. The
/// INCLUDE_PROPERTIES parameter defaults to 1 when absent; a value of 0
/// requests an empty Properties field while still applying filters against the
/// publisher's real properties.
pub fn include_properties_requested(
  parameters : Array[MessageParameter],
) -> Bool {
  for parameter in parameters {
    if parameter.kind == 0x35UL {
      match parameter.value {
        Byte(value) => return value != 0
        _ => return false
      }
    }
  }
  true
}

///|
/// Build the FORWARD parameter used by SUBSCRIBE and REQUEST_UPDATE.
pub fn forward_parameter(enabled : Bool) -> MessageParameter {
  { kind: forward_parameter_kind, value: Byte(if enabled { 1 } else { 0 }), }
}

///|
/// Build the RENDEZVOUS_TIMEOUT parameter used by SUBSCRIBE. The value is the
/// time in milliseconds the subscriber is willing to wait for a publisher.
pub fn rendezvous_timeout_parameter(milliseconds : UInt64) -> MessageParameter {
  { kind: 0x04, value: VarInt(milliseconds), }
}

///|
fn write_track_name(
  writer : ByteWriter,
  track : TrackName,
) -> Result[Unit, CodecError] {
  if track.namespace_fields.length() > 32 {
    return Err(InvalidTrackName)
  }
  writer.write_vi64(track.namespace_fields.length().to_uint64())
  let mut total = track.name.length()
  for field in track.namespace_fields {
    if field.is_empty() {
      return Err(InvalidTrackName)
    }
    total += field.length()
    if total > 4096 {
      return Err(InvalidTrackName)
    }
    writer.write_vi64(field.length().to_uint64())
    writer.write_bytes(field)
  }
  if total > 4096 {
    return Err(InvalidTrackName)
  }
  writer.write_vi64(track.name.length().to_uint64())
  writer.write_bytes(track.name)
  Ok(())
}

///|
fn write_namespace(
  writer : ByteWriter,
  track_namespace : TrackNamespace,
) -> Result[Unit, CodecError] {
  if track_namespace.fields.length() > 32 {
    return Err(InvalidTrackName)
  }
  let mut total = 0
  for field in track_namespace.fields {
    if field.is_empty() {
      return Err(InvalidTrackName)
    }
    total += field.length()
    if total > 4096 {
      return Err(InvalidTrackName)
    }
  }
  writer.write_vi64(track_namespace.fields.length().to_uint64())
  for field in track_namespace.fields {
    writer.write_vi64(field.length().to_uint64())
    writer.write_bytes(field)
  }
  Ok(())
}

///|
fn encode_track_namespace(
  track_namespace : TrackNamespace,
) -> Result[Bytes, CodecError] {
  let writer = ByteWriter::new(capacity=64)
  match write_namespace(writer, track_namespace) {
    Ok(_) => Ok(writer.finish())
    Err(error) => Err(error)
  }
}

///|
/// Join a namespace prefix and suffix while enforcing full namespace limits.
pub fn join_track_namespace(
  prefix : TrackNamespace,
  suffix : TrackNamespace,
) -> Result[TrackNamespace, CodecError] {
  if prefix.fields.length() + suffix.fields.length() > 32 {
    return Err(InvalidTrackName)
  }
  let fields = prefix.fields.copy()
  for field in suffix.fields {
    fields.push(field)
  }
  match encode_track_namespace({ fields, }) {
    Ok(_) => Ok({ fields, })
    Err(error) => Err(error)
  }
}

///|
fn write_location_filter(
  writer : ByteWriter,
  filter : LocationFilter,
) -> Result[Unit, CodecError] {
  match filter {
    Unfiltered => writer.write_vi64(0UL)
    RelativeStart(start_group) => {
      writer.write_vi64(1UL)
      writer.write_vi64(start_group)
    }
    AbsoluteStart(start_group, start_object) => {
      writer.write_vi64(2UL)
      writer.write_vi64(start_group)
      writer.write_vi64(start_object)
    }
    AbsoluteGroupRange(start_group, start_object, end_group) => {
      if end_group < start_group {
        return Err(InvalidParameterValue(location_filter_parameter_kind))
      }
      writer.write_vi64(3UL)
      writer.write_vi64(start_group)
      writer.write_vi64(start_object)
      writer.write_vi64(end_group - start_group)
    }
    AbsoluteRange(start_group, start_object, end_group, end_object) => {
      if end_group < start_group {
        return Err(InvalidParameterValue(location_filter_parameter_kind))
      }
      writer.write_vi64(4UL)
      writer.write_vi64(start_group)
      writer.write_vi64(start_object)
      writer.write_vi64(end_group - start_group)
      writer.write_vi64(end_object)
    }
    NextObject => writer.write_vi64(5UL)
  }
  Ok(())
}

///|
fn read_location_filter(
  input : Bytes,
  offset : Int32,
  end : Int32,
) -> Result[(LocationFilter, Int32), CodecError] {
  guard read_varint_at(input, offset, end) is Some((kind, after_kind)) else {
    return Err(MalformedControlMessage)
  }
  match kind {
    0UL => Ok((Unfiltered, after_kind))
    1UL => {
      guard read_varint_at(input, after_kind, end) is Some((start, after)) else {
        return Err(MalformedControlMessage)
      }
      Ok((RelativeStart(start), after))
    }
    2UL => {
      guard read_varint_at(input, after_kind, end)
        is Some((start_group, after_group)) else {
        return Err(MalformedControlMessage)
      }
      guard read_varint_at(input, after_group, end)
        is Some((start_object, after)) else {
        return Err(MalformedControlMessage)
      }
      Ok((AbsoluteStart(start_group, start_object), after))
    }
    3UL => {
      guard read_varint_at(input, after_kind, end)
        is Some((start_group, after_group)) else {
        return Err(MalformedControlMessage)
      }
      guard read_varint_at(input, after_group, end)
        is Some((start_object, after_object)) else {
        return Err(MalformedControlMessage)
      }
      guard read_varint_at(input, after_object, end) is Some((delta, after)) else {
        return Err(MalformedControlMessage)
      }
      if delta > 0xffffffffffffffffUL - start_group {
        return Err(InvalidParameterValue(location_filter_parameter_kind))
      }
      Ok(
        (
          AbsoluteGroupRange(start_group, start_object, start_group + delta),
          after,
        ),
      )
    }
    4UL => {
      guard read_varint_at(input, after_kind, end)
        is Some((start_group, after_group)) else {
        return Err(MalformedControlMessage)
      }
      guard read_varint_at(input, after_group, end)
        is Some((start_object, after_object)) else {
        return Err(MalformedControlMessage)
      }
      guard read_varint_at(input, after_object, end)
        is Some((delta, after_delta)) else {
        return Err(MalformedControlMessage)
      }
      guard read_varint_at(input, after_delta, end) is Some((end_object, after)) else {
        return Err(MalformedControlMessage)
      }
      if delta > 0xffffffffffffffffUL - start_group {
        return Err(InvalidParameterValue(location_filter_parameter_kind))
      }
      Ok(
        (
          AbsoluteRange(
            start_group,
            start_object,
            start_group + delta,
            end_object,
          ),
          after,
        ),
      )
    }
    5UL => Ok((NextObject, after_kind))
    _ => Err(InvalidParameterValue(location_filter_parameter_kind))
  }
}

///|
fn range_filter_body_length(
  kind : UInt64,
  filter : RangeFilter,
) -> Result[Int32, CodecError] {
  let mut length = 1
  if kind == 0x28 || kind == 0x29 {
    match filter.property_type {
      Some(property_type) => length += vi64_width(property_type)
      None => return Err(InvalidParameterValue(kind))
    }
  } else if filter.property_type is Some(_) {
    return Err(InvalidParameterValue(kind))
  }
  let mut previous = 0UL
  for i in 0..<filter.ranges.length() {
    let range = filter.ranges[i]
    if range.start < previous {
      return Err(InvalidParameterValue(kind))
    }
    length += vi64_width(range.start - previous)
    match range.end {
      Some(value) => {
        if value < range.start {
          return Err(InvalidParameterValue(kind))
        }
        length += vi64_width(value - range.start)
        previous = value
      }
      None =>
        if i != filter.ranges.length() - 1 {
          return Err(InvalidParameterValue(kind))
        }
    }
  }
  Ok(length)
}

///|
fn write_range_filter(
  writer : ByteWriter,
  kind : UInt64,
  filter : RangeFilter,
) -> Result[Unit, CodecError] {
  let set_id = match filter.set_id {
    None => {
      if !filter.ranges.is_empty() || filter.property_type is Some(_) {
        return Err(InvalidParameterValue(kind))
      }
      writer.write_vi64(0UL)
      return Ok(())
    }
    Some(set_id) => set_id
  }
  let body_length = match range_filter_body_length(kind, filter) {
    Ok(length) => length
    Err(error) => return Err(error)
  }
  writer.write_vi64(body_length.to_uint64())
  writer.write_byte(set_id)
  if kind == 0x28 || kind == 0x29 {
    writer.write_vi64(filter.property_type.unwrap())
  }
  let mut previous = 0UL
  for i in 0..<filter.ranges.length() {
    let range = filter.ranges[i]
    writer.write_vi64(range.start - previous)
    match range.end {
      Some(value) => {
        writer.write_vi64(value - range.start)
        previous = value
      }
      None => ()
    }
  }
  Ok(())
}

///|
fn read_range_filter(
  input : Bytes,
  offset : Int32,
  end : Int32,
  kind : UInt64,
) -> Result[(RangeFilter, Int32), CodecError] {
  guard read_varint_at(input, offset, end) is Some((length, after_length)) else {
    return Err(MalformedControlMessage)
  }
  if length > (end - after_length).to_uint64() {
    return Err(MalformedControlMessage)
  }
  let body_end = after_length + length.to_int()
  if length == 0UL {
    return Ok(({ set_id: None, property_type: None, ranges: [], }, body_end))
  }
  if after_length >= body_end {
    return Err(MalformedControlMessage)
  }
  let set_id = input[after_length]
  let mut next = after_length + 1
  let property_type = if kind == 0x28 || kind == 0x29 {
    guard read_varint_at(input, next, body_end) is Some((value, after)) else {
      return Err(MalformedControlMessage)
    }
    next = after
    Some(value)
  } else {
    None
  }
  let ranges : Array[PropertyRange] = []
  let mut previous = 0UL
  while next < body_end {
    guard read_varint_at(input, next, body_end) is Some((delta, after_delta)) else {
      return Err(MalformedControlMessage)
    }
    if delta > 0xffffffffffffffffUL - previous {
      return Err(InvalidParameterValue(kind))
    }
    let start = previous + delta
    next = after_delta
    let range_end = if next < body_end {
      guard read_varint_at(input, next, body_end)
        is Some((end_delta, after_end)) else {
        return Err(MalformedControlMessage)
      }
      if end_delta > 0xffffffffffffffffUL - start {
        return Err(InvalidParameterValue(kind))
      }
      next = after_end
      previous = start + end_delta
      Some(previous)
    } else {
      None
    }
    ranges.push({ start, end: range_end, })
  }
  Ok(({ set_id: Some(set_id), property_type, ranges, }, body_end))
}

///|
fn write_parameters(
  writer : ByteWriter,
  parameters : Array[MessageParameter],
) -> Result[Unit, CodecError] {
  writer.write_vi64(parameters.length().to_uint64())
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
    writer.write_vi64(parameter.kind - previous)
    match (parameter.kind, parameter.value) {
      (0x10, Byte(value)) => {
        if value > 1 {
          return Err(InvalidParameterValue(parameter.kind))
        }
        writer.write_byte(value)
      }
      (0x20, Byte(value)) => writer.write_byte(value)
      (0x35, Byte(value)) => {
        if value > 1 {
          return Err(InvalidParameterValue(parameter.kind))
        }
        writer.write_byte(value)
      }
      (0x22, Byte(value)) => {
        if value < 1 || value > 2 {
          return Err(InvalidParameterValue(parameter.kind))
        }
        writer.write_byte(value)
      }
      (0x09, Location(group, object)) => {
        writer.write_vi64(group)
        writer.write_vi64(object)
      }
      (0x02 | 0x04 | 0x06 | 0x08 | 0x0a | 0x32, VarInt(value)) =>
        writer.write_vi64(value)
      (0x03, Data(value)) => {
        writer.write_vi64(value.length().to_uint64())
        writer.write_bytes(value)
      }
      (0x21, LocationFilter(filter)) =>
        match write_location_filter(writer, filter) {
          Ok(_) => ()
          Err(error) => return Err(error)
        }
      (0x23, FillParameters(inner)) => {
        match validate_parameters_scope(inner, FillParameters) {
          Ok(_) => ()
          Err(error) => return Err(error)
        }
        let body = ByteWriter::new(capacity=0)
        match write_parameters(body, inner) {
          Ok(_) => ()
          Err(error) => return Err(error)
        }
        writer.write_vi64(body.length().to_uint64())
        writer.write_writer(body)
      }
      (0x25 | 0x26 | 0x27 | 0x28 | 0x29, RangeFilter(filter)) =>
        match write_range_filter(writer, parameter.kind, filter) {
          Ok(_) => ()
          Err(error) => return Err(error)
        }
      (0x34, NamespacePrefix(value)) =>
        match write_namespace(writer, value) {
          Ok(_) => ()
          Err(error) => return Err(error)
        }
      _ => return Err(UnsupportedParameter(parameter.kind))
    }
    previous = parameter.kind
    first = false
  }
  Ok(())
}

///|
fn parameter_repeatable(kind : UInt64) -> Bool {
  kind == 0x03 || (kind >= 0x25 && kind <= 0x29)
}

///|
/// Read one Message Parameter list. `allow_fill_parameters` is true for the
/// top-level message scope and false inside FILL_PARAMETERS, whose separate
/// scope cannot nest another 0x23. Rejecting nested 0x23 before reading or
/// recursing keeps parser stack depth constant for any input depth.
fn read_parameters_at(
  input : Bytes,
  offset : Int32,
  end : Int32,
  allow_fill_parameters : Bool,
) -> Result[(Array[MessageParameter], Int32), CodecError] {
  guard read_varint_at(input, offset, end) is Some((count, first_next)) else {
    return Err(MalformedControlMessage)
  }
  if count > (end - first_next).to_uint64() {
    return Err(MalformedControlMessage)
  }
  let parameters : Array[MessageParameter] = []
  let mut previous = 0UL
  let mut next = first_next
  for i in 0..<count.to_int() {
    guard read_varint_at(input, next, end) is Some((delta, after_delta)) else {
      return Err(MalformedControlMessage)
    }
    if delta > 0xffffffffffffffffUL - previous {
      return Err(MalformedControlMessage)
    }
    let kind = previous + delta
    if i > 0 && delta == 0 && !parameter_repeatable(kind) {
      return Err(DuplicateParameter(kind))
    }
    let value = match kind {
      0x10 | 0x20 | 0x22 | 0x35 => {
        if after_delta >= end {
          return Err(MalformedControlMessage)
        }
        let byte = input[after_delta]
        if (kind == 0x10 && byte > 1) ||
          (kind == 0x22 && (byte < 1 || byte > 2)) ||
          (kind == 0x35 && byte > 1) {
          return Err(InvalidParameterValue(kind))
        }
        next = after_delta + 1
        Byte(byte)
      }
      0x09 => {
        guard read_varint_at(input, after_delta, end)
          is Some((group, after_group)) else {
          return Err(MalformedControlMessage)
        }
        guard read_varint_at(input, after_group, end)
          is Some((object, after_object)) else {
          return Err(MalformedControlMessage)
        }
        next = after_object
        Location(group, object)
      }
      0x02 | 0x04 | 0x06 | 0x08 | 0x0a | 0x32 => {
        guard read_varint_at(input, after_delta, end)
          is Some((value, after_value)) else {
          return Err(MalformedControlMessage)
        }
        next = after_value
        VarInt(value)
      }
      0x03 => {
        guard read_bytes_at(input, after_delta, end)
          is Some((value, after_value)) else {
          return Err(MalformedControlMessage)
        }
        next = after_value
        Data(value)
      }
      0x21 => {
        let (filter, after_filter) = match
          read_location_filter(input, after_delta, end) {
          Ok(value) => value
          Err(error) => return Err(error)
        }
        next = after_filter
        LocationFilter(filter)
      }
      0x23 => {
        // FILL_PARAMETERS has its own parameter scope that excludes 0x23, so
        // reject nesting before reading or recursing into the body. This keeps
        // the parser's stack depth constant for arbitrarily nested input.
        if !allow_fill_parameters {
          return Err(InvalidParameterScope(kind))
        }
        guard read_bytes_at(input, after_delta, end) is Some((body, after_body)) else {
          return Err(MalformedControlMessage)
        }
        let (inner, consumed) = match
          read_parameters_at(body, 0, body.length(), false) {
          Ok(value) => value
          Err(error) => return Err(error)
        }
        if consumed != body.length() {
          return Err(MalformedControlMessage)
        }
        match validate_parameters_scope(inner, FillParameters) {
          Ok(_) => ()
          Err(error) => return Err(error)
        }
        next = after_body
        FillParameters(inner)
      }
      0x25 | 0x26 | 0x27 | 0x28 | 0x29 => {
        let (filter, after_filter) = match
          read_range_filter(input, after_delta, end, kind) {
          Ok(value) => value
          Err(error) => return Err(error)
        }
        next = after_filter
        RangeFilter(filter)
      }
      0x34 => {
        guard read_track_namespace_at(input, after_delta, end)
          is Some((track_namespace, after_namespace)) else {
          return Err(MalformedControlMessage)
        }
        next = after_namespace
        NamespacePrefix(track_namespace)
      }
      _ => return Err(UnsupportedParameter(kind))
    }
    parameters.push({ kind, value, })
    previous = kind
  }
  Ok((parameters, next))
}

///|
fn read_namespace_fields_at(
  input : Bytes,
  offset : Int32,
  end : Int32,
  count : UInt64,
) -> (Array[Bytes], Int32, Int32)? {
  let fields : Array[Bytes] = []
  let mut total = 0
  let mut next = offset
  for _ in 0..<count.to_int() {
    guard read_bytes_at(input, next, end) is Some((field, field_end)) else {
      return None
    }
    if field.is_empty() {
      return None
    }
    total += field.length()
    if total > 4096 {
      return None
    }
    fields.push(field)
    next = field_end
  }
  Some((fields, total, next))
}

///|
fn read_track_at(
  input : Bytes,
  offset : Int32,
  end : Int32,
) -> (TrackName, Int32)? {
  guard read_varint_at(input, offset, end) is Some((field_count, first_next)) else {
    return None
  }
  if field_count > 32UL {
    return None
  }
  guard read_namespace_fields_at(input, first_next, end, field_count)
    is Some((namespace_fields, total, next)) else {
    return None
  }
  guard read_bytes_at(input, next, end) is Some((name, name_end)) else {
    return None
  }
  if total + name.length() > 4096 {
    return None
  }
  Some(({ namespace_fields, name, }, name_end))
}

///|
fn read_track_namespace_at(
  input : Bytes,
  offset : Int32,
  end : Int32,
) -> (TrackNamespace, Int32)? {
  guard read_varint_at(input, offset, end) is Some((count, first_next)) else {
    return None
  }
  if count > 32UL {
    return None
  }
  guard read_namespace_fields_at(input, first_next, end, count)
    is Some((fields, _, next)) else {
    return None
  }
  Some(({ fields, }, next))
}

///|
fn read_reason_at(
  input : Bytes,
  offset : Int32,
  end : Int32,
) -> (Bytes, Int32)? {
  guard read_bytes_at(input, offset, end) is Some((reason, next)) else {
    return None
  }
  if reason.length() > 1024 {
    return None
  }
  Some((reason, next))
}

///|
pub extend TrackName with Debug::{to_repr}

///|
pub extend TrackName with Eq::{equal, not_equal}

///|
pub extend TrackNamespace with Debug::{to_repr}

///|
pub extend TrackNamespace with Eq::{equal, not_equal}

///|
pub extend LocationFilter with Debug::{to_repr}

///|
pub extend LocationFilter with Eq::{equal, not_equal}

///|
pub extend PropertyRange with Debug::{to_repr}

///|
pub extend PropertyRange with Eq::{equal, not_equal}

///|
pub extend RangeFilter with Debug::{to_repr}

///|
pub extend RangeFilter with Eq::{equal, not_equal}

///|
pub extend ParameterValue with Debug::{to_repr}

///|
pub extend ParameterValue with Eq::{equal, not_equal}

///|
pub extend MessageParameter with Debug::{to_repr}

///|
pub extend MessageParameter with Eq::{equal, not_equal}
