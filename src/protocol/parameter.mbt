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
fn encode_track_name(track : TrackName) -> Result[Bytes, CodecError] {
  if track.namespace_fields.length() > 32 {
    return Err(InvalidTrackName)
  }
  let capacity = 9 +
    track.namespace_fields.fold(
      fn(acc, field) { acc + 9 + field.length() },
      init=track.name.length(),
    )
  let encoded : Array[Byte] = Array(capacity~)
  append_vi64s(encoded, track.namespace_fields.length().to_uint64())
  let mut total = track.name.length()
  for field in track.namespace_fields {
    if field.is_empty() {
      return Err(InvalidTrackName)
    }
    total += field.length()
    if total > 4096 {
      return Err(InvalidTrackName)
    }
    append_vi64s(encoded, field.length().to_uint64())
    for byte in field {
      encoded.push(byte)
    }
  }
  if total > 4096 {
    return Err(InvalidTrackName)
  }
  append_vi64s(encoded, track.name.length().to_uint64())
  for byte in track.name {
    encoded.push(byte)
  }
  Ok(Bytes::from_array(encoded))
}

///|
fn append_namespace(
  encoded : Array[Byte],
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
  append_vi64s(encoded, track_namespace.fields.length().to_uint64())
  for field in track_namespace.fields {
    append_vi64s(encoded, field.length().to_uint64())
    for byte in field {
      encoded.push(byte)
    }
  }
  Ok(())
}

///|
fn encode_track_namespace(
  track_namespace : TrackNamespace,
) -> Result[Bytes, CodecError] {
  let encoded : Array[Byte] = Array(capacity=64)
  match append_namespace(encoded, track_namespace) {
    Ok(_) => Ok(Bytes::from_array(encoded))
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
fn append_location_filter(
  encoded : Array[Byte],
  filter : LocationFilter,
) -> Result[Unit, CodecError] {
  match filter {
    Unfiltered => append_vi64s(encoded, 0UL)
    RelativeStart(start_group) => {
      append_vi64s(encoded, 1UL)
      append_vi64s(encoded, start_group)
    }
    AbsoluteStart(start_group, start_object) => {
      append_vi64s(encoded, 2UL)
      append_vi64s(encoded, start_group)
      append_vi64s(encoded, start_object)
    }
    AbsoluteGroupRange(start_group, start_object, end_group) => {
      if end_group < start_group {
        return Err(InvalidParameterValue(location_filter_parameter_kind))
      }
      append_vi64s(encoded, 3UL)
      append_vi64s(encoded, start_group)
      append_vi64s(encoded, start_object)
      append_vi64s(encoded, end_group - start_group)
    }
    AbsoluteRange(start_group, start_object, end_group, end_object) => {
      if end_group < start_group {
        return Err(InvalidParameterValue(location_filter_parameter_kind))
      }
      append_vi64s(encoded, 4UL)
      append_vi64s(encoded, start_group)
      append_vi64s(encoded, start_object)
      append_vi64s(encoded, end_group - start_group)
      append_vi64s(encoded, end_object)
    }
    NextObject => append_vi64s(encoded, 5UL)
  }
  Ok(())
}

///|
fn read_location_filter(
  input : Bytes,
  offset : Int32,
  end : Int32,
) -> (LocationFilter, Int32)? {
  guard read_varint_at(input, offset, end) is Some((kind, after_kind)) else {
    return None
  }
  let (filter, next) = match kind {
    0UL => (Unfiltered, after_kind)
    1UL => {
      guard read_varint_at(input, after_kind, end) is Some((start, after)) else {
        return None
      }
      (RelativeStart(start), after)
    }
    2UL => {
      guard read_varint_at(input, after_kind, end)
        is Some((start_group, after_group)) else {
        return None
      }
      guard read_varint_at(input, after_group, end)
        is Some((start_object, after)) else {
        return None
      }
      (AbsoluteStart(start_group, start_object), after)
    }
    3UL => {
      guard read_varint_at(input, after_kind, end)
        is Some((start_group, after_group)) else {
        return None
      }
      guard read_varint_at(input, after_group, end)
        is Some((start_object, after_object)) else {
        return None
      }
      guard read_varint_at(input, after_object, end) is Some((delta, after)) else {
        return None
      }
      if delta > 0xffffffffffffffffUL - start_group {
        return None
      }
      (
        AbsoluteGroupRange(start_group, start_object, start_group + delta),
        after,
      )
    }
    4UL => {
      guard read_varint_at(input, after_kind, end)
        is Some((start_group, after_group)) else {
        return None
      }
      guard read_varint_at(input, after_group, end)
        is Some((start_object, after_object)) else {
        return None
      }
      guard read_varint_at(input, after_object, end)
        is Some((delta, after_delta)) else {
        return None
      }
      guard read_varint_at(input, after_delta, end) is Some((end_object, after)) else {
        return None
      }
      if delta > 0xffffffffffffffffUL - start_group {
        return None
      }
      (
        AbsoluteRange(
          start_group,
          start_object,
          start_group + delta,
          end_object,
        ),
        after,
      )
    }
    5UL => (NextObject, after_kind)
    _ => return None
  }
  Some((filter, next))
}

///|
fn append_range_filter(
  encoded : Array[Byte],
  kind : UInt64,
  filter : RangeFilter,
) -> Result[Unit, CodecError] {
  match filter.set_id {
    None => {
      if !filter.ranges.is_empty() || filter.property_type is Some(_) {
        return Err(InvalidParameterValue(kind))
      }
      append_vi64s(encoded, 0UL)
      return Ok(())
    }
    Some(_) => ()
  }
  let body : Array[Byte] = Array(capacity=32)
  match filter.set_id {
    Some(set_id) => body.push(set_id)
    None => return Ok(())
  }
  if kind == 0x28 || kind == 0x29 {
    match filter.property_type {
      Some(property_type) => append_vi64s(body, property_type)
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
    append_vi64s(body, range.start - previous)
    match range.end {
      Some(value) => {
        if value < range.start {
          return Err(InvalidParameterValue(kind))
        }
        append_vi64s(body, value - range.start)
        previous = value
      }
      None =>
        if i != filter.ranges.length() - 1 {
          return Err(InvalidParameterValue(kind))
        }
    }
  }
  append_vi64s(encoded, body.length().to_uint64())
  for byte in body {
    encoded.push(byte)
  }
  Ok(())
}

///|
fn read_range_filter(
  input : Bytes,
  offset : Int32,
  end : Int32,
  kind : UInt64,
) -> (RangeFilter, Int32)? {
  guard read_varint_at(input, offset, end) is Some((length, after_length)) else {
    return None
  }
  if length > (end - after_length).to_uint64() {
    return None
  }
  let body_end = after_length + length.to_int()
  if length == 0UL {
    return Some(({ set_id: None, property_type: None, ranges: [], }, body_end))
  }
  if after_length >= body_end {
    return None
  }
  let set_id = input[after_length]
  let mut next = after_length + 1
  let property_type = if kind == 0x28 || kind == 0x29 {
    guard read_varint_at(input, next, body_end) is Some((value, after)) else {
      return None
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
      return None
    }
    if delta > 0xffffffffffffffffUL - previous {
      return None
    }
    let start = previous + delta
    next = after_delta
    let range_end = if next < body_end {
      guard read_varint_at(input, next, body_end)
        is Some((end_delta, after_end)) else {
        return None
      }
      if end_delta > 0xffffffffffffffffUL - start {
        return None
      }
      next = after_end
      previous = start + end_delta
      Some(previous)
    } else {
      None
    }
    ranges.push({ start, end: range_end, })
  }
  Some(({ set_id: Some(set_id), property_type, ranges, }, body_end))
}

///|
fn encode_parameters(
  parameters : Array[MessageParameter],
) -> Result[Bytes, CodecError] {
  let encoded : Array[Byte] = []
  append_vi64s(encoded, parameters.length().to_uint64())
  let mut previous = 0UL
  let mut first = true
  for parameter in parameters {
    if parameter.kind < previous ||
      (
        !first &&
        parameter.kind == previous &&
        !parameter_repeatable(parameter.kind)
      ) {
      return Err(OptionsOutOfOrder)
    }
    append_vi64s(encoded, parameter.kind - previous)
    match (parameter.kind, parameter.value) {
      (0x10, Byte(value)) => {
        if value > 1 {
          return Err(InvalidParameterValue(parameter.kind))
        }
        encoded.push(value)
      }
      (0x20, Byte(value)) => encoded.push(value)
      (0x35, Byte(value)) => {
        if value > 1 {
          return Err(InvalidParameterValue(parameter.kind))
        }
        encoded.push(value)
      }
      (0x22, Byte(value)) => {
        if value < 1 || value > 2 {
          return Err(InvalidParameterValue(parameter.kind))
        }
        encoded.push(value)
      }
      (0x09, Location(group, object)) => {
        append_vi64s(encoded, group)
        append_vi64s(encoded, object)
      }
      (0x02 | 0x04 | 0x06 | 0x08 | 0x0a | 0x32, VarInt(value)) =>
        append_vi64s(encoded, value)
      (0x03, Data(value)) => {
        append_vi64s(encoded, value.length().to_uint64())
        for byte in value {
          encoded.push(byte)
        }
      }
      (0x21, LocationFilter(filter)) =>
        match append_location_filter(encoded, filter) {
          Ok(_) => ()
          Err(error) => return Err(error)
        }
      (0x23, FillParameters(inner)) => {
        match validate_parameters_scope(inner, FillParameters) {
          Ok(_) => ()
          Err(error) => return Err(error)
        }
        let body = match encode_parameters(inner) {
          Ok(bytes) => bytes
          Err(error) => return Err(error)
        }
        append_vi64s(encoded, body.length().to_uint64())
        for byte in body {
          encoded.push(byte)
        }
      }
      (0x25 | 0x26 | 0x27 | 0x28 | 0x29, RangeFilter(filter)) =>
        match append_range_filter(encoded, parameter.kind, filter) {
          Ok(_) => ()
          Err(error) => return Err(error)
        }
      (0x34, NamespacePrefix(value)) =>
        match append_namespace(encoded, value) {
          Ok(_) => ()
          Err(error) => return Err(error)
        }
      _ => return Err(UnsupportedParameter(parameter.kind))
    }
    previous = parameter.kind
    first = false
  }
  Ok(Bytes::from_array(encoded))
}

///|
fn parameter_repeatable(kind : UInt64) -> Bool {
  kind == 0x03 || (kind >= 0x25 && kind <= 0x29)
}

///|
fn read_parameters_at(
  input : Bytes,
  offset : Int32,
  end : Int32,
) -> (Array[MessageParameter], Int32)? {
  guard read_varint_at(input, offset, end) is Some((count, first_next)) else {
    return None
  }
  if count > (end - first_next).to_uint64() {
    return None
  }
  let parameters : Array[MessageParameter] = []
  let mut previous = 0UL
  let mut next = first_next
  for i in 0..<count.to_int() {
    guard read_varint_at(input, next, end) is Some((delta, after_delta)) else {
      return None
    }
    if delta > 0xffffffffffffffffUL - previous {
      return None
    }
    let kind = previous + delta
    if i > 0 && delta == 0 && !parameter_repeatable(kind) {
      return None
    }
    let value = match kind {
      0x10 | 0x20 | 0x22 | 0x35 => {
        if after_delta >= end {
          return None
        }
        let byte = input[after_delta]
        if (kind == 0x10 && byte > 1) ||
          (kind == 0x22 && (byte < 1 || byte > 2)) ||
          (kind == 0x35 && byte > 1) {
          return None
        }
        next = after_delta + 1
        Byte(byte)
      }
      0x09 => {
        guard read_varint_at(input, after_delta, end)
          is Some((group, after_group)) else {
          return None
        }
        guard read_varint_at(input, after_group, end)
          is Some((object, after_object)) else {
          return None
        }
        next = after_object
        Location(group, object)
      }
      0x02 | 0x04 | 0x06 | 0x08 | 0x0a | 0x32 => {
        guard read_varint_at(input, after_delta, end)
          is Some((value, after_value)) else {
          return None
        }
        next = after_value
        VarInt(value)
      }
      0x03 => {
        guard read_bytes_at(input, after_delta, end)
          is Some((value, after_value)) else {
          return None
        }
        next = after_value
        Data(value)
      }
      0x21 => {
        guard read_location_filter(input, after_delta, end)
          is Some((filter, after_filter)) else {
          return None
        }
        next = after_filter
        LocationFilter(filter)
      }
      0x23 => {
        guard read_bytes_at(input, after_delta, end) is Some((body, after_body)) else {
          return None
        }
        guard read_parameters_at(body, 0, body.length())
          is Some((inner, consumed)) else {
          return None
        }
        if consumed != body.length() {
          return None
        }
        match validate_parameters_scope(inner, FillParameters) {
          Ok(_) => ()
          Err(_) => return None
        }
        next = after_body
        FillParameters(inner)
      }
      0x25 | 0x26 | 0x27 | 0x28 | 0x29 => {
        guard read_range_filter(input, after_delta, end, kind)
          is Some((filter, after_filter)) else {
          return None
        }
        next = after_filter
        RangeFilter(filter)
      }
      0x34 => {
        guard read_track_namespace_at(input, after_delta, end)
          is Some((track_namespace, after_namespace)) else {
          return None
        }
        next = after_namespace
        NamespacePrefix(track_namespace)
      }
      _ => return None
    }
    parameters.push({ kind, value, })
    previous = kind
  }
  Some((parameters, next))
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
