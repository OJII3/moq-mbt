///|
/// Namespace fields and track names are opaque bytes.
#derive(Debug, Eq)
pub(all) struct TrackName {
  namespace_fields : Array[Bytes]
  name : Bytes
}

///|
#warnings("-missing_doc")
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
#warnings("-missing_doc")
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
/// `.` is a reserved namespace first field: endpoints must not publish under
/// such namespaces and must reject requests referencing them with
/// DOES_NOT_EXIST (Draft 22 §2.4.3). Decoding accepts them so the session can
/// apply that rejection.
pub fn TrackNamespace::first_field_is_dot(self : TrackNamespace) -> Bool {
  self.fields.length() > 0 && self.fields[0] == b"."
}

///|
/// `.session` is a reserved namespace first field (Draft 22 §6.5): unknown
/// `.session` requests must be rejected with DOES_NOT_EXIST and never passed
/// to the application.
pub fn TrackNamespace::is_session_namespace(self : TrackNamespace) -> Bool {
  self.fields.length() > 0 && self.fields[0] == b".session"
}

///|
#warnings("-missing_doc")
pub fn TrackNamespace::is_reserved(self : TrackNamespace) -> Bool {
  self.first_field_is_dot() || self.is_session_namespace()
}

///|
#warnings("-missing_doc")
pub fn TrackName::is_reserved_namespace(self : TrackName) -> Bool {
  self.namespace_fields.length() > 0 &&
  (self.namespace_fields[0] == b"." || self.namespace_fields[0] == b".session")
}

///|
#warnings("-missing_doc")
pub fn parameters_reference_reserved_namespace(
  parameters : Array[MessageParameter],
) -> Bool {
  for parameter in parameters {
    if parameter is TrackNamespacePrefix(prefix) {
      if prefix.is_reserved() {
        return true
      }
    }
  }
  false
}

///|
/// Draft 22 §9.20 Location Filter.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum LocationFilter {
  /// No filter (type 0x00).
  Unfiltered
  /// Starts `start_group` groups before the Next Group (type 0x01).
  RelativeStart(UInt64)
  /// Starts at an absolute Location (type 0x02).
  AbsoluteStart(UInt64, UInt64)
  /// Starts at an absolute Location and ends with `end_group` (type 0x03).
  AbsoluteGroupRange(UInt64, UInt64, UInt64)
  /// Starts and ends at absolute Locations, both inclusive (type 0x04).
  AbsoluteRange(UInt64, UInt64, UInt64, UInt64)
  /// Starts at the Next Object (type 0x05).
  NextObject
}

///|
/// Inclusive range; only the last range may omit its end, leaving the filter
/// open-ended.
#derive(Debug, Eq)
pub(all) struct PropertyRange {
  start : UInt64
  end : UInt64?
}

///|
/// A nil `set_id` is the zero-length form that removes the filter in
/// REQUEST_UPDATE.
#derive(Debug, Eq)
pub(all) struct RangeFilter {
  set_id : Byte?
  property_type : UInt64?
  ranges : Array[PropertyRange]
}

///|
#warnings("-missing_doc")
pub fn RangeFilter::removal() -> RangeFilter {
  { set_id: None, property_type: None, ranges: [], }
}

///|
/// Unknown parameter types are rejected while decoding with
/// `UnsupportedParameter(kind)`.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum MessageParameter {
  ObjectDeliveryTimeout(UInt64)
  AuthorizationToken(AuthToken)
  RendezvousTimeout(UInt64)
  SubgroupDeliveryTimeout(UInt64)
  Expires(UInt64)
  LargestObject(UInt64, UInt64)
  FillTimeout(UInt64)
  Forward(Bool)
  SubscriberPriority(Byte)
  LocationFilter(LocationFilter)
  GroupOrder(FetchGroupOrder)
  FillParameters(Array[MessageParameter])
  SubgroupFilter(RangeFilter)
  ObjectIdFilter(RangeFilter)
  PriorityFilter(RangeFilter)
  ObjectPropertyFilter(RangeFilter)
  TrackPropertyFilter(RangeFilter)
  NewGroupRequest(UInt64)
  TrackNamespacePrefix(TrackNamespace)
  IncludeProperties(Bool)
}

///|
priv enum ParameterWire {
  VarInt
  Byte
  AuthToken
  Location
  LocationFilter
  FillParameters
  RangeFilter
  /// Range Filter whose spans are capped at the priority range (0..255).
  PriorityRangeFilter
  /// Range Filter that requires an even Property Type.
  PropertyRangeFilter
  NamespacePrefix
}

///|
priv struct ParameterMeta {
  kind : UInt64
  wire : ParameterWire
  repeatable : Bool
  scopes : UInt64
}

///|
let parameter_metas : Array[ParameterMeta] = [
  {
    kind: parameter_object_delivery_timeout,
    wire: VarInt,
    repeatable: false,
    scopes: scope_subscribe |
    scope_publish |
    scope_request_update |
    scope_subscribe_tracks,
  },
  {
    kind: parameter_authorization_token,
    wire: AuthToken,
    repeatable: true,
    scopes: scope_subscribe |
    scope_track_status |
    scope_publish |
    scope_request_update |
    scope_fetch |
    scope_fetch_update |
    scope_namespace_request |
    scope_subscribe_tracks,
  },
  {
    kind: parameter_rendezvous_timeout,
    wire: VarInt,
    repeatable: false,
    scopes: scope_subscribe | scope_subscribe_tracks,
  },
  {
    kind: parameter_subgroup_delivery_timeout,
    wire: VarInt,
    repeatable: false,
    scopes: scope_subscribe |
    scope_publish |
    scope_request_update |
    scope_subscribe_tracks,
  },
  {
    kind: parameter_expires,
    wire: VarInt,
    repeatable: false,
    scopes: scope_publish |
    scope_subscribe_ok |
    scope_request_ok_publish |
    scope_request_ok_request_update |
    scope_request_ok_namespace |
    scope_request_ok_subscribe_tracks,
  },
  {
    kind: parameter_largest_object,
    wire: Location,
    repeatable: false,
    scopes: scope_publish |
    scope_subscribe_ok |
    scope_request_ok_request_update |
    scope_request_ok_track_status |
    scope_publish_state_notify,
  },
  {
    kind: parameter_fill_timeout,
    wire: VarInt,
    repeatable: false,
    scopes: scope_fetch | scope_fill_parameters,
  },
  {
    kind: parameter_forward,
    wire: Byte,
    repeatable: false,
    scopes: scope_subscribe |
    scope_publish |
    scope_request_update |
    scope_subscribe_tracks |
    scope_publish_state_notify,
  },
  {
    kind: parameter_subscriber_priority,
    wire: Byte,
    repeatable: false,
    scopes: scope_subscribe |
    scope_publish |
    scope_request_update |
    scope_fetch |
    scope_fetch_update |
    scope_subscribe_tracks |
    scope_fill_parameters,
  },
  {
    kind: parameter_location_filter,
    wire: LocationFilter,
    repeatable: false,
    scopes: scope_subscribe |
    scope_publish |
    scope_request_update |
    scope_fetch |
    scope_subscribe_tracks |
    scope_publish_state_notify |
    scope_fill_parameters,
  },
  {
    kind: parameter_group_order,
    wire: Byte,
    repeatable: false,
    scopes: scope_subscribe |
    scope_publish |
    scope_fetch |
    scope_subscribe_tracks |
    scope_fill_parameters,
  },
  {
    kind: parameter_fill_parameters,
    wire: FillParameters,
    repeatable: false,
    scopes: scope_subscribe | scope_request_update | scope_subscribe_tracks,
  },
  {
    kind: parameter_subgroup_filter,
    wire: RangeFilter,
    repeatable: true,
    scopes: scope_subscribe |
    scope_publish |
    scope_request_update |
    scope_fetch |
    scope_subscribe_tracks |
    scope_fill_parameters,
  },
  {
    kind: parameter_object_id_filter,
    wire: RangeFilter,
    repeatable: true,
    scopes: scope_subscribe |
    scope_publish |
    scope_request_update |
    scope_fetch |
    scope_subscribe_tracks |
    scope_fill_parameters,
  },
  {
    kind: parameter_priority_filter,
    wire: PriorityRangeFilter,
    repeatable: true,
    scopes: scope_subscribe |
    scope_publish |
    scope_request_update |
    scope_fetch |
    scope_subscribe_tracks |
    scope_fill_parameters,
  },
  {
    kind: parameter_object_property_filter,
    wire: PropertyRangeFilter,
    repeatable: true,
    scopes: scope_subscribe |
    scope_publish |
    scope_request_update |
    scope_fetch |
    scope_subscribe_tracks |
    scope_fill_parameters,
  },
  {
    kind: parameter_track_property_filter,
    wire: PropertyRangeFilter,
    repeatable: true,
    scopes: scope_request_update | scope_subscribe_tracks,
  },
  {
    kind: parameter_new_group_request,
    wire: VarInt,
    repeatable: false,
    scopes: scope_subscribe | scope_request_update | scope_subscribe_tracks,
  },
  {
    kind: parameter_track_namespace_prefix,
    wire: NamespacePrefix,
    repeatable: false,
    scopes: scope_request_update,
  },
  {
    kind: parameter_include_properties,
    wire: Byte,
    repeatable: false,
    scopes: scope_subscribe |
    scope_track_status |
    scope_fetch |
    scope_subscribe_tracks,
  },
]

///|
fn parameter_meta(kind : UInt64) -> ParameterMeta? {
  for meta in parameter_metas {
    if meta.kind == kind {
      return Some(meta)
    }
  }
  None
}

///|
fn parameter_repeatable(kind : UInt64) -> Bool {
  match parameter_meta(kind) {
    Some(meta) => meta.repeatable
    None => false
  }
}

///|
/// Returns the wire type number of the parameter.
pub fn MessageParameter::kind(self : MessageParameter) -> UInt64 {
  match self {
    ObjectDeliveryTimeout(_) => parameter_object_delivery_timeout
    AuthorizationToken(_) => parameter_authorization_token
    RendezvousTimeout(_) => parameter_rendezvous_timeout
    SubgroupDeliveryTimeout(_) => parameter_subgroup_delivery_timeout
    Expires(_) => parameter_expires
    LargestObject(_, _) => parameter_largest_object
    FillTimeout(_) => parameter_fill_timeout
    Forward(_) => parameter_forward
    SubscriberPriority(_) => parameter_subscriber_priority
    LocationFilter(_) => parameter_location_filter
    GroupOrder(_) => parameter_group_order
    FillParameters(_) => parameter_fill_parameters
    SubgroupFilter(_) => parameter_subgroup_filter
    ObjectIdFilter(_) => parameter_object_id_filter
    PriorityFilter(_) => parameter_priority_filter
    ObjectPropertyFilter(_) => parameter_object_property_filter
    TrackPropertyFilter(_) => parameter_track_property_filter
    NewGroupRequest(_) => parameter_new_group_request
    TrackNamespacePrefix(_) => parameter_track_namespace_prefix
    IncludeProperties(_) => parameter_include_properties
  }
}

///|
/// Returns `true` when no FORWARD parameter is present.
pub fn forward_requested(parameters : Array[MessageParameter]) -> Bool {
  for parameter in parameters {
    if parameter is Forward(enabled) {
      return enabled
    }
  }
  true
}

///|
/// Defaults to `true` when absent. A value of 0 requests an empty Properties
/// field while still applying filters against the publisher's real properties.
pub fn include_properties_requested(
  parameters : Array[MessageParameter],
) -> Bool {
  for parameter in parameters {
    if parameter is IncludeProperties(enabled) {
      return enabled
    }
  }
  true
}

///|
#warnings("-missing_doc")
pub fn forward_parameter(enabled : Bool) -> MessageParameter {
  Forward(enabled)
}

///|
/// Returns a new array sorted stably by ascending parameter type. Message
/// Parameters are serialized in ascending Type order (Draft 22 §9.20), and
/// repeated types (such as AUTHORIZATION TOKEN) keep their relative order.
pub fn sort_parameters(
  parameters : Array[MessageParameter],
) -> Array[MessageParameter] {
  let sorted = parameters.copy()
  for i = 1; i < sorted.length(); i = i + 1 {
    let value = sorted[i]
    let kind = value.kind()
    let mut j = i
    while j > 0 && sorted[j - 1].kind() > kind {
      sorted[j] = sorted[j - 1]
      j = j - 1
    }
    sorted[j] = value
  }
  sorted
}

///|
/// Merges `updates` into `current` by parameter type, producing an array sorted
/// in ascending Type order. Every parameter type present in `updates` replaces
/// all parameters of that type in `current`; other types are kept. Repeated
/// types within `updates` are retained in their relative order.
pub fn merge_parameters(
  current : Array[MessageParameter],
  updates : Array[MessageParameter],
) -> Array[MessageParameter] {
  let left = sort_parameters(current)
  let right = sort_parameters(updates)
  let merged : Array[MessageParameter] = []
  let mut left_index = 0
  let mut right_index = 0
  while left_index < left.length() || right_index < right.length() {
    if left_index == left.length() {
      merged.push(right[right_index])
      right_index = right_index + 1
    } else if right_index == right.length() {
      merged.push(left[left_index])
      left_index = left_index + 1
    } else {
      let left_kind = left[left_index].kind()
      let right_kind = right[right_index].kind()
      if left_kind < right_kind {
        merged.push(left[left_index])
        left_index = left_index + 1
      } else if right_kind < left_kind {
        merged.push(right[right_index])
        right_index = right_index + 1
      } else {
        while left_index < left.length() && left[left_index].kind() == left_kind {
          left_index = left_index + 1
        }
        while right_index < right.length() &&
              right[right_index].kind() == right_kind {
          merged.push(right[right_index])
          right_index = right_index + 1
        }
      }
    }
  }
  merged
}

///|
/// The value is the time in milliseconds the subscriber is willing to wait for
/// a publisher.
pub fn rendezvous_timeout_parameter(milliseconds : UInt64) -> MessageParameter {
  RendezvousTimeout(milliseconds)
}

///|
fn write_track_name(
  writer : ByteWriter,
  track : TrackName,
  limits : CodecLimits,
) -> Result[Unit, EncodeError] {
  if track.namespace_fields.length() > track_namespace_fields_limit(limits) {
    return Err(EncodeError::new(InvalidTrackName))
  }
  writer.write_vi64(track.namespace_fields.length().to_uint64())
  let mut total = track.name.length()
  for field in track.namespace_fields {
    if field.is_empty() {
      return Err(EncodeError::new(InvalidTrackName))
    }
    total += field.length()
    if total > track_name_bytes_limit(limits) {
      return Err(EncodeError::new(InvalidTrackName))
    }
    writer.write_vi64(field.length().to_uint64())
    writer.write_bytes(field)
  }
  if total > track_name_bytes_limit(limits) {
    return Err(EncodeError::new(InvalidTrackName))
  }
  writer.write_vi64(track.name.length().to_uint64())
  writer.write_bytes(track.name)
  Ok(())
}

///|
fn write_namespace(
  writer : ByteWriter,
  track_namespace : TrackNamespace,
  limits : CodecLimits,
) -> Result[Unit, EncodeError] {
  if track_namespace.fields.length() > track_namespace_fields_limit(limits) {
    return Err(EncodeError::new(InvalidTrackName))
  }
  let mut total = 0
  for field in track_namespace.fields {
    if field.is_empty() {
      return Err(EncodeError::new(InvalidTrackName))
    }
    total += field.length()
    if total > track_name_bytes_limit(limits) {
      return Err(EncodeError::new(InvalidTrackName))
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
  limits : CodecLimits,
) -> Result[Bytes, EncodeError] {
  let writer = ByteWriter::new(capacity=64)
  match write_namespace(writer, track_namespace, limits) {
    Ok(_) => Ok(writer.finish())
    Err(error) => Err(error)
  }
}

///|
#warnings("-missing_doc")
pub fn join_track_namespace(
  prefix : TrackNamespace,
  suffix : TrackNamespace,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[TrackNamespace, EncodeError] {
  if prefix.fields.length() + suffix.fields.length() >
    track_namespace_fields_limit(limits) {
    return Err(EncodeError::new(InvalidTrackName))
  }
  let fields = prefix.fields.copy()
  for field in suffix.fields {
    fields.push(field)
  }
  match encode_track_namespace({ fields, }, limits) {
    Ok(_) => Ok({ fields, })
    Err(error) => Err(error)
  }
}

///|
fn write_location_filter(
  writer : ByteWriter,
  filter : LocationFilter,
) -> Result[Unit, EncodeError] {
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
        return Err(
          EncodeError::new(InvalidParameterValue(parameter_location_filter)),
        )
      }
      writer.write_vi64(3UL)
      writer.write_vi64(start_group)
      writer.write_vi64(start_object)
      writer.write_vi64(end_group - start_group)
    }
    AbsoluteRange(start_group, start_object, end_group, end_object) => {
      if end_group < start_group {
        return Err(
          EncodeError::new(InvalidParameterValue(parameter_location_filter)),
        )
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
  input : BytesView,
  offset : Int32,
  end : Int32,
) -> Result[(LocationFilter, Int32), DecodeError] {
  guard read_vi64_view(input, offset, end) is Some((kind, after_kind)) else {
    return Err(
      DecodeError::new(MalformedControlMessage, LocationFilterField, offset),
    )
  }
  match kind {
    0UL => Ok((Unfiltered, after_kind))
    1UL => {
      guard read_vi64_view(input, after_kind, end) is Some((start, after)) else {
        return Err(
          DecodeError::new(
            MalformedControlMessage,
            LocationFilterField,
            after_kind,
          ),
        )
      }
      Ok((RelativeStart(start), after))
    }
    2UL => {
      guard read_vi64_view(input, after_kind, end)
        is Some((start_group, after_group)) else {
        return Err(
          DecodeError::new(
            MalformedControlMessage,
            LocationFilterField,
            after_kind,
          ),
        )
      }
      guard read_vi64_view(input, after_group, end)
        is Some((start_object, after)) else {
        return Err(
          DecodeError::new(
            MalformedControlMessage,
            LocationFilterField,
            after_group,
          ),
        )
      }
      Ok((AbsoluteStart(start_group, start_object), after))
    }
    3UL => {
      guard read_vi64_view(input, after_kind, end)
        is Some((start_group, after_group)) else {
        return Err(
          DecodeError::new(
            MalformedControlMessage,
            LocationFilterField,
            after_kind,
          ),
        )
      }
      guard read_vi64_view(input, after_group, end)
        is Some((start_object, after_object)) else {
        return Err(
          DecodeError::new(
            MalformedControlMessage,
            LocationFilterField,
            after_group,
          ),
        )
      }
      guard read_vi64_view(input, after_object, end) is Some((delta, after)) else {
        return Err(
          DecodeError::new(
            MalformedControlMessage,
            LocationFilterField,
            after_object,
          ),
        )
      }
      if delta > max_vi64_value - start_group {
        return Err(
          DecodeError::new(
            InvalidParameterValue(parameter_location_filter),
            LocationFilterField,
            after_object,
          ),
        )
      }
      Ok(
        (
          AbsoluteGroupRange(start_group, start_object, start_group + delta),
          after,
        ),
      )
    }
    4UL => {
      guard read_vi64_view(input, after_kind, end)
        is Some((start_group, after_group)) else {
        return Err(
          DecodeError::new(
            MalformedControlMessage,
            LocationFilterField,
            after_kind,
          ),
        )
      }
      guard read_vi64_view(input, after_group, end)
        is Some((start_object, after_object)) else {
        return Err(
          DecodeError::new(
            MalformedControlMessage,
            LocationFilterField,
            after_group,
          ),
        )
      }
      guard read_vi64_view(input, after_object, end)
        is Some((delta, after_delta)) else {
        return Err(
          DecodeError::new(
            MalformedControlMessage,
            LocationFilterField,
            after_object,
          ),
        )
      }
      guard read_vi64_view(input, after_delta, end) is Some((end_object, after)) else {
        return Err(
          DecodeError::new(
            MalformedControlMessage,
            LocationFilterField,
            after_delta,
          ),
        )
      }
      if delta > max_vi64_value - start_group {
        return Err(
          DecodeError::new(
            InvalidParameterValue(parameter_location_filter),
            LocationFilterField,
            after_object,
          ),
        )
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
    _ =>
      Err(
        DecodeError::new(
          InvalidParameterValue(parameter_location_filter),
          LocationFilterField,
          offset,
        ),
      )
  }
}

///|
fn range_filter_body_length(
  kind : UInt64,
  filter : RangeFilter,
) -> Result[Int32, EncodeError] {
  let mut length = 1
  if kind == parameter_object_property_filter ||
    kind == parameter_track_property_filter {
    match filter.property_type {
      Some(property_type) => length += vi64_width(property_type)
      None => return Err(EncodeError::new(InvalidParameterValue(kind)))
    }
  } else if filter.property_type is Some(_) {
    return Err(EncodeError::new(InvalidParameterValue(kind)))
  }
  let mut previous = 0UL
  for i in 0..<filter.ranges.length() {
    let range = filter.ranges[i]
    if range.start < previous {
      return Err(EncodeError::new(InvalidParameterValue(kind)))
    }
    length += vi64_width(range.start - previous)
    match range.end {
      Some(value) => {
        if value < range.start {
          return Err(EncodeError::new(InvalidParameterValue(kind)))
        }
        length += vi64_width(value - range.start)
        previous = value
      }
      None =>
        if i != filter.ranges.length() - 1 {
          return Err(EncodeError::new(InvalidParameterValue(kind)))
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
) -> Result[Unit, EncodeError] {
  let set_id = match filter.set_id {
    None => {
      if !filter.ranges.is_empty() || filter.property_type is Some(_) {
        return Err(EncodeError::new(InvalidParameterValue(kind)))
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
  if kind == parameter_object_property_filter ||
    kind == parameter_track_property_filter {
    writer.write_vi64(filter.property_type.unwrap())
  }
  let mut previous = 0UL
  for i = 0; i < filter.ranges.length(); i = i + 1 {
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
  input : BytesView,
  offset : Int32,
  end : Int32,
  kind : UInt64,
) -> Result[(RangeFilter, Int32), DecodeError] {
  guard read_vi64_view(input, offset, end) is Some((length, after_length)) else {
    return Err(
      DecodeError::new(MalformedControlMessage, RangeFilterField, offset),
    )
  }
  if length > (end - after_length).to_uint64() {
    return Err(
      DecodeError::new(MalformedControlMessage, RangeFilterField, offset),
    )
  }
  let body_end = after_length + length.to_int()
  if length == 0UL {
    return Ok(({ set_id: None, property_type: None, ranges: [], }, body_end))
  }
  if after_length >= body_end {
    return Err(
      DecodeError::new(MalformedControlMessage, RangeFilterField, after_length),
    )
  }
  let set_id = input[after_length]
  let mut next = after_length + 1
  let property_type = if kind == parameter_object_property_filter ||
    kind == parameter_track_property_filter {
    guard read_vi64_view(input, next, body_end) is Some((value, after)) else {
      return Err(
        DecodeError::new(MalformedControlMessage, RangeFilterField, next),
      )
    }
    next = after
    Some(value)
  } else {
    None
  }
  let ranges : Array[PropertyRange] = []
  let mut previous = 0UL
  while next < body_end {
    guard read_vi64_view(input, next, body_end) is Some((delta, after_delta)) else {
      return Err(
        DecodeError::new(MalformedControlMessage, RangeFilterField, next),
      )
    }
    if delta > max_vi64_value - previous {
      return Err(
        DecodeError::new(InvalidParameterValue(kind), RangeFilterField, next),
      )
    }
    let start = previous + delta
    next = after_delta
    let range_end = if next < body_end {
      guard read_vi64_view(input, next, body_end)
        is Some((end_delta, after_end)) else {
        return Err(
          DecodeError::new(MalformedControlMessage, RangeFilterField, next),
        )
      }
      if end_delta > max_vi64_value - start {
        return Err(
          DecodeError::new(InvalidParameterValue(kind), RangeFilterField, next),
        )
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
fn write_parameter_value(
  writer : ByteWriter,
  parameter : MessageParameter,
  limits : CodecLimits,
) -> Result[Unit, EncodeError] {
  match parameter {
    ObjectDeliveryTimeout(value)
    | RendezvousTimeout(value)
    | SubgroupDeliveryTimeout(value)
    | Expires(value)
    | FillTimeout(value)
    | NewGroupRequest(value) => writer.write_vi64(value)
    AuthorizationToken(token) => {
      writer.write_vi64(token.encoded_size().to_uint64())
      write_auth_token(writer, token)
    }
    LargestObject(group, object) => {
      writer.write_vi64(group)
      writer.write_vi64(object)
    }
    Forward(enabled) =>
      writer.write_byte(if enabled { b'\x01' } else { b'\x00' })
    IncludeProperties(enabled) =>
      writer.write_byte(if enabled { b'\x01' } else { b'\x00' })
    SubscriberPriority(value) => writer.write_byte(value)
    LocationFilter(filter) =>
      match write_location_filter(writer, filter) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
    GroupOrder(Ascending) => writer.write_byte(b'\x01')
    GroupOrder(Descending) => writer.write_byte(b'\x02')
    FillParameters(inner) => {
      match validate_parameters_scope(inner, ScopeFillParameters) {
        Ok(_) => ()
        Err(error) => return Err(EncodeError::new(error))
      }
      let body = ByteWriter::new(capacity=0)
      match write_parameters(body, inner, limits) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      writer.write_vi64(body.length().to_uint64())
      writer.write_writer(body)
    }
    SubgroupFilter(filter) =>
      match write_range_filter(writer, parameter_subgroup_filter, filter) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
    ObjectIdFilter(filter) =>
      match write_range_filter(writer, parameter_object_id_filter, filter) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
    PriorityFilter(filter) =>
      match write_range_filter(writer, parameter_priority_filter, filter) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
    ObjectPropertyFilter(filter) =>
      match
        write_range_filter(writer, parameter_object_property_filter, filter) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
    TrackPropertyFilter(filter) =>
      match
        write_range_filter(writer, parameter_track_property_filter, filter) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
    TrackNamespacePrefix(value) =>
      match write_namespace(writer, value, limits) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
  }
  Ok(())
}

///|
fn write_parameters(
  writer : ByteWriter,
  parameters : Array[MessageParameter],
  limits : CodecLimits,
) -> Result[Unit, EncodeError] {
  writer.write_vi64(parameters.length().to_uint64())
  let mut previous = 0UL
  let mut first = true
  for parameter in parameters {
    let kind = parameter.kind()
    if kind < previous {
      return Err(EncodeError::new(ParametersOutOfOrder))
    }
    if !first && kind == previous && !parameter_repeatable(kind) {
      return Err(EncodeError::new(DuplicateParameter(kind)))
    }
    writer.write_vi64(kind - previous)
    match write_parameter_value(writer, parameter, limits) {
      Ok(_) => ()
      Err(error) => return Err(error)
    }
    previous = kind
    first = false
  }
  Ok(())
}

///|
fn read_parameter_value(
  input : BytesView,
  offset : Int32,
  end : Int32,
  kind : UInt64,
  wire : ParameterWire,
  allow_fill_parameters : Bool,
  limits : CodecLimits,
) -> Result[(MessageParameter, Int32), DecodeError] {
  match wire {
    VarInt => {
      guard read_vi64_view(input, offset, end) is Some((value, next)) else {
        return Err(
          DecodeError::new(MalformedControlMessage, ParameterField, offset),
        )
      }
      let parameter = if kind == parameter_object_delivery_timeout {
        ObjectDeliveryTimeout(value)
      } else if kind == parameter_rendezvous_timeout {
        RendezvousTimeout(value)
      } else if kind == parameter_subgroup_delivery_timeout {
        SubgroupDeliveryTimeout(value)
      } else if kind == parameter_expires {
        Expires(value)
      } else if kind == parameter_fill_timeout {
        FillTimeout(value)
      } else if kind == parameter_new_group_request {
        NewGroupRequest(value)
      } else {
        return Err(
          DecodeError::new(UnsupportedParameter(kind), ParameterField, offset),
        )
      }
      Ok((parameter, next))
    }
    Byte => {
      if offset >= end {
        return Err(
          DecodeError::new(MalformedControlMessage, ParameterField, offset),
        )
      }
      let value = input[offset]
      let next = offset + 1
      let parameter = if kind == parameter_forward {
        if value > 1 {
          return Err(
            DecodeError::new(
              InvalidParameterValue(kind),
              ParameterField,
              offset,
            ),
          )
        }
        Forward(value != 0)
      } else if kind == parameter_include_properties {
        if value > 1 {
          return Err(
            DecodeError::new(
              InvalidParameterValue(kind),
              ParameterField,
              offset,
            ),
          )
        }
        IncludeProperties(value != 0)
      } else if kind == parameter_group_order {
        if value == 1 {
          GroupOrder(Ascending)
        } else if value == 2 {
          GroupOrder(Descending)
        } else {
          return Err(
            DecodeError::new(
              InvalidParameterValue(kind),
              ParameterField,
              offset,
            ),
          )
        }
      } else if kind == parameter_subscriber_priority {
        SubscriberPriority(value)
      } else {
        return Err(
          DecodeError::new(UnsupportedParameter(kind), ParameterField, offset),
        )
      }
      Ok((parameter, next))
    }
    AuthToken => {
      guard read_vi64_view(input, offset, end) is Some((length, value_start)) else {
        return Err(
          DecodeError::new(MalformedControlMessage, ParameterField, offset),
        )
      }
      if length > (end - value_start).to_uint64() {
        return Err(
          DecodeError::new(MalformedControlMessage, ParameterField, offset),
        )
      }
      let value_end = value_start + length.to_int()
      match
        read_auth_token_view(input, value_start, value_end, ParameterField) {
        Ok((token, consumed)) =>
          if consumed != value_end {
            Err(
              DecodeError::new(
                InvalidAuthTokenStructure,
                ParameterField,
                consumed,
              ),
            )
          } else {
            Ok((AuthorizationToken(token), value_end))
          }
        Err(error) => Err(error)
      }
    }
    Location => {
      guard read_vi64_view(input, offset, end) is Some((group, after_group)) else {
        return Err(
          DecodeError::new(MalformedControlMessage, ParameterField, offset),
        )
      }
      guard read_vi64_view(input, after_group, end) is Some((object, next)) else {
        return Err(
          DecodeError::new(MalformedControlMessage, ParameterField, after_group),
        )
      }
      Ok((LargestObject(group, object), next))
    }
    LocationFilter => {
      let (filter, next) = match read_location_filter(input, offset, end) {
        Ok(value) => value
        Err(error) => return Err(error)
      }
      Ok((LocationFilter(filter), next))
    }
    FillParameters => {
      if !allow_fill_parameters {
        return Err(
          DecodeError::new(InvalidParameterScope(kind), ParameterField, offset),
        )
      }
      let (body, next) = match
        read_bytes_view(input, offset, end, ParameterField) {
        Ok(value) => value
        Err(error) => return Err(error)
      }
      let body_start = next - body.length()
      let (inner, consumed) = match
        read_parameters_at(body, 0, body.length(), false, limits) {
        Ok(value) => value
        Err(error) =>
          return Err(
            DecodeError::new(
              error.cause(),
              ParameterField,
              body_start + error.offset,
            ),
          )
      }
      if consumed != body.length() {
        return Err(
          DecodeError::new(MalformedControlMessage, ParameterField, body_start),
        )
      }
      match validate_parameters_scope(inner, ScopeFillParameters) {
        Ok(_) => ()
        Err(error) =>
          return Err(DecodeError::new(error, ParameterField, body_start))
      }
      Ok((FillParameters(inner), next))
    }
    RangeFilter | PriorityRangeFilter | PropertyRangeFilter => {
      let (filter, next) = match read_range_filter(input, offset, end, kind) {
        Ok(value) => value
        Err(error) => return Err(error)
      }
      let parameter = if kind == parameter_subgroup_filter {
        SubgroupFilter(filter)
      } else if kind == parameter_object_id_filter {
        ObjectIdFilter(filter)
      } else if kind == parameter_priority_filter {
        PriorityFilter(filter)
      } else if kind == parameter_object_property_filter {
        ObjectPropertyFilter(filter)
      } else if kind == parameter_track_property_filter {
        TrackPropertyFilter(filter)
      } else {
        return Err(
          DecodeError::new(UnsupportedParameter(kind), ParameterField, offset),
        )
      }
      Ok((parameter, next))
    }
    NamespacePrefix => {
      let (track_namespace, next) = match
        read_track_namespace_at(input, offset, end, limits) {
        Ok(value) => value
        Err(error) => return Err(error)
      }
      Ok((TrackNamespacePrefix(track_namespace), next))
    }
  }
}

///|
fn read_parameters_at(
  input : BytesView,
  offset : Int32,
  end : Int32,
  allow_fill_parameters : Bool,
  limits : CodecLimits,
) -> Result[(Array[MessageParameter], Int32), DecodeError] {
  guard read_vi64_view(input, offset, end) is Some((count, first_next)) else {
    return Err(
      DecodeError::new(MalformedControlMessage, ParameterField, offset),
    )
  }
  if count > (end - first_next).to_uint64() {
    return Err(
      DecodeError::new(MalformedControlMessage, ParameterField, offset),
    )
  }
  let parameters : Array[MessageParameter] = []
  let mut previous = 0UL
  let mut next = first_next
  for i in 0..<count.to_int() {
    guard read_vi64_view(input, next, end) is Some((delta, after_delta)) else {
      return Err(
        DecodeError::new(MalformedControlMessage, ParameterField, next),
      )
    }
    if delta > max_vi64_value - previous {
      return Err(
        DecodeError::new(MalformedControlMessage, ParameterField, next),
      )
    }
    let kind = previous + delta
    if i > 0 && delta == 0 && !parameter_repeatable(kind) {
      return Err(
        DecodeError::new(DuplicateParameter(kind), ParameterField, next),
      )
    }
    let meta = match parameter_meta(kind) {
      Some(value) => value
      None =>
        return Err(
          DecodeError::new(
            UnsupportedParameter(kind),
            ParameterField,
            after_delta,
          ),
        )
    }
    let (parameter, after_value) = match
      read_parameter_value(
        input,
        after_delta,
        end,
        kind,
        meta.wire,
        allow_fill_parameters,
        limits,
      ) {
      Ok(value) => value
      Err(error) => return Err(error)
    }
    parameters.push(parameter)
    previous = kind
    next = after_value
  }
  Ok((parameters, next))
}

///|
fn read_namespace_fields_at(
  input : BytesView,
  offset : Int32,
  end : Int32,
  count : UInt64,
  field : DecodeField,
  limits : CodecLimits,
) -> Result[(Array[Bytes], Int32, Int32), DecodeError] {
  let fields : Array[Bytes] = []
  let mut total = 0
  let mut next = offset
  for _ in 0..<count.to_int() {
    guard read_vi64_view(input, next, end) is Some((length, after_length)) else {
      return Err(DecodeError::new(MalformedControlMessage, field, next))
    }
    if length == 0UL {
      return Err(DecodeError::new(InvalidTrackName, field, next))
    }
    if length > (end - after_length).to_uint64() {
      return Err(DecodeError::new(MalformedControlMessage, field, next))
    }
    let field_end = after_length + length.to_int()
    let value = input[after_length:field_end].to_owned()
    total += value.length()
    if total > track_name_bytes_limit(limits) {
      return Err(DecodeError::new(InvalidTrackName, field, next))
    }
    fields.push(value)
    next = field_end
  }
  Ok((fields, total, next))
}

///|
fn read_track_at(
  input : BytesView,
  offset : Int32,
  end : Int32,
  limits : CodecLimits,
) -> Result[(TrackName, Int32), DecodeError] {
  guard read_vi64_view(input, offset, end) is Some((field_count, first_next)) else {
    return Err(
      DecodeError::new(MalformedControlMessage, TrackNameField, offset),
    )
  }
  if field_count > track_namespace_fields_limit(limits).to_uint64() {
    return Err(DecodeError::new(InvalidTrackName, TrackNameField, offset))
  }
  let (namespace_fields, total, next) = match
    read_namespace_fields_at(
      input,
      first_next,
      end,
      field_count,
      TrackNameField,
      limits,
    ) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  let (name, name_end) = match
    read_bytes_view(input, next, end, TrackNameField) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  if total + name.length() > track_name_bytes_limit(limits) {
    return Err(DecodeError::new(InvalidTrackName, TrackNameField, next))
  }
  Ok(({ namespace_fields, name, }, name_end))
}

///|
fn read_track_namespace_at(
  input : BytesView,
  offset : Int32,
  end : Int32,
  limits : CodecLimits,
) -> Result[(TrackNamespace, Int32), DecodeError] {
  guard read_vi64_view(input, offset, end) is Some((count, first_next)) else {
    return Err(
      DecodeError::new(MalformedControlMessage, TrackNamespaceField, offset),
    )
  }
  if count > track_namespace_fields_limit(limits).to_uint64() {
    return Err(DecodeError::new(InvalidTrackName, TrackNamespaceField, offset))
  }
  let (fields, _, next) = match
    read_namespace_fields_at(
      input,
      first_next,
      end,
      count,
      TrackNamespaceField,
      limits,
    ) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  Ok(({ fields, }, next))
}

///|
fn read_reason_at(
  input : BytesView,
  offset : Int32,
  end : Int32,
  limits : CodecLimits,
) -> Result[(Bytes, Int32), DecodeError] {
  let (reason, next) = match read_bytes_view(input, offset, end, ReasonField) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  if reason.length() > reason_length_limit(limits) {
    return Err(DecodeError::new(MalformedControlMessage, ReasonField, offset))
  }
  Ok((reason, next))
}

///|
/// Writes a length-prefixed Track Name byte string with the same
/// \`max_track_name_bytes\` limit as a Full Track Name, shared by PUBLISH_SKIPPED
/// and Track Name fields.
fn write_track_name_bytes(
  writer : ByteWriter,
  name : Bytes,
  limits : CodecLimits,
) -> Result[Unit, EncodeError] {
  if name.length() > track_name_bytes_limit(limits) {
    return Err(EncodeError::new(InvalidTrackName))
  }
  writer.write_vi64(name.length().to_uint64())
  writer.write_bytes(name)
  Ok(())
}

///|
/// Reads a length-prefixed Track Name byte string, applying the same
/// \`max_track_name_bytes\` limit as a Full Track Name.
fn read_track_name_bytes(
  input : BytesView,
  offset : Int32,
  end : Int32,
  field : DecodeField,
  limits : CodecLimits,
) -> Result[(Bytes, Int32), DecodeError] {
  let (name, next) = match read_bytes_view(input, offset, end, field) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  if name.length() > track_name_bytes_limit(limits) {
    return Err(DecodeError::new(InvalidTrackName, field, offset))
  }
  Ok((name, next))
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
pub extend MessageParameter with Debug::{to_repr}

///|
pub extend MessageParameter with Eq::{equal, not_equal}
