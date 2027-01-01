///|
#warnings("-missing_doc")
pub let track_property_object_delivery_timeout : UInt64 = track_property_object_delivery_timeout_kind

///|
#warnings("-missing_doc")
pub let track_property_max_cache_duration : UInt64 = track_property_max_cache_duration_kind

///|
#warnings("-missing_doc")
pub let track_property_subgroup_delivery_timeout : UInt64 = track_property_subgroup_delivery_timeout_kind

///|
#warnings("-missing_doc")
pub let track_property_default_publisher_priority : UInt64 = track_property_default_publisher_priority_kind

///|
#warnings("-missing_doc")
pub let track_property_default_publisher_group_order : UInt64 = track_property_default_publisher_group_order_kind

///|
#warnings("-missing_doc")
pub let track_property_dynamic_groups : UInt64 = track_property_dynamic_groups_kind

///|
/// Default Publisher Priority (Draft 22 §10.5) and Subscriber Priority
/// (§5.1.1) when the value is omitted: 128.
pub let default_priority : Byte = 128

///|
/// Returns DEFAULT_PUBLISHER_PRIORITY (0x0E, Draft 22 §10.5) as a byte, or
/// `default_priority` (128) when the Track Property is absent. A malformed
/// property list or a value above 255 is an error, consistent with
/// `default_publisher_group_order`.
pub fn default_publisher_priority(
  track_properties : Bytes,
) -> Result[Byte, DecodeError] {
  match
    find_track_property_varint_at(
      track_properties, track_property_default_publisher_priority,
    ) {
    Err(error) => Err(error)
    Ok(None) => Ok(default_priority)
    Ok(Some((value, offset))) =>
      if value <= 255UL {
        Ok(value.to_byte())
      } else {
        Err(
          DecodeError::new(
            InvalidTrackProperties,
            ObjectPropertiesField,
            offset,
          ),
        )
      }
  }
}

///|
/// Returns DEFAULT_PUBLISHER_GROUP_ORDER (0x22, Draft 22 §10.5) as a
/// `FetchGroupOrder`, or `None` when the Track Property is absent. Only 1
/// (Ascending) and 2 (Descending) are valid; any other value or a malformed
/// property list is an error (PROTOCOL_VIOLATION when received). Errors report
/// the byte offset of the offending value within `properties`.
pub fn default_publisher_group_order(
  properties : Bytes,
) -> Result[FetchGroupOrder?, DecodeError] {
  match
    find_track_property_varint_at(
      properties, track_property_default_publisher_group_order,
    ) {
    Err(error) => Err(error)
    Ok(None) => Ok(None)
    Ok(Some((1UL, _))) => Ok(Some(Ascending))
    Ok(Some((2UL, _))) => Ok(Some(Descending))
    Ok(Some((_, offset))) =>
      Err(
        DecodeError::new(InvalidTrackProperties, ObjectPropertiesField, offset),
      )
  }
}

///|
/// Resolves the effective Group Order: an explicit GROUP_ORDER parameter wins,
/// then the DEFAULT_PUBLISHER_GROUP_ORDER Track Property, then Ascending.
/// Callers implementing a FETCH (§9.20.8) pass empty track properties because
/// an omitted GROUP_ORDER on FETCH defaults to Ascending.
pub fn effective_group_order(
  parameters : Array[MessageParameter],
  track_properties : Bytes,
) -> Result[FetchGroupOrder, DecodeError] {
  let property_order = match default_publisher_group_order(track_properties) {
    Err(error) => return Err(error)
    Ok(value) => value
  }
  for parameter in parameters {
    if parameter is GroupOrder(order) {
      return Ok(order)
    }
  }
  match property_order {
    Some(order) => Ok(order)
    None => Ok(Ascending)
  }
}
