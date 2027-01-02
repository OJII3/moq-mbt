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
/// Immutable Properties (0x0B, Draft 22 §10.7), valid as a Track or Object
/// Property.
#warnings("-missing_doc")
pub let property_immutable_properties : UInt64 = property_immutable_properties_kind

///|
/// Prior Group ID Gap (0x3C, Draft 22 §10.8), an Object Property only.
#warnings("-missing_doc")
pub let object_property_prior_group_id_gap : UInt64 = object_property_prior_group_id_gap_kind

///|
/// Prior Object ID Gap (0x3E, Draft 22 §10.9), an Object Property only.
#warnings("-missing_doc")
pub let object_property_prior_object_id_gap : UInt64 = object_property_prior_object_id_gap_kind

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
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Byte, DecodeError] {
  match
    find_track_property_varint_at(
      track_properties, track_property_default_publisher_priority, limits,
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
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[FetchGroupOrder?, DecodeError] {
  match
    find_track_property_varint_at(
      properties, track_property_default_publisher_group_order, limits,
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
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[FetchGroupOrder, DecodeError] {
  let property_order = match
    default_publisher_group_order(track_properties, limits~) {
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

///|
/// Returns the raw nested Key-Value-Pair bytes of Immutable Properties (0x0B,
/// Draft 22 §10.7), or None when the property is absent. Errors report a
/// duplicate or nested Immutable Properties, or a nested list that cannot be
/// parsed.
pub fn immutable_properties(
  properties : Bytes,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Bytes?, DecodeError] {
  let mut found : Bytes? = None
  match
    walk_properties(
      properties,
      fn(kind, value, _offset) {
        if kind == property_immutable_properties_kind {
          match value {
            Blob(start, end) => found = Some(properties[start:end].to_owned())
            VarInt(_) => ()
          }
        }
        false
      },
      limits,
    ) {
    Err(error) => Err(error)
    Ok(_) => Ok(found)
  }
}

///|
fn prior_gap_property_at(
  properties : Bytes,
  wanted : UInt64,
  cause : CodecError,
  limits : CodecLimits,
) -> Result[(UInt64, Int32)?, DecodeError] {
  let mut first : (UInt64, Int32)? = None
  let mut failure : DecodeError? = None
  match
    walk_properties(
      properties,
      fn(kind, value, offset) {
        if kind == wanted && failure is None {
          match value {
            VarInt(number) =>
              match first {
                None => first = Some((number, offset))
                Some(_) =>
                  failure = Some(
                    DecodeError::new(cause, ObjectPropertiesField, offset),
                  )
              }
            Blob(_, _) =>
              failure = Some(
                DecodeError::new(cause, ObjectPropertiesField, offset),
              )
          }
        }
        false
      },
      limits,
    ) {
    Err(error) => Err(error)
    Ok(_) =>
      match failure {
        Some(error) => Err(error)
        None => Ok(first)
      }
  }
}

///|
/// Returns Prior Group ID Gap (0x3C, Draft 22 §10.8) found in either the
/// mutable properties or Immutable Properties, or None when absent. Errors
/// report more than one instance, a non-varint value, or a malformed list.
pub fn prior_group_id_gap(
  properties : Bytes,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[UInt64?, DecodeError] {
  match
    prior_gap_property_at(
      properties,
      object_property_prior_group_id_gap_kind,
      MalformedPriorGroupIdGap,
      limits,
    ) {
    Err(error) => Err(error)
    Ok(Some((value, _))) => Ok(Some(value))
    Ok(None) => Ok(None)
  }
}

///|
/// Returns Prior Object ID Gap (0x3E, Draft 22 §10.9) found in either the
/// mutable properties or Immutable Properties, or None when absent. Errors
/// report more than one instance, a non-varint value, or a malformed list.
pub fn prior_object_id_gap(
  properties : Bytes,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[UInt64?, DecodeError] {
  match
    prior_gap_property_at(
      properties,
      object_property_prior_object_id_gap_kind,
      MalformedPriorObjectIdGap,
      limits,
    ) {
    Err(error) => Err(error)
    Ok(Some((value, _))) => Ok(Some(value))
    Ok(None) => Ok(None)
  }
}

///|
/// Checks the §10.8/§10.9 condition that Prior Group ID Gap does not exceed
/// the Group ID and Prior Object ID Gap does not exceed the Object ID.
pub fn validate_prior_gap_values(
  properties : Bytes,
  group_id : UInt64,
  object_id : UInt64,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Unit, DecodeError] {
  match
    prior_gap_property_at(
      properties,
      object_property_prior_group_id_gap_kind,
      MalformedPriorGroupIdGap,
      limits,
    ) {
    Err(error) => return Err(error)
    Ok(Some((gap, offset))) =>
      if gap > group_id {
        return Err(
          DecodeError::new(
            MalformedPriorGroupIdGap,
            ObjectPropertiesField,
            offset,
          ),
        )
      }
    Ok(None) => ()
  }
  match
    prior_gap_property_at(
      properties,
      object_property_prior_object_id_gap_kind,
      MalformedPriorObjectIdGap,
      limits,
    ) {
    Err(error) => return Err(error)
    Ok(Some((gap, offset))) =>
      if gap > object_id {
        return Err(
          DecodeError::new(
            MalformedPriorObjectIdGap,
            ObjectPropertiesField,
            offset,
          ),
        )
      }
    Ok(None) => ()
  }
  Ok(())
}

///|
/// Summary of an Object Property list after `validate_object_property_values`.
/// Absent Immutable Properties and Prior Gaps are `None`.
pub struct ObjectPropertyInfo {
  immutable : Bytes?
  group_gap : UInt64?
  object_gap : UInt64?
}

///|
/// Raw nested Key-Value-Pair bytes of Immutable Properties (0x0B), or `None`
/// when absent.
pub fn ObjectPropertyInfo::immutable_properties(
  self : ObjectPropertyInfo,
) -> Bytes? {
  self.immutable
}

///|
/// Prior Group ID Gap (0x3C) value, or `None` when absent.
pub fn ObjectPropertyInfo::prior_group_id_gap(
  self : ObjectPropertyInfo,
) -> UInt64? {
  self.group_gap
}

///|
/// Prior Object ID Gap (0x3E) value, or `None` when absent.
pub fn ObjectPropertyInfo::prior_object_id_gap(
  self : ObjectPropertyInfo,
) -> UInt64? {
  self.object_gap
}

///|
/// Validates one Object Property list (mutable and Immutable Properties) in a
/// single walk and returns its summary. In order, rejects: structural errors
/// and nested/duplicate Immutable Properties; Mandatory Track Property kinds
/// (0x4000-0x7FFF) at offset 0; malformed or duplicate Prior Group/Object ID
/// Gaps; then Prior Gaps larger than `group_id` or `object_id` (Draft 22
/// §10.8-§10.9). Errors carry the same causes and offsets as the individual
/// property helpers.
pub fn validate_object_property_values(
  properties : Bytes,
  group_id : UInt64,
  object_id : UInt64,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[ObjectPropertyInfo, DecodeError] {
  validate_object_property_values_inner(
    properties, group_id, object_id, true, limits,
  )
}

///|
/// Same validation as `validate_object_property_values` without materializing
/// the summary, for callers that only need the validation result.
fn validate_object_property_values_only(
  properties : Bytes,
  group_id : UInt64,
  object_id : UInt64,
  limits : CodecLimits,
) -> Result[Unit, DecodeError] {
  match
    validate_object_property_values_inner(
      properties, group_id, object_id, false, limits,
    ) {
    Ok(_) => Ok(())
    Err(error) => Err(error)
  }
}

///|
fn validate_object_property_values_inner(
  properties : Bytes,
  group_id : UInt64,
  object_id : UInt64,
  capture_immutable : Bool,
  limits : CodecLimits,
) -> Result[ObjectPropertyInfo, DecodeError] {
  let mut immutable : Bytes? = None
  let mut mandatory = false
  let mut group_first : (UInt64, Int32)? = None
  let mut group_error : DecodeError? = None
  let mut object_first : (UInt64, Int32)? = None
  let mut object_error : DecodeError? = None
  match
    walk_properties(
      properties,
      fn(kind, value, offset) {
        if capture_immutable && kind == property_immutable_properties_kind {
          match value {
            Blob(start, end) =>
              immutable = Some(properties[start:end].to_owned())
            VarInt(_) => ()
          }
        }
        if kind >= track_property_mandatory_min &&
          kind <= track_property_mandatory_max {
          mandatory = true
        }
        if kind == object_property_prior_group_id_gap_kind &&
          group_error is None {
          match value {
            VarInt(number) =>
              match group_first {
                None => group_first = Some((number, offset))
                Some(_) =>
                  group_error = Some(
                    DecodeError::new(
                      MalformedPriorGroupIdGap,
                      ObjectPropertiesField,
                      offset,
                    ),
                  )
              }
            Blob(_, _) =>
              group_error = Some(
                DecodeError::new(
                  MalformedPriorGroupIdGap,
                  ObjectPropertiesField,
                  offset,
                ),
              )
          }
        }
        if kind == object_property_prior_object_id_gap_kind &&
          object_error is None {
          match value {
            VarInt(number) =>
              match object_first {
                None => object_first = Some((number, offset))
                Some(_) =>
                  object_error = Some(
                    DecodeError::new(
                      MalformedPriorObjectIdGap,
                      ObjectPropertiesField,
                      offset,
                    ),
                  )
              }
            Blob(_, _) =>
              object_error = Some(
                DecodeError::new(
                  MalformedPriorObjectIdGap,
                  ObjectPropertiesField,
                  offset,
                ),
              )
          }
        }
        false
      },
      limits,
    ) {
    Err(error) => return Err(error)
    Ok(_) => ()
  }
  if mandatory {
    return Err(
      DecodeError::new(InvalidTrackProperties, ObjectPropertiesField, 0),
    )
  }
  match group_error {
    Some(error) => return Err(error)
    None => ()
  }
  match object_error {
    Some(error) => return Err(error)
    None => ()
  }
  match group_first {
    Some((gap, offset)) =>
      if gap > group_id {
        return Err(
          DecodeError::new(
            MalformedPriorGroupIdGap,
            ObjectPropertiesField,
            offset,
          ),
        )
      }
    None => ()
  }
  match object_first {
    Some((gap, offset)) =>
      if gap > object_id {
        return Err(
          DecodeError::new(
            MalformedPriorObjectIdGap,
            ObjectPropertiesField,
            offset,
          ),
        )
      }
    None => ()
  }
  let group_gap = match group_first {
    Some((value, _)) => Some(value)
    None => None
  }
  let object_gap = match object_first {
    Some((value, _)) => Some(value)
    None => None
  }
  Ok({ immutable, group_gap, object_gap, })
}

///|
/// Rejects any occurrence of `wanted` in Track Properties at its actual value
/// offset, regardless of whether the value is a varint or a blob.
fn reject_track_property_occurrence(
  properties : Bytes,
  wanted : UInt64,
  cause : CodecError,
  limits : CodecLimits,
) -> Result[Unit, DecodeError] {
  let mut found : Int32? = None
  match
    walk_properties(
      properties,
      fn(kind, _value, offset) {
        if kind == wanted {
          found = Some(offset)
          true
        } else {
          false
        }
      },
      limits,
    ) {
    Err(error) => Err(error)
    Ok(_) =>
      match found {
        Some(offset) =>
          Err(DecodeError::new(cause, ObjectPropertiesField, offset))
        None => Ok(())
      }
  }
}

///|
/// Validates Track Properties: well-formed mutable and Immutable Properties,
/// supported DEFAULT_PUBLISHER_PRIORITY/GROUP_ORDER values, and no Object-only
/// Prior Gap properties (Draft 22 §10.7-§10.9).
pub fn validate_track_properties(
  properties : Bytes,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Unit, DecodeError] {
  match
    walk_properties(properties, fn(_kind, _value, _offset) { false }, limits) {
    Err(error) => return Err(error)
    Ok(_) => ()
  }
  match default_publisher_group_order(properties, limits~) {
    Err(error) =>
      return Err(
        DecodeError::new(
          InvalidTrackPropertyValue,
          ObjectPropertiesField,
          error.offset,
        ),
      )
    Ok(_) => ()
  }
  match default_publisher_priority(properties, limits~) {
    Err(error) =>
      return Err(
        DecodeError::new(
          InvalidTrackPropertyValue,
          ObjectPropertiesField,
          error.offset,
        ),
      )
    Ok(_) => ()
  }
  match
    reject_track_property_occurrence(
      properties,
      object_property_prior_group_id_gap,
      MalformedPriorGroupIdGap,
      limits,
    ) {
    Err(error) => return Err(error)
    Ok(_) => ()
  }
  match
    reject_track_property_occurrence(
      properties,
      object_property_prior_object_id_gap,
      MalformedPriorObjectIdGap,
      limits,
    ) {
    Err(error) => return Err(error)
    Ok(_) => ()
  }
  Ok(())
}
