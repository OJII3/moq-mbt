///|
/// One resolved Range Filter clause. Ranges are OR'd within a clause.
priv struct ResolvedRangeFilterClause {
  /// SUBGROUP_FILTER, OBJECTID_FILTER, PRIORITY_FILTER, or a property filter.
  kind : UInt64
  property_type : UInt64?
  ranges : Array[@protocol.PropertyRange]
}

///|
/// Clauses that share a SetID are AND'd. Distinct SetIDs are OR'd.
priv struct ResolvedRangeFilterSet {
  set_id : Byte
  clauses : Array[ResolvedRangeFilterClause]
}

///|
/// Publisher-side view of the Range Filters on one subscription. Object
/// filters select Objects; Track filters select Tracks for SUBSCRIBE_TRACKS.
priv struct ResolvedRangeFilters {
  object_sets : Array[ResolvedRangeFilterSet]
  track_sets : Array[ResolvedRangeFilterSet]
  default_publisher_priority : Byte
}

///|
/// The default Publisher Priority used when an Object omits its priority.
fn default_publisher_priority(track_properties : Bytes) -> Byte {
  match @protocol.find_track_property_varint(track_properties, 0x0eUL) {
    Ok(Some(value)) if value <= 255UL => value.to_byte()
    _ => 128
  }
}

///|
fn range_filter_parameter(kind : UInt64) -> Bool {
  kind >= 0x25UL && kind <= 0x29UL
}

///|
fn value_in_ranges(
  value : UInt64,
  ranges : Array[@protocol.PropertyRange],
) -> Bool {
  for range in ranges {
    if value < range.start {
      continue
    }
    match range.end {
      Some(end) => if value <= end { return true }
      None => return true
    }
  }
  false
}

///|
fn append_filter_clause(
  sets : Array[ResolvedRangeFilterSet],
  set_id : Byte,
  clause : ResolvedRangeFilterClause,
) -> Unit {
  for set in sets {
    if set.set_id == set_id {
      set.clauses.push(clause)
      return
    }
  }
  sets.push({ set_id, clauses: [clause], })
}

///|
/// Resolve the active Range Filters in `parameters`. A zero-length filter
/// removes that filter and contributes no clause.
fn resolve_range_filters(
  parameters : Array[@protocol.MessageParameter],
  track_properties : Bytes,
) -> ResolvedRangeFilters? {
  let object_sets : Array[ResolvedRangeFilterSet] = []
  let track_sets : Array[ResolvedRangeFilterSet] = []
  for parameter in parameters {
    if !range_filter_parameter(parameter.kind) {
      continue
    }
    guard parameter.value is RangeFilter(filter) else { continue }
    guard filter.set_id is Some(set_id) else { continue }
    let clause = ResolvedRangeFilterClause::{
      kind: parameter.kind,
      property_type: filter.property_type,
      ranges: filter.ranges,
    }
    if parameter.kind == 0x29UL {
      append_filter_clause(track_sets, set_id, clause)
    } else {
      append_filter_clause(object_sets, set_id, clause)
    }
  }
  if object_sets.is_empty() && track_sets.is_empty() {
    return None
  }
  Some({
    object_sets,
    track_sets,
    default_publisher_priority: default_publisher_priority(track_properties),
  })
}

///|
fn property_values_match(
  properties : Bytes,
  property_type : UInt64,
  ranges : Array[@protocol.PropertyRange],
) -> Bool {
  match @protocol.property_varint_values(properties, property_type) {
    Some(values) =>
      for value in values {
        if value_in_ranges(value, ranges) {
          return true
        }
      }
    None => ()
  }
  false
}

///|
fn ResolvedRangeFilters::allows_object(
  self : ResolvedRangeFilters,
  subgroup_id : UInt64?,
  object_id : UInt64,
  publisher_priority : Byte?,
  properties : Bytes,
) -> Bool {
  if self.object_sets.is_empty() {
    return true
  }
  let priority = match publisher_priority {
    Some(value) => value
    None => self.default_publisher_priority
  }
  for set in self.object_sets {
    let mut allowed = true
    for clause in set.clauses {
      let matches = match clause.kind {
        0x25UL =>
          match subgroup_id {
            Some(value) => value_in_ranges(value, clause.ranges)
            None => false
          }
        0x26UL => value_in_ranges(object_id, clause.ranges)
        0x27UL => value_in_ranges(priority.to_uint64(), clause.ranges)
        0x28UL =>
          match clause.property_type {
            Some(property_type) =>
              property_values_match(properties, property_type, clause.ranges)
            None => false
          }
        _ => true
      }
      if !matches {
        allowed = false
      }
    }
    if allowed {
      return true
    }
  }
  false
}

///|
fn ResolvedRangeFilters::allows_track(
  self : ResolvedRangeFilters,
  track_properties : Bytes,
) -> Bool {
  if self.track_sets.is_empty() {
    return true
  }
  for set in self.track_sets {
    let mut allowed = true
    for clause in set.clauses {
      let matches = match clause.property_type {
        Some(property_type) =>
          property_values_match(track_properties, property_type, clause.ranges)
        None => false
      }
      if !matches {
        allowed = false
      }
    }
    if allowed {
      return true
    }
  }
  false
}

///|
fn priority_range_invalid(start : UInt64, end : UInt64?) -> Bool {
  if start > 255UL {
    return true
  }
  match end {
    Some(value) => value > 255UL
    None => false
  }
}

///|
fn subscription_has_range_filter_update(
  parameters : Array[@protocol.MessageParameter],
) -> Bool {
  for parameter in parameters {
    if range_filter_parameter(parameter.kind) {
      return true
    }
  }
  false
}

///|
/// Validate Range Filters before sending or accepting them. `true` means the
/// parameters are invalid for the negotiated Range budget.
fn range_filters_invalid(
  parameters : Array[@protocol.MessageParameter],
  max_ranges : UInt64,
) -> Bool {
  let seen : Array[(UInt64, Byte, UInt64?)] = []
  let mut total = 0UL
  for parameter in parameters {
    if !range_filter_parameter(parameter.kind) {
      continue
    }
    let filter = match parameter.value {
      RangeFilter(value) => value
      _ => return true
    }
    let set_id = match filter.set_id {
      Some(value) => value
      None => {
        if !filter.ranges.is_empty() {
          return true
        }
        continue
      }
    }
    let property_type = match parameter.kind {
      0x28UL | 0x29UL =>
        match filter.property_type {
          Some(value) if (value & 1UL) == 0UL => Some(value)
          _ => return true
        }
      _ =>
        match filter.property_type {
          Some(_) => return true
          None => None
        }
    }
    let key = (parameter.kind, set_id, property_type)
    if seen.contains(key) {
      return true
    }
    seen.push(key)
    for range in filter.ranges {
      match range.end {
        Some(end) => if end < range.start { return true }
        None => ()
      }
      if parameter.kind == 0x27UL &&
        priority_range_invalid(range.start, range.end) {
        return true
      }
      total = total + 1UL
    }
  }
  total > max_ranges
}

///|
fn setup_max_filter_ranges(setup : @protocol.Setup) -> UInt64 {
  let mut result = 0UL
  for option in setup.options {
    if option.kind == 0x06UL {
      match option.value {
        Integer(value) => result = value
        Data(_) => ()
      }
    }
  }
  result
}
