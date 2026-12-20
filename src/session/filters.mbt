///|
priv struct ResolvedRangeFilterClause {
  kind : UInt64
  property_type : UInt64?
  ranges : FixedArray[@moq_core.FilterSpan]
}

///|
priv struct ResolvedRangeFilterSet {
  set_id : Byte
  clauses : Array[ResolvedRangeFilterClause]
}

///|
priv struct ResolvedRangeFilters {
  object_sets : Array[ResolvedRangeFilterSet]
  track_sets : Array[ResolvedRangeFilterSet]
  default_publisher_priority : Byte
}

///|
let draft22_default_publisher_priority : Byte = 128

///|
fn default_publisher_priority(track_properties : Bytes) -> Byte {
  match @protocol.find_track_property_varint(track_properties, 0x0eUL) {
    Ok(Some(value)) if value <= 255UL => value.to_byte()
    _ => draft22_default_publisher_priority
  }
}

///|
fn range_filter_parameter(kind : UInt64) -> Bool {
  @moq_core.range_filter_kind_valid(kind)
}

///|
fn filter_spans_from_protocol(
  ranges : Array[@protocol.PropertyRange],
) -> FixedArray[@moq_core.FilterSpan] {
  let result = FixedArray::make(ranges.length(), @moq_core.FilterSpan::{
    start: 0UL,
    end: None,
  })
  for i = 0; i < ranges.length(); i = i + 1 {
    let range = ranges[i]
    result[i] = { start: range.start, end: range.end, }
  }
  result
}

///|
fn fixed_filter_spans(
  spans : Array[@moq_core.FilterSpan],
) -> FixedArray[@moq_core.FilterSpan] {
  let result = FixedArray::make(spans.length(), @moq_core.FilterSpan::{
    start: 0UL,
    end: None,
  })
  for i = 0; i < spans.length(); i = i + 1 {
    result[i] = spans[i]
  }
  result
}

///|
fn fixed_clause_specs(
  clauses : Array[@moq_core.FilterClauseSpec],
) -> FixedArray[@moq_core.FilterClauseSpec] {
  let result = FixedArray::make(clauses.length(), @moq_core.FilterClauseSpec::{
    kind: 0UL,
    is_range_filter: false,
    set_id: None,
    property_type: None,
    range_start: 0,
    range_count: 0,
  })
  for i = 0; i < clauses.length(); i = i + 1 {
    result[i] = clauses[i]
  }
  result
}

///|
fn fixed_varint_values(values : Array[UInt64]) -> FixedArray[UInt64] {
  let result = FixedArray::make(values.length(), 0UL)
  for i = 0; i < values.length(); i = i + 1 {
    result[i] = values[i]
  }
  result
}

///|
fn filter_range_budget(max_ranges : UInt64) -> Int32 {
  if max_ranges > 2147483647UL {
    2147483647
  } else {
    max_ranges.to_int()
  }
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
      ranges: filter_spans_from_protocol(filter.ranges),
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
  ranges : FixedArray[@moq_core.FilterSpan],
) -> Bool {
  let values = match
    @protocol.property_varint_values(properties, property_type) {
    Some(values) => Some(fixed_varint_values(values))
    None => None
  }
  @moq_core.property_values_match_spans(values, ranges)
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
  let priority = @moq_core.selected_publisher_priority(
    match publisher_priority {
      Some(value) => Some(value.to_uint64())
      None => None
    },
    self.default_publisher_priority.to_uint64(),
  )
  let set_matches = FixedArray::make(self.object_sets.length(), false)
  for i = 0; i < self.object_sets.length(); i = i + 1 {
    let clauses = self.object_sets[i].clauses
    let clause_matches = FixedArray::make(clauses.length(), false)
    for j = 0; j < clauses.length(); j = j + 1 {
      let clause = clauses[j]
      let matches = match clause.kind {
        0x25UL =>
          @moq_core.optional_value_in_filter_spans(subgroup_id, clause.ranges)
        0x26UL => @moq_core.value_in_filter_spans(object_id, clause.ranges)
        0x27UL => @moq_core.value_in_filter_spans(priority, clause.ranges)
        0x28UL =>
          match clause.property_type {
            Some(property_type) =>
              property_values_match(properties, property_type, clause.ranges)
            None => false
          }
        _ => true
      }
      clause_matches[j] = matches
    }
    set_matches[i] = @moq_core.clauses_match(clause_matches)
  }
  @moq_core.any_set_matches(set_matches)
}

///|
fn ResolvedRangeFilters::allows_track(
  self : ResolvedRangeFilters,
  track_properties : Bytes,
) -> Bool {
  if self.track_sets.is_empty() {
    return true
  }
  let set_matches = FixedArray::make(self.track_sets.length(), false)
  for i = 0; i < self.track_sets.length(); i = i + 1 {
    let clauses = self.track_sets[i].clauses
    let clause_matches = FixedArray::make(clauses.length(), false)
    for j = 0; j < clauses.length(); j = j + 1 {
      let clause = clauses[j]
      let matches = match clause.property_type {
        Some(property_type) =>
          property_values_match(track_properties, property_type, clause.ranges)
        None => false
      }
      clause_matches[j] = matches
    }
    set_matches[i] = @moq_core.clauses_match(clause_matches)
  }
  @moq_core.any_set_matches(set_matches)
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
fn range_filters_invalid(
  parameters : Array[@protocol.MessageParameter],
  max_ranges : UInt64,
) -> Bool {
  let clauses : Array[@moq_core.FilterClauseSpec] = []
  let flat_spans : Array[@moq_core.FilterSpan] = []
  for parameter in parameters {
    if !range_filter_parameter(parameter.kind) {
      continue
    }
    match parameter.value {
      RangeFilter(filter) => {
        let start = flat_spans.length()
        for range in filter.ranges {
          flat_spans.push({ start: range.start, end: range.end, })
        }
        clauses.push({
          kind: parameter.kind,
          is_range_filter: true,
          set_id: match filter.set_id {
            Some(value) => Some(value.to_uint64())
            None => None
          },
          property_type: filter.property_type,
          range_start: start,
          range_count: flat_spans.length() - start,
        })
      }
      _ =>
        clauses.push({
          kind: parameter.kind,
          is_range_filter: false,
          set_id: None,
          property_type: None,
          range_start: flat_spans.length(),
          range_count: 0,
        })
    }
  }
  @moq_core.range_filters_invalid_spec(
    fixed_clause_specs(clauses),
    fixed_filter_spans(flat_spans),
    filter_range_budget(max_ranges),
  )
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
