///|
/// One inclusive Range Filter span. `end = None` leaves the span unbounded.
/// Draft 22 §8.6 Range Filter Structure.
#derive(Eq, Debug)
pub(all) struct FilterSpan {
  start : UInt64
  end : UInt64?
}

///|
/// A Range Filter parameter normalized for validation. `is_range_filter` is
/// false when a parameter carries another parameter value. The clause's spans
/// live in the flat `spans` array at
/// `[range_start, range_start + range_count)`.
#derive(Eq, Debug)
pub(all) struct FilterClauseSpec {
  kind : UInt64
  is_range_filter : Bool
  set_id : UInt64?
  property_type : UInt64?
  range_start : Int32
  range_count : Int32
}

///|
fn range_filter_wire_of(kind : UInt64) -> ParameterWire? {
  match parameter_meta(kind) {
    Some(meta) =>
      match meta.wire {
        RangeFilter | PriorityRangeFilter | PropertyRangeFilter =>
          Some(meta.wire)
        _ => None
      }
    None => None
  }
}

///|
/// Whether `kind` is one of the Draft 22 Range Filter parameter types. The set
/// is derived from `parameter_metas`, so adding a parameter type there also
/// updates this predicate.
pub fn range_filter_kind_valid(kind : UInt64) -> Bool {
  range_filter_wire_of(kind) is Some(_)
}

///|
fn filter_property_type_even(value : UInt64) -> Bool {
  value % 2UL == 0UL
}

///|
fn filter_clause_property_type_invalid(c : FilterClauseSpec) -> Bool {
  match range_filter_wire_of(c.kind) {
    Some(PropertyRangeFilter) =>
      match c.property_type {
        Some(value) => !filter_property_type_even(value)
        None => true
      }
    Some(_) =>
      match c.property_type {
        Some(_) => true
        None => false
      }
    None => true
  }
}

///|
fn filter_span_invalid(span : FilterSpan, kind : UInt64) -> Bool {
  if span.end is Some(value) && value < span.start {
    true
  } else if range_filter_wire_of(kind) is Some(PriorityRangeFilter) {
    if span.start > 255UL {
      true
    } else {
      match span.end {
        Some(value) => value > 255UL
        None => false
      }
    }
  } else {
    false
  }
}

///|
fn filter_clause_spans_invalid(
  spans : FixedArray[FilterSpan],
  c : FilterClauseSpec,
) -> Bool {
  let mut invalid = false
  for k = 0; k < c.range_count; k = k + 1 {
    let index = c.range_start + k
    if index < 0 || index >= spans.length() {
      invalid = true
    } else if !invalid && filter_span_invalid(spans[index], c.kind) {
      invalid = true
    }
  }
  invalid
}

///|
fn filter_clause_local_invalid(
  spans : FixedArray[FilterSpan],
  c : FilterClauseSpec,
) -> Bool {
  if !c.is_range_filter {
    true
  } else if !range_filter_kind_valid(c.kind) {
    true
  } else {
    match c.set_id {
      None =>
        match c.property_type {
          None => c.range_count > 0
          Some(_) => true
        }
      Some(_) =>
        if filter_clause_property_type_invalid(c) {
          true
        } else {
          filter_clause_spans_invalid(spans, c)
        }
    }
  }
}

///|
fn filter_clause_same_key(a : FilterClauseSpec, b : FilterClauseSpec) -> Bool {
  match (a.set_id, b.set_id) {
    (Some(sa), Some(sb)) => {
      let same_property_type = match a.property_type {
        None =>
          match b.property_type {
            None => true
            Some(_) => false
          }
        Some(x) =>
          match b.property_type {
            Some(y) => x == y
            None => false
          }
      }
      a.kind == b.kind && sa == sb && same_property_type
    }
    _ => false
  }
}

///|
/// Validates Range Filter parameters per Draft 22 §8.6 and §9.20.10-§9.20.14:
/// clause structure, priority span bounds, duplicate set/property keys, and the
/// total span budget `max_ranges`. Returns true when any rule is violated.
pub fn range_filter_spec_invalid(
  clauses : FixedArray[FilterClauseSpec],
  spans : FixedArray[FilterSpan],
  max_ranges : Int32,
) -> Bool {
  let mut invalid = false
  for i = 0; i < clauses.length(); i = i + 1 {
    if !invalid && filter_clause_local_invalid(spans, clauses[i]) {
      invalid = true
    }
  }
  if !invalid {
    for i = 0; i < clauses.length(); i = i + 1 {
      for j = 0; j < i; j = j + 1 {
        if !invalid && filter_clause_same_key(clauses[i], clauses[j]) {
          invalid = true
        }
      }
    }
  }
  if invalid {
    true
  } else {
    spans.length() > max_ranges
  }
}

///|
/// The publisher priority selected for filtering: an explicit publisher
/// priority wins, otherwise the default publisher priority applies.
pub fn selected_publisher_priority(
  priority : UInt64?,
  default_priority : UInt64,
) -> UInt64 {
  match priority {
    Some(value) => value
    None => default_priority
  }
}

///|
fn filter_span_match(value : UInt64, span : FilterSpan) -> Bool {
  if value < span.start {
    false
  } else {
    match span.end {
      Some(limit) => value <= limit
      None => true
    }
  }
}

///|
/// Whether `value` falls inside any inclusive span.
pub fn value_in_filter_spans(
  value : UInt64,
  spans : FixedArray[FilterSpan],
) -> Bool {
  let mut matched = false
  for i = 0; i < spans.length(); i = i + 1 {
    if !matched && filter_span_match(value, spans[i]) {
      matched = true
    }
  }
  matched
}

///|
/// A `None` value (SUBGROUP_ID) never matches.
pub fn optional_value_in_filter_spans(
  value : UInt64?,
  spans : FixedArray[FilterSpan],
) -> Bool {
  match value {
    Some(v) => value_in_filter_spans(v, spans)
    None => false
  }
}

///|
/// First LOCATION_FILTER parameter in `parameters`, or `Unfiltered` when none
/// is present.
pub fn location_filter(parameters : Array[MessageParameter]) -> LocationFilter {
  for parameter in parameters {
    if parameter is LocationFilter(filter) {
      return filter
    }
  }
  Unfiltered
}

///|
/// Parameters nested inside the first FILL_PARAMETERS parameter.
pub fn fill_parameters(
  parameters : Array[MessageParameter],
) -> Array[MessageParameter]? {
  for parameter in parameters {
    if parameter is FillParameters(inner) {
      return Some(inner)
    }
  }
  None
}

///|
/// Drop FILL_PARAMETERS, which applies only to the message that carries it.
pub fn without_fill_parameters(
  parameters : Array[MessageParameter],
) -> Array[MessageParameter] {
  parameters.filter(fn(parameter) { !(parameter is FillParameters(_)) })
}

///|
/// First GROUP_ORDER parameter in `parameters`.
fn first_group_order(parameters : Array[MessageParameter]) -> FetchGroupOrder? {
  for parameter in parameters {
    if parameter is GroupOrder(order) {
      return Some(order)
    }
  }
  None
}

///|
/// Effective Group Order for a fill fetch stream (Draft 22 §3.4/§9.20.15):
/// GROUP_ORDER inside FILL_PARAMETERS overrides GROUP_ORDER in `parameters`,
/// then `fallback` (the merged subscription parameters for a REQUEST_UPDATE),
/// then DEFAULT_PUBLISHER_GROUP_ORDER from `track_properties`, then Ascending.
pub fn fill_group_order(
  parameters : Array[MessageParameter],
  track_properties : Bytes,
  fallback~ : Array[MessageParameter] = [],
) -> FetchGroupOrder {
  for parameter in parameters {
    if parameter is FillParameters(inner) {
      match first_group_order(inner) {
        Some(order) => return order
        None => ()
      }
    }
  }
  match first_group_order(parameters) {
    Some(order) => order
    None =>
      match first_group_order(fallback) {
        Some(order) => order
        None =>
          match default_publisher_group_order(track_properties) {
            Ok(Some(order)) => order
            _ => Ascending
          }
      }
  }
}

///|
/// Effective Group Order for a standalone FETCH request: an explicit
/// GROUP_ORDER parameter, otherwise Ascending (Draft 22 §9.20.8).
pub fn fetch_group_order(
  parameters : Array[MessageParameter],
) -> FetchGroupOrder {
  match effective_group_order(parameters, b"") {
    Ok(order) => order
    Err(_) => Ascending
  }
}

///|
/// One resolved Range Filter clause with its spans. This is the single
/// representation used by both protocol validation and session evaluation.
#derive(Eq, Debug)
pub(all) struct RangeFilterClause {
  kind : UInt64
  property_type : UInt64?
  ranges : FixedArray[FilterSpan]
}

///|
/// Range Filter clauses grouped by Set ID. Every clause in a set must match and
/// any matching set admits the Object or Track.
#derive(Eq, Debug)
pub(all) struct RangeFilterSet {
  set_id : Byte
  clauses : Array[RangeFilterClause]
}

///|
fn range_filter_spans(ranges : Array[PropertyRange]) -> FixedArray[FilterSpan] {
  let result = FixedArray::make(ranges.length(), FilterSpan::{
    start: 0UL,
    end: None,
  })
  for i = 0; i < ranges.length(); i = i + 1 {
    result[i] = { start: ranges[i].start, end: ranges[i].end, }
  }
  result
}

///|
fn append_range_filter_clause(
  sets : Array[RangeFilterSet],
  set_id : Byte,
  clause : RangeFilterClause,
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
/// Resolve the Range Filter parameters in `parameters` into Set ID groups.
/// `track = true` selects Track Property filters; `false` selects Object
/// filters.
pub fn range_filter_sets_from_parameters(
  parameters : Array[MessageParameter],
  track : Bool,
) -> Array[RangeFilterSet] {
  let sets : Array[RangeFilterSet] = []
  for parameter in parameters {
    if !range_filter_kind_valid(parameter.kind()) {
      continue
    }
    let is_track = parameter is TrackPropertyFilter(_)
    if is_track != track {
      continue
    }
    let filter = match parameter {
      SubgroupFilter(filter)
      | ObjectIdFilter(filter)
      | PriorityFilter(filter)
      | ObjectPropertyFilter(filter)
      | TrackPropertyFilter(filter) => filter
      _ => continue
    }
    guard filter.set_id is Some(set_id) else { continue }
    append_range_filter_clause(sets, set_id, {
      kind: parameter.kind(),
      property_type: filter.property_type,
      ranges: range_filter_spans(filter.ranges),
    })
  }
  sets
}

///|
/// Whether the Object Property value for `property_type` in `properties`
/// falls inside any inclusive span. Malformed property lists do not match.
pub fn property_varint_values_match(
  properties : Bytes,
  property_type : UInt64,
  ranges : FixedArray[FilterSpan],
) -> Bool {
  match property_varint_matches_spans(properties, property_type, ranges) {
    Ok(matched) => matched
    Err(_) => false
  }
}

///|
/// Whether an Object passes one Range Filter clause. The clause kind dispatch
/// lives here so protocol validation and session evaluation share one
/// definition of kinds 0x25-0x28.
fn range_filter_clause_allows_object(
  clause : RangeFilterClause,
  subgroup_id : UInt64?,
  object_id : UInt64,
  priority : UInt64,
  properties : Bytes,
) -> Bool {
  if clause.kind == parameter_subgroup_filter {
    optional_value_in_filter_spans(subgroup_id, clause.ranges)
  } else if clause.kind == parameter_object_id_filter {
    value_in_filter_spans(object_id, clause.ranges)
  } else if clause.kind == parameter_priority_filter {
    value_in_filter_spans(priority, clause.ranges)
  } else if clause.kind == parameter_object_property_filter {
    match clause.property_type {
      Some(property_type) =>
        property_varint_values_match(properties, property_type, clause.ranges)
      None => false
    }
  } else {
    true
  }
}

///|
/// Whether an Object passes resolved Object Range Filter sets. No sets admits
/// everything.
pub fn range_filter_sets_allow_object(
  sets : Array[RangeFilterSet],
  subgroup_id : UInt64?,
  object_id : UInt64,
  priority : UInt64,
  properties : Bytes,
) -> Bool {
  if sets.is_empty() {
    return true
  }
  for set in sets {
    let mut set_matches = true
    for clause in set.clauses {
      if !range_filter_clause_allows_object(
          clause, subgroup_id, object_id, priority, properties,
        ) {
        set_matches = false
        break
      }
    }
    if set_matches {
      return true
    }
  }
  false
}

///|
/// Whether a Track passes resolved Track Property Range Filter sets. No sets
/// admits every Track.
pub fn range_filter_sets_allow_track(
  sets : Array[RangeFilterSet],
  track_properties : Bytes,
) -> Bool {
  if sets.is_empty() {
    return true
  }
  for set in sets {
    let mut set_matches = true
    for clause in set.clauses {
      let matches = match clause.property_type {
        Some(property_type) =>
          property_varint_values_match(
            track_properties,
            property_type,
            clause.ranges,
          )
        None => false
      }
      if !matches {
        set_matches = false
        break
      }
    }
    if set_matches {
      return true
    }
  }
  false
}

///|
/// Whether an Object passes the Range Filter parameters in `parameters`.
/// Object filters are grouped by Set ID: every clause in a set must match and
/// any matching set admits the Object. No object filter admits everything.
/// `publisher_priority` overrides the Track's default publisher priority when
/// present.
pub fn range_filters_allow_object(
  parameters : Array[MessageParameter],
  track_properties : Bytes,
  subgroup_id : UInt64?,
  object_id : UInt64,
  publisher_priority : Byte?,
  properties : Bytes,
) -> Bool {
  let sets = range_filter_sets_from_parameters(parameters, false)
  if sets.is_empty() {
    return true
  }
  let default_priority = match default_publisher_priority(track_properties) {
    Ok(value) => value.to_uint64()
    Err(_) => default_priority.to_uint64()
  }
  let priority = selected_publisher_priority(
    match publisher_priority {
      Some(value) => Some(value.to_uint64())
      None => None
    },
    default_priority,
  )
  range_filter_sets_allow_object(
    sets, subgroup_id, object_id, priority, properties,
  )
}

///|
/// Whether a Track passes the Track Property Range Filter parameters in
/// `parameters`. No track filter admits every Track.
pub fn range_filters_allow_track(
  parameters : Array[MessageParameter],
  track_properties : Bytes,
) -> Bool {
  let sets = range_filter_sets_from_parameters(parameters, true)
  range_filter_sets_allow_track(sets, track_properties)
}

///|
pub extend RangeFilterClause with Debug::{to_repr}

///|
pub extend RangeFilterClause with Eq::{equal, not_equal}

///|
pub extend RangeFilterSet with Debug::{to_repr}

///|
pub extend RangeFilterSet with Eq::{equal, not_equal}

///|
pub extend FilterSpan with Debug::{to_repr}

///|
pub extend FilterSpan with Eq::{equal, not_equal}

///|
pub extend FilterClauseSpec with Debug::{to_repr}

///|
pub extend FilterClauseSpec with Eq::{equal, not_equal}
