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
pub extend FilterSpan with Debug::{to_repr}

///|
pub extend FilterSpan with Eq::{equal, not_equal}

///|
pub extend FilterClauseSpec with Debug::{to_repr}

///|
pub extend FilterClauseSpec with Eq::{equal, not_equal}
