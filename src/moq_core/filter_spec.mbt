///|
/// One inclusive Range Filter span. `end = None` leaves the span unbounded.
#derive(Eq, Debug)
pub(all) struct FilterSpan {
  start : UInt64
  end : UInt64?
}

///|
#proof_pure
fn FilterSpan::start(self : FilterSpan) -> UInt64 {
  self.start
}

///|
#proof_pure
fn FilterSpan::end(self : FilterSpan) -> UInt64? {
  self.end
}

///|
/// A Range Filter parameter normalized for pure validation. `is_range_filter`
/// is false when a 0x25..0x29 parameter carries another parameter value. The
/// clause's spans live in the flat `spans` array at
/// `[range_start, range_start + range_count)`.
pub(all) struct FilterClauseSpec {
  kind : UInt64
  is_range_filter : Bool
  set_id : UInt64?
  property_type : UInt64?
  range_start : Int32
  range_count : Int32
}

///|
#proof_pure
fn FilterClauseSpec::kind(self : FilterClauseSpec) -> UInt64 {
  self.kind
}

///|
#proof_pure
fn FilterClauseSpec::is_range_filter(self : FilterClauseSpec) -> Bool {
  self.is_range_filter
}

///|
#proof_pure
fn FilterClauseSpec::set_id(self : FilterClauseSpec) -> UInt64? {
  self.set_id
}

///|
#proof_pure
fn FilterClauseSpec::property_type(self : FilterClauseSpec) -> UInt64? {
  self.property_type
}

///|
#proof_pure
fn FilterClauseSpec::range_start(self : FilterClauseSpec) -> Int32 {
  self.range_start
}

///|
#proof_pure
fn FilterClauseSpec::range_count(self : FilterClauseSpec) -> Int32 {
  self.range_count
}

///|
/// Whether a parameter kind carries a Range Filter (0x25..0x29).
pub fn range_filter_kind_valid(
  kind : UInt64,
) -> Bool where {
  proof_ensure: result => result == range_filter_kind_valid_pred(kind),
} {
  kind >= 0x25UL && kind <= 0x29UL
}

///|
/// Whether a Range Filter property type is even, as required for 0x28/0x29.
pub fn filter_property_type_even(
  value : UInt64,
) -> Bool where {
  proof_ensure: result => result == filter_property_type_even_pred(value),
} {
  value % 2UL == 0UL
}

///|
/// Whether a span has an inclusive end below its start.
pub fn filter_span_end_before_start(
  span : FilterSpan,
) -> Bool where {
  proof_ensure: result => result == filter_span_end_before_start_pred(span),
} {
  match span.end {
    Some(value) => value < span.start
    None => false
  }
}

///|
/// Whether a 0x27 PRIORITY span leaves the 0..255 priority domain.
pub fn filter_priority_span_invalid(
  span : FilterSpan,
) -> Bool where {
  proof_ensure: result => result == filter_priority_span_invalid_pred(span),
} {
  if span.start > 255UL {
    true
  } else {
    match span.end {
      Some(value) => value > 255UL
      None => false
    }
  }
}

///|
/// Check every span of one clause: end >= start and, for 0x27, <= 255.
pub fn filter_clause_spans_invalid(
  spans : FixedArray[FilterSpan],
  c : FilterClauseSpec,
) -> Bool where {
  proof_require: filter_clause_bounds_ok(spans, c),
  proof_ensure: result => result == filter_clause_spans_invalid_pred(spans, c),
} {
  let mut invalid = false
  for k = 0; k < c.range_count; k = k + 1 {
    let span = spans[c.range_start + k]
    if !invalid &&
      (
        filter_span_end_before_start(span) ||
        (c.kind == 0x27UL && filter_priority_span_invalid(span))
      ) {
      invalid = true
    }
  } where {
    proof_invariant: 0 <= k,
    proof_invariant: k <= c.range_count,
    proof_invariant: !invalid →
    filter_clause_spans_prefix_valid_pred(spans, c, k),
    proof_invariant: invalid → filter_clause_spans_invalid_pred(spans, c),
  }
  invalid
}

///|
/// Check the per-clause Range Filter validity rules (a), (b), (c), (e), (f).
pub fn filter_clause_local_invalid(
  spans : FixedArray[FilterSpan],
  c : FilterClauseSpec,
) -> Bool where {
  proof_require: filter_clause_bounds_ok(spans, c),
  proof_ensure: result => result == filter_clause_local_invalid_pred(spans, c),
} {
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
fn filter_clause_property_type_invalid(
  c : FilterClauseSpec,
) -> Bool where {
  proof_ensure: result => result == filter_clause_property_type_invalid_pred(c),
} {
  if c.kind == 0x28UL || c.kind == 0x29UL {
    match c.property_type {
      Some(value) => !filter_property_type_even(value)
      None => true
    }
  } else {
    match c.property_type {
      Some(_) => true
      None => false
    }
  }
}

///|
/// Whether two clauses have the same (kind, set_id, property_type) key. The
/// empty set_id removal form is not keyed and never duplicates another clause.
pub fn filter_clause_same_key(
  a : FilterClauseSpec,
  b : FilterClauseSpec,
) -> Bool where {
  proof_ensure: result => result == filter_clause_same_key_pred(a, b),
} {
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
/// Whether any clause fails the local validity rules.
pub fn filter_clauses_have_any_invalid(
  clauses : FixedArray[FilterClauseSpec],
  spans : FixedArray[FilterSpan],
) -> Bool where {
  proof_require: filter_spec_bounds_ok(spans, clauses),
  proof_ensure: result => {
    result == filter_clauses_any_invalid_pred(spans, clauses)
  },
} {
  let mut invalid = false
  for i = 0; i < clauses.length(); i = i + 1 {
    if !invalid && filter_clause_local_invalid(spans, clauses[i]) {
      invalid = true
    }
  } where {
    proof_invariant: 0 <= i,
    proof_invariant: i <= clauses.length(),
    proof_invariant: !invalid →
    filter_clauses_prefix_local_valid_pred(spans, clauses, i),
    proof_invariant: invalid → filter_clauses_any_invalid_pred(spans, clauses),
  }
  invalid
}

///|
fn filter_duplicate_prefix_step(
  clauses : FixedArray[FilterClauseSpec],
  i : Int32,
) -> Unit where {
  proof_require: filter_clauses_prefix_no_duplicate_pred(clauses, i),
  proof_require: filter_clause_row_no_duplicate_pred(clauses, i, i),
  proof_ensure: filter_clauses_prefix_no_duplicate_pred(clauses, i + 1),
} {
  ()
}

///|
/// Whether any two non-removal clauses share a (kind, set_id, property_type)
/// key.
pub fn filter_clauses_have_duplicate(
  clauses : FixedArray[FilterClauseSpec],
) -> Bool where {
  proof_ensure: result => result == filter_clauses_have_duplicate_pred(clauses),
} {
  let n = clauses.length()
  let mut duplicate = false
  for i = 0; i < n; i = i + 1 {
    for j = 0; j < i; j = j + 1 {
      if !duplicate && filter_clause_same_key(clauses[i], clauses[j]) {
        duplicate = true
      }
    } where {
      proof_invariant: 0 <= j,
      proof_invariant: j <= i,
      proof_invariant: !duplicate →
      filter_clauses_prefix_no_duplicate_pred(clauses, i) &&
      filter_clause_row_no_duplicate_pred(clauses, i, j),
      proof_invariant: duplicate → filter_clauses_have_duplicate_pred(clauses),
    }
    if !duplicate {
      proof_assert filter_clause_row_no_duplicate_pred(clauses, i, i)
      filter_duplicate_prefix_step(clauses, i)
      proof_assert filter_clauses_prefix_no_duplicate_pred(clauses, i + 1)
    }
  } where {
    proof_invariant: 0 <= i,
    proof_invariant: i <= n,
    proof_invariant: !duplicate →
    filter_clauses_prefix_no_duplicate_pred(clauses, i),
    proof_invariant: duplicate → filter_clauses_have_duplicate_pred(clauses),
  }
  duplicate
}

///|
/// Validate normalized Range Filter clauses against the peer's range budget.
///
/// The result is true iff a clause violates (a)-(c)/(e)/(f), two clauses
/// duplicate (d), or the total span count exceeds (g).
pub fn range_filters_invalid_spec(
  clauses : FixedArray[FilterClauseSpec],
  spans : FixedArray[FilterSpan],
  max_ranges : Int32,
) -> Bool where {
  proof_require: filter_spec_flat_ok(spans, clauses),
  proof_ensure: result => {
    range_filters_invalid_spec_post(clauses, spans, max_ranges, result)
  },
} {
  if filter_clauses_have_any_invalid(clauses, spans) {
    true
  } else if filter_clauses_have_duplicate(clauses) {
    true
  } else {
    spans.length() > max_ranges
  }
}

///|
/// Pick the publisher priority for filtering; an absent Object publisher
/// priority falls back to the Track default publisher priority.
pub fn selected_publisher_priority(
  priority : UInt64?,
  default_priority : UInt64,
) -> UInt64 where {
  proof_ensure: result => {
    match priority {
      Some(value) => selected_publisher_priority_some_post(value, result)
      None => selected_publisher_priority_none_post(default_priority, result)
    }
  },
} {
  match priority {
    Some(value) => value
    None => default_priority
  }
}

///|
/// Whether `value` lies in one inclusive span, scanning linearly so the spans
/// need not be sorted.
pub fn filter_span_match(
  value : UInt64,
  span : FilterSpan,
) -> Bool where {
  proof_ensure: result => result == filter_span_match_pred(value, span),
} {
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
/// Whether `value` lies in any span. Spans are scanned linearly; unsorted
/// start values are still handled because every span is checked.
pub fn value_in_filter_spans(
  value : UInt64,
  spans : FixedArray[FilterSpan],
) -> Bool where {
  proof_ensure: result => result == value_in_filter_spans_pred(value, spans),
} {
  let mut matched = false
  for i = 0; i < spans.length(); i = i + 1 {
    if !matched && filter_span_match(value, spans[i]) {
      matched = true
    }
  } where {
    proof_invariant: 0 <= i,
    proof_invariant: i <= spans.length(),
    proof_invariant: !matched →
    value_not_in_filter_spans_prefix_pred(value, spans, i),
    proof_invariant: matched → value_in_filter_spans_pred(value, spans),
  }
  matched
}

///|
/// Match an optional value (SUBGROUP_ID) against spans; `None` never matches.
pub fn optional_value_in_filter_spans(
  value : UInt64?,
  spans : FixedArray[FilterSpan],
) -> Bool where {
  proof_ensure: result => {
    match value {
      Some(v) => result == optional_value_in_filter_spans_pred(v, spans)
      None => result == false
    }
  },
} {
  match value {
    Some(v) => value_in_filter_spans(v, spans)
    None => false
  }
}

///|
/// Match a property's varint values against spans. `None` (missing/malformed
/// property) never matches; any matching value is sufficient.
pub fn property_values_match_spans(
  values : FixedArray[UInt64]?,
  spans : FixedArray[FilterSpan],
) -> Bool where {
  proof_ensure: result => {
    match values {
      Some(vs) => result == property_values_match_spans_pred(vs, spans)
      None => result == false
    }
  },
} {
  match values {
    Some(vs) => {
      let mut matched = false
      for i = 0; i < vs.length(); i = i + 1 {
        if !matched && value_in_filter_spans(vs[i], spans) {
          matched = true
        }
      } where {
        proof_invariant: 0 <= i,
        proof_invariant: i <= vs.length(),
        proof_invariant: !matched →
        property_values_prefix_no_match_pred(vs, spans, i),
        proof_invariant: matched → property_values_match_spans_pred(vs, spans),
      }
      matched
    }
    None => false
  }
}

///|
/// AND of clause match results within one set (vacuously true when empty).
pub fn clauses_match(
  matches : FixedArray[Bool],
) -> Bool where {
  proof_ensure: result => result == clauses_match_pred(matches),
} {
  let mut all_match = true
  for i = 0; i < matches.length(); i = i + 1 {
    if !matches[i] {
      all_match = false
    }
  } where {
    proof_invariant: 0 <= i,
    proof_invariant: i <= matches.length(),
    proof_invariant: all_match → clauses_match_prefix_pred(matches, i),
    proof_invariant: !all_match → !clauses_match_pred(matches),
  }
  all_match
}

///|
/// OR of per-set results. Callers handle the no-set case (always allow).
pub fn any_set_matches(
  matches : FixedArray[Bool],
) -> Bool where {
  proof_ensure: result => result == any_set_matches_pred(matches),
} {
  let mut matched = false
  for i = 0; i < matches.length(); i = i + 1 {
    if !matched && matches[i] {
      matched = true
    }
  } where {
    proof_invariant: 0 <= i,
    proof_invariant: i <= matches.length(),
    proof_invariant: !matched → no_set_match_prefix_pred(matches, i),
    proof_invariant: matched → any_set_matches_pred(matches),
  }
  matched
}
