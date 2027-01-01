///|
/// Pre-resolved Range Filter sets owned by a subscription or fetch. The set
/// structure and clause evaluation live in `@protocol`.
priv struct ResolvedRangeFilters {
  object_sets : Array[@protocol.RangeFilterSet]
  track_sets : Array[@protocol.RangeFilterSet]
  default_publisher_priority : Byte
}

///|
fn range_filter_parameter(kind : UInt64) -> Bool {
  @protocol.range_filter_kind_valid(kind)
}

///|
fn fixed_filter_spans(
  spans : Array[@protocol.FilterSpan],
) -> FixedArray[@protocol.FilterSpan] {
  let result = FixedArray::make(spans.length(), @protocol.FilterSpan::{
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
  clauses : Array[@protocol.FilterClauseSpec],
) -> FixedArray[@protocol.FilterClauseSpec] {
  let result = FixedArray::make(clauses.length(), @protocol.FilterClauseSpec::{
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
fn filter_range_budget(max_ranges : UInt64) -> Int32 {
  if max_ranges > 2147483647UL {
    2147483647
  } else {
    max_ranges.to_int()
  }
}

///|
fn resolve_range_filters(
  parameters : Array[@protocol.MessageParameter],
  track_properties : Bytes,
) -> ResolvedRangeFilters? {
  let object_sets = @protocol.range_filter_sets_from_parameters(
    parameters, false,
  )
  let track_sets = @protocol.range_filter_sets_from_parameters(parameters, true)
  if object_sets.is_empty() && track_sets.is_empty() {
    return None
  }
  Some({
    object_sets,
    track_sets,
    default_publisher_priority: @protocol.default_publisher_priority(
      track_properties,
    ).unwrap_or(@protocol.default_priority),
  })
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
  let priority = @protocol.selected_publisher_priority(
    match publisher_priority {
      Some(value) => Some(value.to_uint64())
      None => None
    },
    self.default_publisher_priority.to_uint64(),
  )
  @protocol.range_filter_sets_allow_object(
    self.object_sets,
    subgroup_id,
    object_id,
    priority,
    properties,
  )
}

///|
fn ResolvedRangeFilters::allows_track(
  self : ResolvedRangeFilters,
  track_properties : Bytes,
) -> Bool {
  @protocol.range_filter_sets_allow_track(self.track_sets, track_properties)
}

///|
fn subscription_has_range_filter_update(
  parameters : Array[@protocol.MessageParameter],
) -> Bool {
  for parameter in parameters {
    if range_filter_parameter(parameter.kind()) {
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
  let clauses : Array[@protocol.FilterClauseSpec] = []
  let flat_spans : Array[@protocol.FilterSpan] = []
  for parameter in parameters {
    if !range_filter_parameter(parameter.kind()) {
      continue
    }
    match parameter {
      SubgroupFilter(filter)
      | ObjectIdFilter(filter)
      | PriorityFilter(filter)
      | ObjectPropertyFilter(filter)
      | TrackPropertyFilter(filter) => {
        let start = flat_spans.length()
        for range in filter.ranges {
          flat_spans.push({ start: range.start, end: range.end, })
        }
        clauses.push({
          kind: parameter.kind(),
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
          kind: parameter.kind(),
          is_range_filter: false,
          set_id: None,
          property_type: None,
          range_start: flat_spans.length(),
          range_count: 0,
        })
    }
  }
  @protocol.range_filter_spec_invalid(
    fixed_clause_specs(clauses),
    fixed_filter_spans(flat_spans),
    filter_range_budget(max_ranges),
  )
}

///|
fn setup_max_filter_ranges(setup : @protocol.Setup) -> UInt64 {
  let mut result = 0UL
  for option in setup.options {
    if option.kind == @protocol.setup_option_max_filter_ranges {
      match option.value {
        Integer(value) => result = value
        Data(_) => ()
        @protocol.OptionValue::.. => ()
      }
    }
  }
  result
}
