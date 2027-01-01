///|
/// A Group ID and Object ID location (Draft 22 §2.1). Object IDs are inclusive
/// unless explicitly described as an exclusive end point.
#warnings("-missing_doc")
#derive(Eq, Debug)
pub(all) struct FetchLocation {
  group : UInt64
  object : UInt64
}

///|
/// Start of the Next Object after `largest` (Draft 22 §9.20.9, §9.20.11).
/// `impossible` is true when Largest.Object is `(UInt64::max, UInt64::max)`.
#derive(Debug, Eq)
pub(all) struct NextObjectStart {
  group : UInt64
  object : UInt64
  impossible : Bool
}

///|
/// A resolved half-open internal fetch range `[start, end)`.
#derive(Debug, Eq)
pub(all) struct FetchRangeWindow {
  start : FetchLocation
  end : FetchLocation
}

///|
fn next_object_point(p : FetchLocation) -> FetchLocation? {
  if p.object < 0xffffffffffffffffUL {
    Some({ group: p.group, object: p.object + 1UL, })
  } else if p.group < 0xffffffffffffffffUL {
    Some({ group: p.group + 1UL, object: 0UL, })
  } else {
    None
  }
}

///|
/// Start of the Next Object after `largest`, or `(0, 0)` when no Largest
/// Object is known.
pub fn next_object_start(largest : FetchLocation?) -> NextObjectStart {
  match largest {
    None => { group: 0UL, object: 0UL, impossible: false, }
    Some(p) =>
      match next_object_point(p) {
        Some(r) => { group: r.group, object: r.object, impossible: false, }
        None => { group: 0UL, object: 0UL, impossible: true, }
      }
  }
}

///|
/// An inclusive end with object `MAX` maps to object 0 of the same group,
/// never the next group.
pub fn exclusive_end_point(inclusive : FetchLocation) -> FetchLocation {
  if inclusive.object == 0xffffffffffffffffUL {
    { group: inclusive.group, object: 0UL, }
  } else {
    { group: inclusive.group, object: inclusive.object + 1UL, }
  }
}

///|
/// Inverse of `exclusive_end_point`: the inclusive end for an exclusive end
/// point. Object 0 (the open group end) maps to the last Object of the group.
pub fn inclusive_end_point(exclusive : FetchLocation) -> FetchLocation {
  if exclusive.object == 0UL {
    { group: exclusive.group, object: 0xffffffffffffffffUL, }
  } else {
    { group: exclusive.group, object: exclusive.object - 1UL, }
  }
}

///|
/// Clamp a requested exclusive fetch end to the Largest Published Location.
/// Returns the inclusive end location reported in `FETCH_OK`, or `None` when
/// the Largest Published Location precedes `start`.
pub fn fetch_clamped_end_location(
  start : FetchLocation,
  end_exclusive : FetchLocation,
  largest : FetchLocation?,
) -> FetchLocation? {
  let requested = inclusive_end_point(end_exclusive)
  let largest = match largest {
    Some(value) => value
    None => return None
  }
  if largest.group < start.group ||
    (largest.group == start.group && largest.object < start.object) {
    return None
  }
  if largest.group < requested.group ||
    (largest.group == requested.group && largest.object < requested.object) {
    Some(largest)
  } else {
    Some(requested)
  }
}

///|
/// Resolve an unresolved peer FETCH request window from its Location Filter
/// and the Largest Published Location. `RelativeStart` starts at the group
/// `relative_start_group` computes and ends after the Largest Published Object;
/// other filters cannot be resolved from a largest location and return `None`.
pub fn resolve_peer_fetch_window(
  filter : LocationFilter,
  largest : FetchLocation?,
) -> FetchRangeWindow? {
  match filter {
    RelativeStart(groups_back) =>
      match largest {
        Some(value) => {
          let start_group = relative_start_group(value.group, groups_back)
          if start_group > value.group {
            None
          } else {
            Some({
              start: { group: start_group, object: 0UL, },
              end: exclusive_end_point(value),
            })
          }
        }
        None => None
      }
    _ => None
  }
}

///|
/// Decrements a positive object ID without underflow.
pub fn previous_object(value : UInt64) -> UInt64 {
  value - 1UL
}

///|
/// Whether the half-open range `[start, end_point)` is empty or inverted.
pub fn fetch_range_invalid(
  start : FetchLocation,
  end_point : FetchLocation,
) -> Bool {
  if end_point.group < start.group {
    true
  } else {
    end_point.group == start.group &&
    end_point.object != 0UL &&
    start.object >= end_point.object
  }
}

///|
fn fetch_location_before(
  location : FetchLocation,
  end_point : FetchLocation,
) -> Bool {
  if location.group < end_point.group {
    true
  } else {
    location.group == end_point.group &&
    (end_point.object == 0UL || location.object < end_point.object)
  }
}

///|
fn fetch_location_after_start(
  location : FetchLocation,
  start : FetchLocation,
) -> Bool {
  if location.group > start.group {
    true
  } else {
    location.group == start.group && location.object >= start.object
  }
}

///|
/// Reports membership in the half-open range `[start, end)`.
pub fn fetch_location_in_range(
  start : FetchLocation,
  end_point : FetchLocation,
  location : FetchLocation,
) -> Bool {
  fetch_location_after_start(location, start) &&
  fetch_location_before(location, end_point)
}

///|
/// Whether `end_point` lies at or before `requested_end`, treating an object
/// value of 0 as an open group end.
pub fn fetch_location_not_after(
  end_point : FetchLocation,
  requested_end : FetchLocation,
) -> Bool {
  if end_point.group < requested_end.group {
    true
  } else {
    end_point.group == requested_end.group &&
    (
      requested_end.object == 0UL ||
      (end_point.object != 0UL && end_point.object <= requested_end.object)
    )
  }
}

///|
/// Draft 22 §9.20.9 LOCATION_FILTER AbsoluteGroupRange validation: the end
/// group must not precede the start group.
pub fn absolute_group_range_invalid(
  start_group : UInt64,
  end_group : UInt64,
) -> Bool {
  end_group < start_group
}

///|
/// Draft 22 §9.20.9 LOCATION_FILTER AbsoluteRange validation: the end location
/// must not precede the inclusive start location.
pub fn absolute_range_invalid(
  start_group : UInt64,
  start_object : UInt64,
  end_group : UInt64,
  end_object : UInt64,
) -> Bool {
  if end_group < start_group {
    true
  } else {
    end_group == start_group && end_object < start_object
  }
}

///|
/// Subscription RelativeStart leaves the end unbounded; Absolute ranges use
/// inclusive start and inclusive end bounds (Draft 22 §9.20.9).
pub fn subscription_window_allows(
  start_group : UInt64,
  start_object : UInt64,
  end_group : UInt64?,
  end_object : UInt64?,
  impossible : Bool,
  group_id : UInt64,
  object_id : UInt64,
) -> Bool {
  if impossible ||
    group_id < start_group ||
    (group_id == start_group && object_id < start_object) {
    false
  } else {
    match end_group {
      None => true
      Some(group_limit) =>
        if group_id > group_limit {
          false
        } else if group_id == group_limit {
          match end_object {
            Some(object_limit) => object_id <= object_limit
            None => true
          }
        } else {
          true
        }
    }
  }
}

///|
/// Turn inclusive bounds into a half-open internal fetch window; `None` when
/// the converted window is empty or inverted.
pub fn fill_range_from_inclusive_bounds(
  start : FetchLocation,
  inclusive_end : FetchLocation,
) -> FetchRangeWindow? {
  let end_point = exclusive_end_point(inclusive_end)
  if fetch_range_invalid(start, end_point) {
    None
  } else {
    Some({ start, end: end_point, })
  }
}

///|
/// Start group for Draft 22 §9.20.9 `RelativeStart(groups_back)`:
/// `largest_group + 1 - groups_back`, clamped to `[0, 2^64 - 1]`.
pub fn relative_start_group(
  largest_group : UInt64,
  groups_back : UInt64,
) -> UInt64 {
  if largest_group == 0xffffffffffffffffUL {
    if groups_back == 0UL {
      0xffffffffffffffffUL
    } else {
      largest_group - (groups_back - 1UL)
    }
  } else {
    let next = largest_group + 1UL
    if groups_back >= next {
      0UL
    } else {
      next - groups_back
    }
  }
}

///|
pub extend FetchLocation with Debug::{to_repr}

///|
pub extend FetchLocation with Eq::{equal, not_equal}

///|
pub extend NextObjectStart with Debug::{to_repr}

///|
pub extend NextObjectStart with Eq::{equal, not_equal}

///|
pub extend FetchRangeWindow with Debug::{to_repr}

///|
pub extend FetchRangeWindow with Eq::{equal, not_equal}
