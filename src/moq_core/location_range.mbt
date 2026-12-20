///|
/// One Object/Group coordinate (or an internal exclusive range endpoint).
#derive(Eq, Debug)
pub(all) struct FetchPoint {
  group : UInt64
  object : UInt64
}

///|
#proof_pure
fn FetchPoint::group(self : FetchPoint) -> UInt64 {
  self.group
}

///|
#proof_pure
fn FetchPoint::object(self : FetchPoint) -> UInt64 {
  self.object
}

///|
/// Resolved start of a NextObject subscription, including the impossible
/// state when Largest.Object is (UInt64::max, UInt64::max).
pub(all) struct NextObjectStart {
  group : UInt64
  object : UInt64
  impossible : Bool
}

///|
#proof_pure
fn NextObjectStart::group(self : NextObjectStart) -> UInt64 {
  self.group
}

///|
#proof_pure
fn NextObjectStart::object(self : NextObjectStart) -> UInt64 {
  self.object
}

///|
#proof_pure
fn NextObjectStart::impossible(self : NextObjectStart) -> Bool {
  self.impossible
}

///|
/// A resolved half-open internal fetch range `[start, end)`.
pub(all) struct FetchRangeWindow {
  start : FetchPoint
  end : FetchPoint
}

///|
#proof_pure
fn FetchRangeWindow::start(self : FetchRangeWindow) -> FetchPoint {
  self.start
}

///|
#proof_pure
fn FetchRangeWindow::end(self : FetchRangeWindow) -> FetchPoint {
  self.end
}

///|
/// The next object coordinate after `p`, carrying `(max object)` to
/// `(group + 1, 0)` without wrapping. `None` means `(max, max)` has no next.
pub fn next_object_point(
  p : FetchPoint,
) -> FetchPoint? where {
  proof_ensure: result => {
    match result {
      Some(r) => next_object_point_some_post(p, r)
      None => next_object_point_none_post(p)
    }
  },
} {
  if p.object < 0xffffffffffffffffUL {
    Some({ group: p.group, object: p.object + 1UL, })
  } else if p.group < 0xffffffffffffffffUL {
    Some({ group: p.group + 1UL, object: 0UL, })
  } else {
    None
  }
}

///|
/// Resolve a NextObject subscription start from Largest Object. The
/// `(UInt64::max, UInt64::max)` case is impossible and never wraps.
pub fn next_object_start(
  largest : FetchPoint?,
) -> NextObjectStart where {
  proof_ensure: result => {
    match largest {
      None => next_object_start_none_post(result)
      Some(p) => next_object_start_some_post(p, result)
    }
  },
} {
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
/// Convert an inclusive end location to the internal end coordinate. Object
/// `MAX` selects the end of the same group, never the next group.
pub fn exclusive_end_point(
  inclusive : FetchPoint,
) -> FetchPoint where {
  proof_ensure: result => exclusive_end_point_post(inclusive, result),
} {
  if inclusive.object == 0xffffffffffffffffUL {
    { group: inclusive.group, object: 0UL, }
  } else {
    { group: inclusive.group, object: inclusive.object + 1UL, }
  }
}

///|
/// Decrement a positive inclusive end object without underflow.
pub fn previous_object(
  value : UInt64,
) -> UInt64 where {
  proof_require: 0UL < value,
  proof_ensure: result => result + 1UL == value,
} {
  value - 1UL
}

///|
/// Invalid `[start, end)` internal fetch range: end group before start group,
/// or same group with a bounded end not after start.
pub fn fetch_range_invalid(
  start : FetchPoint,
  end_point : FetchPoint,
) -> Bool where {
  proof_ensure: result => result == fetch_range_invalid_pred(start, end_point),
} {
  if end_point.group < start.group {
    true
  } else {
    end_point.group == start.group &&
    end_point.object != 0UL &&
    start.object >= end_point.object
  }
}

///|
/// Whether an internal fetch location lies before the internal end coordinate.
pub fn fetch_location_before(
  location : FetchPoint,
  end_point : FetchPoint,
) -> Bool where {
  proof_ensure: result => {
    result == fetch_location_before_pred(location, end_point)
  },
} {
  if location.group < end_point.group {
    true
  } else {
    location.group == end_point.group &&
    (end_point.object == 0UL || location.object < end_point.object)
  }
}

///|
/// Whether a location is at or after the inclusive range start.
pub fn fetch_location_after_start(
  location : FetchPoint,
  start : FetchPoint,
) -> Bool where {
  proof_ensure: result => {
    result == fetch_location_after_start_pred(location, start)
  },
} {
  if location.group > start.group {
    true
  } else {
    location.group == start.group && location.object >= start.object
  }
}

///|
/// Membership in the internal half-open range `[start, end)`.
pub fn fetch_location_in_range(
  start : FetchPoint,
  end_point : FetchPoint,
  location : FetchPoint,
) -> Bool where {
  proof_ensure: result => {
    result == fetch_location_in_range_pred(start, end_point, location)
  },
} {
  fetch_location_after_start(location, start) &&
  fetch_location_before(location, end_point)
}

///|
/// Whether an internal end coordinate does not extend past the requested end.
pub fn fetch_location_not_after(
  end_point : FetchPoint,
  requested_end : FetchPoint,
) -> Bool where {
  proof_ensure: result => {
    result == fetch_location_not_after_pred(end_point, requested_end)
  },
} {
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
/// Whether an AbsoluteGroupRange has end group before start group.
pub fn absolute_group_range_invalid(
  start_group : UInt64,
  end_group : UInt64,
) -> Bool where {
  proof_ensure: result => {
    absolute_group_range_invalid_post(start_group, end_group, result)
  },
} {
  end_group < start_group
}

///|
/// Whether an AbsoluteRange ends before its start location.
pub fn absolute_range_invalid(
  start_group : UInt64,
  start_object : UInt64,
  end_group : UInt64,
  end_object : UInt64,
) -> Bool where {
  proof_ensure: result => {
    absolute_range_invalid_post(
      start_group, start_object, end_group, end_object, result,
    )
  },
} {
  if end_group < start_group {
    true
  } else {
    end_group == start_group && end_object < start_object
  }
}

///|
/// Whether a location lies in a resolved subscription window. Subscription
/// RelativeStart leaves the end unbounded; Absolute ranges use inclusive
/// start and inclusive end bounds.
pub fn subscription_window_allows(
  start_group : UInt64,
  start_object : UInt64,
  end_group : UInt64?,
  end_object : UInt64?,
  impossible : Bool,
  group_id : UInt64,
  object_id : UInt64,
) -> Bool where {
  proof_ensure: result => {
    match end_group {
      None =>
        result ==
        subscription_window_allows_unbounded_pred(
          start_group, start_object, impossible, group_id, object_id,
        )
      Some(group_limit) =>
        match end_object {
          None =>
            result ==
            subscription_window_allows_group_end_pred(
              start_group, start_object, group_limit, impossible, group_id, object_id,
            )
          Some(object_limit) =>
            result ==
            subscription_window_allows_range_end_pred(
              start_group, start_object, group_limit, object_limit, impossible, group_id,
              object_id,
            )
        }
    }
  },
} {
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
/// Turn inclusive bounds into a half-open internal fetch window. Returns
/// `None` when the converted window is empty or inverted.
pub fn fill_range_from_inclusive_bounds(
  start : FetchPoint,
  inclusive_end : FetchPoint,
) -> FetchRangeWindow? where {
  proof_ensure: result => {
    match result {
      Some(window) => fill_range_some_post(start, inclusive_end, window)
      None => fill_range_none_post(start, inclusive_end)
    }
  },
} {
  let end_point = exclusive_end_point(inclusive_end)
  if fetch_range_invalid(start, end_point) {
    None
  } else {
    Some({ start, end: end_point, })
  }
}

///|
/// A fill fetch starting at NextObject up to Largest Object is always empty:
/// NextObject begins after `largest`, and `(max, max)` has no next object.
pub fn next_object_fill_range(
  largest : FetchPoint?,
) -> FetchRangeWindow? where {
  proof_ensure: result => {
    match result {
      None => true
      Some(_) => false
    }
  },
} {
  match largest {
    None => None
    Some(_) => None
  }
}
