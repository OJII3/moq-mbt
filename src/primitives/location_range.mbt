///|
#warnings("-missing_doc")
#derive(Eq, Debug)
pub(all) struct FetchLocation {
  group : UInt64
  object : UInt64
}

///|
#proof_pure
fn FetchLocation::group(self : FetchLocation) -> UInt64 {
  self.group
}

///|
#proof_pure
fn FetchLocation::object(self : FetchLocation) -> UInt64 {
  self.object
}

///|
/// `impossible` is true when Largest.Object is `(UInt64::max, UInt64::max)`.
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
  start : FetchLocation
  end : FetchLocation
}

///|
#proof_pure
fn FetchRangeWindow::start(self : FetchRangeWindow) -> FetchLocation {
  self.start
}

///|
#proof_pure
fn FetchRangeWindow::end(self : FetchRangeWindow) -> FetchLocation {
  self.end
}

///|
fn next_object_point_impl(
  p : FetchLocation,
) -> FetchLocation? where {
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
#warnings("-missing_doc")
pub fn next_object_start(
  largest : FetchLocation?,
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
      match next_object_point_impl(p) {
        Some(r) => { group: r.group, object: r.object, impossible: false, }
        None => { group: 0UL, object: 0UL, impossible: true, }
      }
  }
}

///|
/// An inclusive end with object `MAX` maps to object 0 of the same group,
/// never the next group.
pub fn exclusive_end_point(
  inclusive : FetchLocation,
) -> FetchLocation where {
  proof_ensure: result => exclusive_end_point_post(inclusive, result),
} {
  if inclusive.object == 0xffffffffffffffffUL {
    { group: inclusive.group, object: 0UL, }
  } else {
    { group: inclusive.group, object: inclusive.object + 1UL, }
  }
}

///|
/// Decrements a positive object ID without underflow.
pub fn previous_object(
  value : UInt64,
) -> UInt64 where {
  proof_require: 0UL < value,
  proof_ensure: result => result + 1UL == value,
} {
  value - 1UL
}

///|
#warnings("-missing_doc")
pub fn fetch_range_invalid(
  start : FetchLocation,
  end_point : FetchLocation,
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
fn fetch_location_before_impl(
  location : FetchLocation,
  end_point : FetchLocation,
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
fn fetch_location_after_start_impl(
  location : FetchLocation,
  start : FetchLocation,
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
/// Reports membership in the half-open range `[start, end)`.
pub fn fetch_location_in_range(
  start : FetchLocation,
  end_point : FetchLocation,
  location : FetchLocation,
) -> Bool where {
  proof_ensure: result => {
    result == fetch_location_in_range_pred(start, end_point, location)
  },
} {
  fetch_location_after_start_impl(location, start) &&
  fetch_location_before_impl(location, end_point)
}

///|
#warnings("-missing_doc")
pub fn fetch_location_not_after(
  end_point : FetchLocation,
  requested_end : FetchLocation,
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
#warnings("-missing_doc")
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
#warnings("-missing_doc")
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
/// Subscription RelativeStart leaves the end unbounded; Absolute ranges use
/// inclusive start and inclusive end bounds.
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
/// Turn inclusive bounds into a half-open internal fetch window; `None` when
/// the converted window is empty or inverted.
pub fn fill_range_from_inclusive_bounds(
  start : FetchLocation,
  inclusive_end : FetchLocation,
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
