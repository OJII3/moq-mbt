///|
/// Draft 22 §9.20.9 resolves `RelativeStart(n)` to `largest_group + 1 - n`, so
/// the largest group is `n = 1`. `previous_groups = 0` asks for the largest
/// group only, `previous_groups = 1` adds the group before it, and the encoded
/// value saturates at `UInt64::max`.
pub fn fill_latest_parameters(
  previous_groups : UInt64,
) -> Array[@protocol.MessageParameter] {
  let start = if previous_groups == 0xffffffffffffffffUL {
    previous_groups
  } else {
    previous_groups + 1UL
  }
  [FillParameters([LocationFilter(RelativeStart(start))])]
}

///|
fn with_latest_fill(
  parameters : Array[@protocol.MessageParameter],
  previous_groups : UInt64,
) -> Array[@protocol.MessageParameter] {
  let merged = parameters.filter(fn(parameter) {
    !(parameter is FillParameters(_))
  })
  merged.append(fill_latest_parameters(previous_groups))
  merged
}

///|
/// A caller-supplied `FILL_PARAMETERS` is replaced by the latest-fill value.
pub fn Session::subscribe_latest_effects(
  self : Session,
  track : @protocol.TrackName,
  previous_groups : UInt64,
  parameters~ : Array[@protocol.MessageParameter] = [],
) -> Result[(RequestId, SessionEffects), SessionError] {
  self.subscribe_track_effects(
    track,
    parameters=with_latest_fill(parameters, previous_groups),
  )
}

///|
/// A caller-supplied `FILL_PARAMETERS` is replaced by the latest-fill value.
pub fn Session::update_subscription_latest_effects(
  self : Session,
  request_id : RequestId,
  previous_groups : UInt64,
  parameters~ : Array[@protocol.MessageParameter] = [],
) -> Result[(RequestId, SessionEffects), SessionError] {
  self.update_subscription_effects(
    request_id,
    with_latest_fill(parameters, previous_groups),
  )
}
