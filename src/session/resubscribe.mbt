///|
/// A track subscription the application wants restored after reconnecting.
///
/// `track` is the identity: a session keeps at most one desired subscription
/// per track, and `parameters` is the value associated with that key. When a
/// desired subscription for the same track is registered again, the later
/// `parameters` replace the earlier ones.
#derive(Debug, Eq)
pub(all) struct DesiredSubscription {
  track : @protocol.TrackName
  parameters : Array[@protocol.MessageParameter]
}

///|
pub extend DesiredSubscription with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend DesiredSubscription with Eq::{equal, not_equal}

///|
fn copy_desired_subscriptions(
  desired_subscriptions : Array[DesiredSubscription],
) -> Array[DesiredSubscription] {
  let normalized : Array[DesiredSubscription] = []
  for desired in desired_subscriptions {
    put_desired_subscription(normalized, desired.track, desired.parameters)
  }
  normalized
}

///|
/// Replace the parameters of the existing desired subscription for `track`, or
/// append a new entry. The first registration position is preserved.
fn put_desired_subscription(
  desired_subscriptions : Array[DesiredSubscription],
  track : @protocol.TrackName,
  parameters : Array[@protocol.MessageParameter],
) -> Unit {
  match
    desired_subscriptions.search_by(fn(desired) { desired.track == track }) {
    Some(index) =>
      desired_subscriptions[index] = {
        track: {
          namespace_fields: track.namespace_fields.copy(),
          name: track.name,
        },
        parameters: parameters.copy(),
      }
    None =>
      desired_subscriptions.push({
        track: {
          namespace_fields: track.namespace_fields.copy(),
          name: track.name,
        },
        parameters: parameters.copy(),
      })
  }
}

///|
/// The returned snapshot can be passed as `desired_subscriptions` to
/// `Session::new` when reconnecting.
pub fn Session::desired_subscriptions(
  self : Session,
) -> Array[DesiredSubscription] {
  copy_desired_subscriptions(self.desired_subscriptions)
}

///|
/// Available while the session is closed, when no request stream remains to
/// cancel. Desired subscriptions are keyed by track, so every desired
/// subscription for `track` is removed.
/// @effects-api
fn Session::forget_desired_subscriptions(
  self : Session,
  track : @protocol.TrackName,
) -> Unit {
  self.desired_subscriptions = self.desired_subscriptions.filter(fn(desired) {
    desired.track != track
  })
}

///|
fn Session::remember_desired_subscription(
  self : Session,
  track : @protocol.TrackName,
  parameters : Array[@protocol.MessageParameter],
) -> Unit {
  put_desired_subscription(self.desired_subscriptions, track, parameters)
}

///|
fn Session::forget_desired_subscription(
  self : Session,
  track : @protocol.TrackName,
) -> Unit {
  self.desired_subscriptions = self.desired_subscriptions.filter(fn(desired) {
    desired.track != track
  })
}

///|
fn Session::update_desired_subscription_parameters(
  self : Session,
  track : @protocol.TrackName,
  new_parameters : Array[@protocol.MessageParameter],
) -> Unit {
  match
    self.desired_subscriptions.search_by(fn(desired) { desired.track == track }) {
    Some(index) =>
      self.desired_subscriptions[index] = {
        track: {
          namespace_fields: track.namespace_fields.copy(),
          name: track.name,
        },
        parameters: new_parameters.copy(),
      }
    None => ()
  }
}

///|
fn Session::resubscribe_desired(
  self : Session,
) -> Result[Array[SessionAction], SessionError] {
  for desired in self.desired_subscriptions {
    if range_filters_invalid(desired.parameters, self.peer_max_filter_ranges) {
      return Err(InvalidFilter)
    }
  }
  let actions : Array[SessionAction] = []
  for desired in self.desired_subscriptions {
    match self.start_subscription_request(desired.track, desired.parameters) {
      Ok((_, request_actions)) => actions.append(request_actions)
      Err(error) => return Err(error)
    }
  }
  Ok(actions)
}
