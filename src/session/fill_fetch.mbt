///|
/// Draft 22 §9.20.8: an explicit GROUP_ORDER on the FETCH wins, otherwise a
/// FETCH defaults to Ascending. A fill FETCH inherits its owning subscription's
/// effective order (which may come from DEFAULT_PUBLISHER_GROUP_ORDER).
fn Session::fetch_group_order(
  self : Session,
  fetch : ClientFetch,
) -> @protocol.FetchGroupOrder {
  match @protocol.effective_group_order(fetch.parameters, b"") {
    Err(_) => Ascending
    Ok(order) =>
      if order != Ascending || has_group_order_parameter(fetch.parameters) {
        order
      } else if fetch.fill {
        self.fill_owner_group_order(fetch.drain_owner()).unwrap_or(Ascending)
      } else {
        Ascending
      }
  }
}

///|
fn Session::fill_owner_group_order(
  self : Session,
  owner : RequestId,
) -> @protocol.FetchGroupOrder? {
  match self.requests.track_request(owner) {
    Some(request) => Some(request.group_order)
    None => {
      let mut result : @protocol.FetchGroupOrder? = None
      for (_, inbound) in self.requests.all_inbound_subscriptions() {
        if inbound.request_id == owner {
          result = Some(inbound.group_order)
        }
      }
      result
    }
  }
}

///|
fn has_group_order_parameter(
  parameters : Array[@protocol.MessageParameter],
) -> Bool {
  for parameter in parameters {
    if parameter is GroupOrder(_) {
      return true
    }
  }
  false
}

///|
fn fill_parameter_list(
  parameters : Array[@protocol.MessageParameter],
) -> Array[@protocol.MessageParameter]? {
  for parameter in parameters {
    if parameter is FillParameters(inner) {
      return Some(inner)
    }
  }
  None
}

///|
fn fill_location_filter(
  fill : Array[@protocol.MessageParameter],
  subscription : Array[@protocol.MessageParameter],
) -> @protocol.LocationFilter {
  for parameter in fill {
    if parameter is LocationFilter(filter) {
      return filter
    }
  }
  fetch_location_filter(subscription)
}

///|
fn resolve_fill_range(
  filter : @protocol.LocationFilter,
  largest : (UInt64, UInt64)?,
) -> (@protocol.FetchLocation, @protocol.FetchLocation)? {
  guard largest is Some((largest_group, largest_object)) else { return None }
  let largest_point = @protocol.FetchLocation::{
    group: largest_group,
    object: largest_object,
  }
  let window = match filter {
    Unfiltered =>
      @protocol.fill_range_from_inclusive_bounds(
        { group: 0UL, object: 0UL, },
        largest_point,
      )
    RelativeStart(groups_back) => {
      let group = @protocol.relative_start_group(largest_group, groups_back)
      @protocol.fill_range_from_inclusive_bounds(
        { group, object: 0UL, },
        largest_point,
      )
    }
    NextObject => None
    AbsoluteStart(group, object) =>
      @protocol.fill_range_from_inclusive_bounds(
        { group, object, },
        largest_point,
      )
    AbsoluteGroupRange(group, object, end_group) =>
      @protocol.fill_range_from_inclusive_bounds({ group, object, }, {
        group: end_group,
        object: 0xffffffffffffffffUL,
      })
    AbsoluteRange(group, object, end_group, end_object) =>
      @protocol.fill_range_from_inclusive_bounds({ group, object, }, {
        group: end_group,
        object: end_object,
      })
    @protocol.LocationFilter::.. => None
  }
  match window {
    Some(resolved) => Some((resolved.start, resolved.end))
    None => None
  }
}

///|
fn Session::register_fill_fetch(
  self : Session,
  subscription_request_id : RequestId,
  request_id : RequestId,
  track : @protocol.TrackName,
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
  locally_initiated : Bool,
  parameters : Array[@protocol.MessageParameter],
) -> Unit {
  let fetch = new_client_fetch(
    request_id,
    track,
    start,
    end,
    locally_initiated,
    None,
    parameters,
    self.buffer_counter,
  )
  fetch.core.state = Accepted
  fetch.fill = true
  fetch.fill_owner = Some(subscription_request_id)
  fetch.resolved_range_filters = resolve_range_filters(parameters, b"")
  self.requests.insert_fetch(request_id, fetch)
}

///|
fn Session::update_local_fill_range(
  self : Session,
  request_id : RequestId,
  track : @protocol.TrackName,
  subscription_parameters : Array[@protocol.MessageParameter],
) -> Array[SessionAction] {
  let fill = match self.requests.fetch_record(request_id) {
    Some(value) if value.locally_initiated &&
      value.track == track &&
      value.core.state.is_accepted() => value
    _ => return []
  }
  let filter = fill_location_filter(fill.parameters, subscription_parameters)
  let largest = subscription_largest_location(subscription_parameters)
  if largest is None {
    if fill_filter_has_no_range(filter) {
      return self.remove_fill_fetches(request_id, 0UL)
    }
    return []
  }
  match resolve_fill_range(filter, largest) {
    Some((start, end)) => {
      if fill.data_stream is None {
        fill.start = start
        fill.end = end
      }
      []
    }
    None => self.remove_fill_fetches(request_id, 0UL)
  }
}

///|
/// A fill fetch range that cannot cover any Location without knowing the
/// Largest Object.
fn fill_filter_has_no_range(filter : @protocol.LocationFilter) -> Bool {
  match filter {
    NextObject => true
    AbsoluteRange(start_group, start_object, end_group, end_object) =>
      end_group < start_group ||
      (end_group == start_group && end_object < start_object)
    AbsoluteGroupRange(start_group, _, end_group) => end_group < start_group
    _ => false
  }
}

///|
/// Rebuilds a local subscription's initial fill fetch when a fill data stream
/// arrives for a subscription whose fill fetch was discarded before the peer
/// reported a Largest Object. Only the initial fill fetch (whose Request ID is
/// the subscription Request ID) is restored; fill fetches created by a
/// REQUEST_UPDATE carry the update's Request ID and are not restored after
/// eviction.
fn Session::restore_fill_fetch(self : Session, request_id : RequestId) -> Bool {
  let request = match self.requests.track_request(request_id) {
    Some(value) if value.kind == Subscribing &&
      value.locally_initiated &&
      value.is_accepted() &&
      value.track_alias is Some(_) => value
    _ => return false
  }
  let fill = match request.fill_parameters {
    Some(value) => value
    None => return false
  }
  let parameters = without_fill_parameters(
    @protocol.merge_parameters(request.parameters, fill),
  )
  self.register_fill_fetch(
    request_id,
    request_id,
    request.track,
    fetch_location(0UL, 0UL),
    fetch_location(0xffffffffffffffffUL, 0UL),
    true,
    parameters,
  )
  let filter = fill_location_filter(parameters, request.parameters)
  match
    resolve_fill_range(
      filter,
      subscription_largest_location(request.parameters),
    ) {
    Some((start, end)) =>
      match self.requests.fetch_record(request_id) {
        Some(fetch) => {
          fetch.start = start
          fetch.end = end
        }
        None => ()
      }
    None => ()
  }
  true
}

///|
fn Session::complete_fill_owner_publish_done(
  self : Session,
  request_id : RequestId,
) -> Array[SessionAction] {
  guard self.requests.track_request(request_id) is Some(_) else { return [] }
  let (done, actions) = self.take_ready_publish_done(request_id)
  match done {
    Some(done) => self.emit_notice(Publish(PublishDoneNotice(request_id, done)))
    None => ()
  }
  actions
}

///|
/// Stop fill fetches that are still open for a subscription when its
/// PUBLISH_DONE is released. This runs only after the PUBLISH_DONE drain
/// completes or its timer expires, so in-flight fill Objects are delivered
/// before the stream is cancelled.
fn Session::stop_open_fill_fetches_on_publish_done(
  self : Session,
  subscription_request_id : RequestId,
) -> Array[SessionAction] {
  let actions : Array[SessionAction] = []
  for (_, fetch) in self.requests.all_fetches() {
    if !fetch.fill ||
      fetch.fill_owner != Some(subscription_request_id) ||
      fetch.core.state.is_terminal() ||
      fetch.core.lifetime.cancelled {
      continue
    }
    match fetch.data_stream {
      Some(stream) => {
        if fetch.locally_initiated {
          actions.push(StopReceiving(stream, 0UL))
        } else {
          actions.push(AbortSend(stream, 0UL))
        }
        self.clear_fetch_data_stream(fetch, stream, fetch.locally_initiated)
        fetch.core.state = Terminal
        fetch.core.lifetime = fetch.core.lifetime.advance(Cancel(0UL), false)
      }
      None => ()
    }
  }
  actions
}

///|
fn Session::discard_unopened_fill_fetches(
  self : Session,
  subscription_request_id : RequestId,
) -> Unit {
  for (_, fetch) in self.requests.all_fetches() {
    if fetch.fill &&
      fetch.fill_owner == Some(subscription_request_id) &&
      fetch.data_stream is None &&
      !fetch.core.state.is_terminal() {
      fetch.core.state = Terminal
      fetch.core.lifetime = fetch.core.lifetime.advance(Cancel(0UL), false)
    }
  }
}

///|
fn Session::stop_fill_fetch(
  self : Session,
  fetch : ClientFetch,
  error_code : UInt64,
) -> Array[SessionAction] {
  let actions : Array[SessionAction] = []
  match fetch.data_stream {
    Some(stream) => {
      if fetch.locally_initiated {
        actions.push(StopReceiving(stream, error_code))
      } else {
        actions.push(AbortSend(stream, error_code))
      }
      self.clear_fetch_data_stream(fetch, stream, fetch.locally_initiated)
    }
    None => ()
  }
  fetch.core.state = Terminal
  fetch.core.lifetime = fetch.core.lifetime.advance(Cancel(error_code), false)
  actions
}

///|
fn Session::remove_fill_fetches(
  self : Session,
  subscription_request_id : RequestId,
  error_code : UInt64,
) -> Array[SessionAction] {
  let actions : Array[SessionAction] = []
  for (_, fetch) in self.requests.all_fetches() {
    if !fetch.fill || fetch.fill_owner != Some(subscription_request_id) {
      continue
    }
    actions.append(self.stop_fill_fetch(fetch, error_code))
  }
  actions
}

///|
/// Removes only the fill fetch opened by a specific subscription update, leaving
/// other fill fetches owned by the same subscription intact.
fn Session::remove_update_fill_fetch(
  self : Session,
  subscription_request_id : RequestId,
  request_id : RequestId,
  error_code : UInt64,
) -> Array[SessionAction] {
  match self.requests.fetch_record(request_id) {
    Some(fetch) if fetch.fill &&
      fetch.fill_owner == Some(subscription_request_id) =>
      self.stop_fill_fetch(fetch, error_code)
    _ => []
  }
}

///|
/// Applies a successful REQUEST_UPDATE response to the fill fetch registered
/// when the update was sent. A fill stream opened before REQUEST_OK is
/// validated against the provisional range, so its range is left unchanged.
/// Otherwise the range is resolved from the response or the existing joining
/// location; if it cannot be resolved, only that update's fill fetch is
/// removed.
fn Session::apply_update_fill_range(
  self : Session,
  subscription_request_id : RequestId,
  request_id : RequestId,
  track : @protocol.TrackName,
  fill : Array[@protocol.MessageParameter],
  subscription_parameters : Array[@protocol.MessageParameter],
  largest : (UInt64, UInt64)?,
) -> Array[SessionAction] {
  let fetch = match self.requests.fetch_record(request_id) {
    Some(value) if value.fill &&
      value.fill_owner == Some(subscription_request_id) &&
      value.locally_initiated &&
      value.track == track &&
      value.core.state.is_accepted() => value
    _ => return []
  }
  let filter = fill_location_filter(fill, subscription_parameters)
  if largest is None {
    if fill_filter_has_no_range(filter) {
      return self.remove_update_fill_fetch(
        subscription_request_id, request_id, 0UL,
      )
    }
    return []
  }
  match resolve_fill_range(filter, largest) {
    Some((start, end)) => {
      if fetch.data_stream is None {
        fetch.start = start
        fetch.end = end
      }
      []
    }
    None =>
      self.remove_update_fill_fetch(subscription_request_id, request_id, 0UL)
  }
}
