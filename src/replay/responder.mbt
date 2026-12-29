///|
let request_error_internal : UInt64 = 0x0UL

///|
let request_error_excessive_load : UInt64 = 0x9UL

///|
let request_error_does_not_exist : UInt64 = 0x10UL

///|
let request_error_invalid_range : UInt64 = 0x11UL

///|
/// Limits for queued FETCH responses in a `ReplayResponder`.
///
/// Count limits treat zero as unlimited. `max_pending_bytes` treats zero as a
/// capacity of zero, so no response with objects fits.
pub(all) struct ReplayResponderConfig {
  /// Maximum queued FETCH responses. This limit is used for standalone FETCH
  /// accept decisions and for the fill fetch limit check. A fill fetch whose
  /// response would exceed it is aborted after accept and does not occupy a
  /// queue entry. Zero means unlimited. Default 64.
  max_pending_fetches : Int32
  /// Maximum queued objects across responses that have not been sent yet.
  /// A fill fetch response that would exceed this limit is aborted after accept
  /// (or queued as an empty response if the abort fails). Zero means unlimited.
  /// Default 4096.
  max_pending_objects : Int32
  /// Maximum queued bytes across responses, counting each queued object's
  /// properties and payload bytes. A fill fetch response that would exceed this
  /// limit is aborted after accept (or queued as an empty response if the abort
  /// fails). Zero means no response with objects fits. Default 16 MiB.
  max_pending_bytes : Int64
  /// Whether peer SUBSCRIBE and REQUEST_UPDATE notices are answered. When
  /// false, `handle_notice` returns false and leaves those requests pending.
  /// Default true.
  accept_subscriptions : Bool
}

///|
/// Default `ReplayResponderConfig`: 64 pending fetches, 4096 pending objects,
/// 16 MiB pending bytes, subscriptions accepted.
pub fn ReplayResponderConfig::default() -> ReplayResponderConfig {
  {
    max_pending_fetches: 64,
    max_pending_objects: 4096,
    max_pending_bytes: 16L * 1024L * 1024L,
    accept_subscriptions: true,
  }
}

///|
/// Answers peer SUBSCRIBE, SUBSCRIPTION UPDATE, FETCH, and fill fetch requests
/// from a `TrackHistory`.
///
/// `handle_notice` accepts or rejects a request and queues any response
/// objects. `poll` sends queued responses in insertion order and stops while
/// `SessionOperations::backpressured()` is true. Call `poll` again after the
/// driver is pumped or the peer's FETCH data stream open completes. A fill
/// fetch whose response would exceed the pending limits is aborted after its
/// subscription is accepted.
struct ReplayResponder {
  history : TrackHistory
  config : ReplayResponderConfig
  response_ids : Array[@session.RequestId]
  response_objects : Array[Array[@protocol.FetchObject]]
  response_next : Array[Int32]
  response_bytes : Array[Int64]
  response_fill_owner : Array[@session.RequestId?]
  mut pending_objects : Int32
  mut pending_bytes : Int64
}

///|
/// Create a responder that reads from `history` with `config`, or the default
/// limits when omitted.
pub fn ReplayResponder::new(
  history : TrackHistory,
  config~ : ReplayResponderConfig = ReplayResponderConfig::default(),
) -> ReplayResponder {
  {
    history,
    config,
    response_ids: [],
    response_objects: [],
    response_next: [],
    response_bytes: [],
    response_fill_owner: [],
    pending_objects: 0,
    pending_bytes: 0L,
  }
}

///|
fn replay_request_error(code : UInt64) -> @protocol.RequestErrorMessage {
  { code, retry_interval: 0UL, reason: b"", redirect: b"", }
}

///|
fn replay_has_fill_parameters(
  parameters : Array[@protocol.MessageParameter],
) -> Bool {
  for parameter in parameters {
    if parameter is FillParameters(_) {
      return true
    }
  }
  false
}

///|
fn replay_parameter_group_order(
  parameters : Array[@protocol.MessageParameter],
) -> @protocol.FetchGroupOrder? {
  for parameter in parameters {
    if parameter is GroupOrder(order) {
      return Some(order)
    }
  }
  None
}

///|
/// Resolve the effective group order of a fill fetch: the inner
/// `FILL_PARAMETERS` group order overrides the subscription parameters.
fn replay_fill_group_order(
  outer : Array[@protocol.MessageParameter],
  fallback : Array[@protocol.MessageParameter],
) -> @protocol.FetchGroupOrder {
  for parameter in outer {
    if parameter is FillParameters(inner) {
      match replay_parameter_group_order(inner) {
        Some(order) => return order
        None => ()
      }
    }
  }
  match replay_parameter_group_order(fallback) {
    Some(order) => order
    None => Ascending
  }
}

///|
fn replay_fetch_descending(
  parameters : Array[@protocol.MessageParameter],
) -> Bool {
  match replay_parameter_group_order(parameters) {
    Some(order) => order is Descending
    None => false
  }
}

///|
fn replay_location_filter(
  parameters : Array[@protocol.MessageParameter],
) -> @protocol.LocationFilter {
  for parameter in parameters {
    if parameter is LocationFilter(filter) {
      return filter
    }
  }
  Unfiltered
}

///|
fn replay_inclusive_end(
  end : @protocol.FetchLocation,
) -> @protocol.FetchLocation {
  {
    group: end.group,
    object: if end.object == 0UL {
      0xffffffffffffffffUL
    } else {
      end.object - 1UL
    },
  }
}

///|
fn replay_exclusive_end(
  inclusive : @protocol.FetchLocation,
) -> @protocol.FetchLocation {
  {
    group: inclusive.group,
    object: if inclusive.object == 0xffffffffffffffffUL {
      0UL
    } else {
      inclusive.object + 1UL
    },
  }
}

///|
fn replay_location_after(
  start : @protocol.FetchLocation,
  latest : (UInt64, UInt64),
) -> Bool {
  let (latest_group, latest_object) = latest
  start.group > latest_group ||
  (start.group == latest_group && start.object > latest_object)
}

///|
/// The open bounds the session emits for a relative FETCH when it has no local
/// publisher to resolve the filter against.
fn replay_open_fetch_bounds(
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
) -> Bool {
  start.group == 0UL &&
  start.object == 0UL &&
  end.group == 0xffffffffffffffffUL &&
  end.object == 0UL
}

///|
/// Clamp the inclusive `FETCH_OK` end to the smaller of the requested end and
/// the track's latest stored object. Returns None when the latest object is
/// before `start`.
fn replay_clamp_fetch_end_location(
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
  latest : (UInt64, UInt64)?,
) -> @protocol.FetchLocation? {
  let requested = replay_inclusive_end(end)
  let (latest_group, latest_object) = match latest {
    Some(value) => value
    None => return None
  }
  if latest_group < start.group ||
    (latest_group == start.group && latest_object < start.object) {
    return None
  }
  if latest_group < requested.group ||
    (latest_group == requested.group && latest_object < requested.object) {
    Some({ group: latest_group, object: latest_object, })
  } else {
    Some(requested)
  }
}

///|
fn ReplayResponder::enqueue_response(
  self : ReplayResponder,
  request_id : @session.RequestId,
  objects : Array[@protocol.FetchObject],
  fill_owner~ : @session.RequestId?,
) -> Unit {
  let bytes = history_objects_bytes(objects)
  self.response_ids.push(request_id)
  self.response_objects.push(objects)
  self.response_next.push(0)
  self.response_bytes.push(bytes)
  self.response_fill_owner.push(fill_owner)
  self.pending_objects = self.pending_objects + objects.length()
  self.pending_bytes = self.pending_bytes + bytes
}

///|
fn ReplayResponder::discard_response(
  self : ReplayResponder,
  index : Int32,
) -> Unit {
  let objects = self.response_objects.remove(index)
  let next = self.response_next.remove(index)
  ignore(self.response_ids.remove(index))
  let bytes = self.response_bytes.remove(index)
  ignore(self.response_fill_owner.remove(index))
  self.pending_objects = self.pending_objects - (objects.length() - next)
  self.pending_bytes = self.pending_bytes - bytes
}

///|
fn ReplayResponder::discard_response_for_request(
  self : ReplayResponder,
  request_id : @session.RequestId,
) -> Bool {
  for index = 0; index < self.response_ids.length(); index = index + 1 {
    if self.response_ids[index] == request_id {
      self.discard_response(index)
      return true
    }
  }
  false
}

///|
fn ReplayResponder::discard_fill_responses_for_owner(
  self : ReplayResponder,
  owner : @session.RequestId,
) -> Bool {
  let mut discarded = false
  let mut index = 0
  while index < self.response_ids.length() {
    match self.response_fill_owner[index] {
      Some(value) if value == owner => {
        self.discard_response(index)
        discarded = true
      }
      _ => index = index + 1
    }
  }
  discarded
}

///|
/// Used before accepting a standalone FETCH and before queuing a fill fetch
/// response. A standalone FETCH that would exceed a limit is rejected; a fill
/// fetch whose response would exceed a limit is aborted. An empty response
/// fits the byte limits even when the byte capacity is zero.
fn ReplayResponder::would_exceed_limits(
  self : ReplayResponder,
  objects : Array[@protocol.FetchObject],
) -> Bool {
  let config = self.config
  if config.max_pending_fetches > 0 &&
    self.response_ids.length() + 1 > config.max_pending_fetches.to_int() {
    return true
  }
  if config.max_pending_objects > 0 &&
    self.pending_objects + objects.length() >
    config.max_pending_objects.to_int() {
    return true
  }
  if objects.is_empty() {
    return false
  }
  if config.max_pending_bytes <= 0L {
    return true
  }
  self.pending_bytes + history_objects_bytes(objects) > config.max_pending_bytes
}

///|
/// Queue a fill fetch response, or abort its FETCH data stream when the
/// response would exceed a pending limit. If the abort fails, an empty response
/// is queued so `poll` can still finish the stream.
fn ReplayResponder::queue_fill_response(
  self : ReplayResponder,
  request_id : @session.RequestId,
  fill_owner : @session.RequestId,
  objects : Array[@protocol.FetchObject],
  ops : @driver.SessionOperations,
) -> Unit {
  if self.would_exceed_limits(objects) {
    match ops.abort_fetch(request_id, request_error_excessive_load) {
      Ok(_) => ()
      Err(_) =>
        self.enqueue_response(request_id, [], fill_owner=Some(fill_owner))
    }
  } else {
    self.enqueue_response(request_id, objects, fill_owner=Some(fill_owner))
  }
}

///|
fn ReplayResponder::handle_subscription_requested(
  self : ReplayResponder,
  inbound : @session.InboundRequest,
  track : @protocol.TrackName,
  parameters : Array[@protocol.MessageParameter],
  ops : @driver.SessionOperations,
) -> Bool {
  if !self.config.accept_subscriptions {
    return false
  }
  if !self.history.contains(track) {
    ignore(
      ops.reject_subscription(
        inbound,
        replay_request_error(request_error_does_not_exist),
      ),
    )
    return true
  }
  match ops.accept_subscription(inbound) {
    Ok(_) => {
      if replay_has_fill_parameters(parameters) {
        match ops.fill_fetch_bounds(inbound.request_id()) {
          Some((start, end)) => {
            let descending = replay_fill_group_order(parameters, parameters)
              is Descending
            let objects = self.history.range(track, start, end, descending~)
            self.queue_fill_response(
              inbound.request_id(),
              inbound.request_id(),
              objects,
              ops,
            )
          }
          None => ()
        }
      }
      true
    }
    Err(_) => {
      ignore(
        ops.reject_subscription(
          inbound,
          replay_request_error(request_error_internal),
        ),
      )
      true
    }
  }
}

///|
fn ReplayResponder::handle_subscription_update_requested(
  self : ReplayResponder,
  update : @session.InboundRequestUpdate,
  requested_parameters : Array[@protocol.MessageParameter],
  effective_parameters : Array[@protocol.MessageParameter],
  ops : @driver.SessionOperations,
) -> Bool {
  if !self.config.accept_subscriptions {
    return false
  }
  let track = match ops.subscription_track(update.stream()) {
    Some(track) => track
    None => {
      ignore(
        ops.reject_subscription_update(
          update,
          replay_request_error(request_error_does_not_exist),
        ),
      )
      return true
    }
  }
  if !self.history.contains(track) {
    ignore(
      ops.reject_subscription_update(
        update,
        replay_request_error(request_error_does_not_exist),
      ),
    )
    return true
  }
  let response = @protocol.RequestOkMessage::{
    parameters: match self.history.latest(track) {
      Some((group_id, object_id)) => [LargestObject(group_id, object_id)]
      None => []
    },
    properties: b"",
  }
  match ops.accept_subscription_update(update, response) {
    Ok(_) => {
      if replay_has_fill_parameters(requested_parameters) {
        match ops.fill_fetch_bounds(update.update_id()) {
          Some((start, end)) => {
            let descending = replay_fill_group_order(
                requested_parameters, effective_parameters,
              )
              is Descending
            let objects = self.history.range(track, start, end, descending~)
            self.queue_fill_response(
              update.update_id(),
              update.request_id(),
              objects,
              ops,
            )
          }
          None => ()
        }
      }
      true
    }
    Err(_) => {
      ignore(
        ops.reject_subscription_update(
          update,
          replay_request_error(request_error_internal),
        ),
      )
      true
    }
  }
}

///|
fn ReplayResponder::handle_fetch_requested(
  self : ReplayResponder,
  inbound : @session.InboundRequest,
  track : @protocol.TrackName,
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
  parameters : Array[@protocol.MessageParameter],
  ops : @driver.SessionOperations,
) -> Bool {
  if !self.history.contains(track) {
    ignore(
      ops.reject_fetch(
        inbound,
        replay_request_error(request_error_does_not_exist),
      ),
    )
    return true
  }
  let filter = replay_location_filter(parameters)
  let open_bounds = replay_open_fetch_bounds(start, end)
  let (range_start, range_end) = match filter {
    RelativeStart(groups_back) =>
      if open_bounds {
        let latest = match self.history.latest(track) {
          Some(value) => value
          None => {
            ignore(
              ops.reject_fetch(
                inbound,
                replay_request_error(request_error_invalid_range),
              ),
            )
            return true
          }
        }
        let resolved_start = @protocol.FetchLocation::{
          group: @moq_core.relative_start_group(latest.0, groups_back),
          object: 0UL,
        }
        if replay_location_after(resolved_start, latest) {
          ignore(
            ops.reject_fetch(
              inbound,
              replay_request_error(request_error_invalid_range),
            ),
          )
          return true
        }
        let resolved_end = replay_exclusive_end({
          group: latest.0,
          object: latest.1,
        })
        (resolved_start, resolved_end)
      } else {
        (start, end)
      }
    NextObject =>
      if open_bounds {
        ignore(
          ops.reject_fetch(
            inbound,
            replay_request_error(request_error_invalid_range),
          ),
        )
        return true
      } else {
        (start, end)
      }
    _ => (start, end)
  }
  let end_location = match
    replay_clamp_fetch_end_location(
      range_start,
      range_end,
      self.history.latest(track),
    ) {
    Some(location) => location
    None => {
      ignore(
        ops.reject_fetch(
          inbound,
          replay_request_error(request_error_invalid_range),
        ),
      )
      return true
    }
  }
  let objects = self.history.range(
    track,
    range_start,
    range_end,
    descending=replay_fetch_descending(parameters),
  )
  if self.would_exceed_limits(objects) {
    ignore(
      ops.reject_fetch(
        inbound,
        replay_request_error(request_error_excessive_load),
      ),
    )
    return true
  }
  let response = @protocol.FetchOkMessage::{
    end_of_track: 0,
    end_location,
    parameters: [],
    track_properties: b"",
  }
  match ops.accept_fetch(inbound, response) {
    Ok(_) => {
      self.enqueue_response(inbound.request_id(), objects, fill_owner=None)
      true
    }
    Err(_) => {
      ignore(
        ops.reject_fetch(inbound, replay_request_error(request_error_internal)),
      )
      true
    }
  }
}

///|
/// Handle one session notice.
///
/// Returns true when the notice was a peer SUBSCRIBE, SUBSCRIPTION UPDATE, or
/// FETCH that this responder answered (accepted or rejected), or when a
/// `PeerFetchResetNotice`, `PeerFetchCancelledNotice`, or
/// `PeerSubscriptionEndedNotice` discarded a queued response. Unrelated
/// notices, and subscription notices while `accept_subscriptions` is false,
/// return false. A fill fetch whose response would exceed the pending limits is
/// aborted after the subscription is accepted.
pub fn ReplayResponder::handle_notice(
  self : ReplayResponder,
  notice : @session.SessionNotice,
  ops : @driver.SessionOperations,
) -> Bool {
  match notice {
    Subscribe(PeerSubscriptionRequestedNotice(inbound, track, parameters)) =>
      self.handle_subscription_requested(inbound, track, parameters, ops)
    Subscribe(
      PeerSubscriptionUpdateRequestedNotice(
        update,
        requested_parameters,
        effective_parameters,
      ),
    ) =>
      self.handle_subscription_update_requested(
        update, requested_parameters, effective_parameters, ops,
      )
    Subscribe(PeerSubscriptionEndedNotice(inbound, _)) =>
      self.discard_fill_responses_for_owner(inbound.request_id())
    Subscribe(_) => false
    Fetch(PeerFetchRequestedNotice(inbound, track, start, end, parameters)) =>
      self.handle_fetch_requested(inbound, track, start, end, parameters, ops)
    Fetch(PeerFetchResetNotice(request_id, _, _)) =>
      self.discard_response_for_request(request_id)
    Fetch(PeerFetchCancelledNotice(inbound, _)) =>
      self.discard_response_for_request(inbound.request_id())
    Fetch(_) => false
    Control(_)
    | Publish(_)
    | SubscribeTracks(_)
    | Namespace(_)
    | TrackStatus(_)
    | Object(_)
    | Datagram(_)
    | Stream(_)
    | Lifecycle(_) => false
    @session.SessionNotice::.. => false
  }
}

///|
/// End the FETCH data stream of a response that cannot be sent. A fill fetch
/// is aborted without touching its subscription; a standalone peer FETCH is
/// cancelled through its request stream.
fn ReplayResponder::abort_failed_response(
  self : ReplayResponder,
  index : Int32,
  ops : @driver.SessionOperations,
) -> Unit {
  let request_id = self.response_ids[index]
  if self.response_fill_owner[index] is Some(_) {
    ignore(ops.abort_fetch(request_id, 1UL))
  } else {
    ignore(ops.cancel_request(request_id))
  }
}

///|
/// Send queued FETCH responses in insertion order.
///
/// Does nothing while `ops.is_closed()`. While `ops.backpressured()` is true
/// no object or FIN is sent and the remaining work stays queued. A
/// `Session(UnknownStream)` result from `send_fetch_object` or `finish_fetch`
/// means the FETCH data stream has not opened yet; that response is kept for
/// the next `poll` and the poll moves on to the next response. Any other error
/// aborts a fill fetch stream or cancels a standalone fetch before discarding
/// that response.
pub fn ReplayResponder::poll(
  self : ReplayResponder,
  ops : @driver.SessionOperations,
) -> Unit {
  if ops.is_closed() || ops.backpressured() {
    return
  }
  let mut index = 0
  while index < self.response_ids.length() {
    let request_id = self.response_ids[index]
    let objects = self.response_objects[index]
    let mut retry_later = false
    let mut discard = false
    while self.response_next[index] < objects.length() {
      if ops.backpressured() {
        return
      }
      let object = objects[self.response_next[index]]
      match ops.send_fetch_object(request_id, object) {
        Ok(_) => {
          self.response_next[index] = self.response_next[index] + 1
          let size = history_object_size(object)
          self.response_bytes[index] = self.response_bytes[index] - size
          self.pending_objects = self.pending_objects - 1
          self.pending_bytes = self.pending_bytes - size
        }
        Err(Session(UnknownStream)) => {
          retry_later = true
          break
        }
        Err(_) => {
          self.abort_failed_response(index, ops)
          discard = true
          break
        }
      }
    }
    if discard {
      self.discard_response(index)
      continue
    }
    if retry_later {
      index = index + 1
      continue
    }
    if ops.backpressured() {
      return
    }
    match ops.finish_fetch(request_id) {
      Ok(_) => {
        self.discard_response(index)
        continue
      }
      Err(Session(UnknownStream)) => {
        index = index + 1
        continue
      }
      Err(_) => {
        self.abort_failed_response(index, ops)
        self.discard_response(index)
        continue
      }
    }
  }
}

///|
/// Number of queued FETCH responses. A response stays queued until
/// `finish_fetch` returns `Ok`; after that the FIN has been handed to the
/// session and the response is removed.
pub fn ReplayResponder::pending_fetches(self : ReplayResponder) -> Int32 {
  self.response_ids.length()
}

///|
/// End every queued response's FETCH data stream and drop the responses.
///
/// A fill fetch is aborted with `abort_fetch(request_id, 1)` and a standalone
/// fetch is cancelled with `cancel_request(request_id)` before the queue and
/// pending totals are cleared. Errors from those calls are ignored. A data
/// stream that opens after `clear` is aborted by the session without sending a
/// header or FIN.
pub fn ReplayResponder::clear(
  self : ReplayResponder,
  ops : @driver.SessionOperations,
) -> Unit {
  for index = 0; index < self.response_ids.length(); index = index + 1 {
    let request_id = self.response_ids[index]
    if self.response_fill_owner[index] is Some(_) {
      ignore(ops.abort_fetch(request_id, 1UL))
    } else {
      ignore(ops.cancel_request(request_id))
    }
  }
  self.response_ids.clear()
  self.response_objects.clear()
  self.response_next.clear()
  self.response_bytes.clear()
  self.response_fill_owner.clear()
  self.pending_objects = 0
  self.pending_bytes = 0L
}
