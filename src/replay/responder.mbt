///|
/// Count and byte limits treat zero as a capacity of zero: zero queued fetches
/// accepts no response, zero queued objects accepts no objects, and zero
/// queued bytes accepts no response with objects.
pub(all) struct ReplayResponderConfig {
  /// Maximum queued FETCH responses. This limit is used for standalone FETCH
  /// accept decisions and for the fill fetch limit check. A fill fetch whose
  /// response would exceed a limit is aborted after accept. If the abort fails
  /// and this limit still has room, the responder queues an empty response
  /// instead. If the abort also fails when this limit has no room (including
  /// zero), the responder drops the response and sends neither a response nor
  /// an abort, so the accepted fill fetch stays unanswered until the peer or
  /// session cancels it; the responder has no session-level fallback. Zero
  /// accepts no response.
  max_pending_fetches : UInt64
  /// Maximum queued objects across responses that have not been sent yet.
  /// A fill fetch response that would exceed this limit is aborted after accept
  /// (or queued as an empty response if the abort fails and max_pending_fetches
  /// still has room; otherwise dropped as documented there). Zero accepts no
  /// objects.
  max_pending_objects : UInt64
  /// Maximum queued bytes across responses, counting each queued object's
  /// properties and payload bytes. A fill fetch response that would exceed this
  /// limit is aborted after accept (or queued as an empty response if the abort
  /// fails and max_pending_fetches still has room; otherwise dropped as
  /// documented there). Zero accepts no response with objects.
  max_pending_bytes : UInt64
  /// Whether peer SUBSCRIBE and REQUEST_UPDATE notices are answered. When
  /// false, `handle_notice` returns false and leaves those requests pending.
  accept_subscriptions : Bool
}

///|
#warnings("-missing_doc")
pub fn ReplayResponderConfig::default() -> ReplayResponderConfig {
  {
    max_pending_fetches: 64UL,
    max_pending_objects: 4096UL,
    max_pending_bytes: 16UL * 1024UL * 1024UL,
    accept_subscriptions: true,
  }
}

///|
priv struct ResponseEntry {
  request_id : @session.RequestId
  objects : Array[@protocol.FetchObject]
  mut next : Int32
  mut bytes : UInt64
  fill_owner : @session.RequestId?
}

///|
struct ReplayResponder {
  history : TrackHistory
  config : ReplayResponderConfig
  responses : Array[ResponseEntry]
  mut pending_objects : UInt64
  mut pending_bytes : UInt64
}

///|
#warnings("-missing_doc")
pub fn ReplayResponder::new(
  history : TrackHistory,
  config~ : ReplayResponderConfig = ReplayResponderConfig::default(),
) -> ReplayResponder {
  { history, config, responses: [], pending_objects: 0UL, pending_bytes: 0UL, }
}

///|
fn replay_request_error(code : UInt64) -> @protocol.RequestErrorMessage {
  { code, retry_interval: 0UL, reason: b"", redirect: b"", }
}

///|
fn replay_object_size(object : @protocol.FetchObject) -> UInt64 {
  object.properties.length().to_uint64() + object.payload.length().to_uint64()
}

///|
fn replay_objects_bytes(objects : Array[@protocol.FetchObject]) -> UInt64 {
  let mut total = 0UL
  for object in objects {
    total = total + replay_object_size(object)
  }
  total
}

///|
/// Applies the Range Filter parameters before the responder accounts for a
/// response, matching the objects the session will actually send.
fn replay_filter_objects(
  objects : Array[@protocol.FetchObject],
  parameters : Array[@protocol.MessageParameter],
) -> Array[@protocol.FetchObject] {
  let filtered : Array[@protocol.FetchObject] = []
  for object in objects {
    if @protocol.range_filters_allow_object(
        parameters,
        b"",
        object.subgroup_id,
        object.object_id,
        Some(object.publisher_priority),
        object.properties,
      ) {
      filtered.push(object)
    }
  }
  filtered
}

///|
fn replay_largest_location(
  latest : (UInt64, UInt64)?,
) -> @protocol.FetchLocation? {
  match latest {
    Some((group_id, object_id)) => Some({ group: group_id, object: object_id, })
    None => None
  }
}

///|
fn ReplayResponder::enqueue_response(
  self : ReplayResponder,
  request_id : @session.RequestId,
  objects : Array[@protocol.FetchObject],
  fill_owner~ : @session.RequestId?,
) -> Unit {
  let bytes = replay_objects_bytes(objects)
  self.responses.push({ request_id, objects, next: 0, bytes, fill_owner, })
  self.pending_objects = self.pending_objects + objects.length().to_uint64()
  self.pending_bytes = self.pending_bytes + bytes
}

///|
fn ReplayResponder::discard_response(
  self : ReplayResponder,
  index : Int32,
) -> Unit {
  let entry = self.responses.remove(index)
  let remaining = (entry.objects.length() - entry.next).to_uint64()
  self.pending_objects = self.pending_objects - remaining
  self.pending_bytes = self.pending_bytes - entry.bytes
}

///|
fn ReplayResponder::discard_response_for_request(
  self : ReplayResponder,
  request_id : @session.RequestId,
) -> Bool {
  for index = 0; index < self.responses.length(); index = index + 1 {
    if self.responses[index].request_id == request_id {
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
  while index < self.responses.length() {
    match self.responses[index].fill_owner {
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
fn ReplayResponder::would_exceed_limits(
  self : ReplayResponder,
  objects : Array[@protocol.FetchObject],
) -> Bool {
  let config = self.config
  if !self.has_pending_fetch_capacity() {
    return true
  }
  if self.pending_objects + objects.length().to_uint64() >
    config.max_pending_objects {
    return true
  }
  if objects.is_empty() {
    return false
  }
  if config.max_pending_bytes == 0UL {
    return true
  }
  self.pending_bytes + replay_objects_bytes(objects) > config.max_pending_bytes
}

///|
fn ReplayResponder::has_pending_fetch_capacity(self : ReplayResponder) -> Bool {
  self.responses.length().to_uint64() < self.config.max_pending_fetches
}

///|
fn ReplayResponder::queue_fill_response(
  self : ReplayResponder,
  request_id : @session.RequestId,
  fill_owner : @session.RequestId,
  objects : Array[@protocol.FetchObject],
  ops : @driver.SessionOperations,
) -> Unit {
  if self.would_exceed_limits(objects) {
    match ops.abort_fetch(request_id, @protocol.request_error_excessive_load) {
      Ok(_) => ()
      Err(_) =>
        if self.has_pending_fetch_capacity() {
          self.enqueue_response(request_id, [], fill_owner=Some(fill_owner))
        }
      // With no fetch capacity the empty fallback cannot be queued; drop the
      // response without sending a response or an abort (documented on
      // ReplayResponderConfig::max_pending_fetches).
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
        replay_request_error(@protocol.request_error_does_not_exist),
      ),
    )
    return true
  }
  match ops.accept_subscription(inbound) {
    Ok(_) => {
      match @protocol.fill_parameters(parameters) {
        Some(fill) =>
          match ops.fill_fetch_bounds(inbound.request_id()) {
            Some((start, end)) => {
              let descending = @protocol.fill_group_order(parameters, b"")
                is Descending
              let objects = self.history.range(track, start, end, descending~)
              let filter_parameters = @protocol.without_fill_parameters(
                @protocol.merge_parameters(parameters, fill),
              )
              let objects = replay_filter_objects(objects, filter_parameters)
              self.queue_fill_response(
                inbound.request_id(),
                inbound.request_id(),
                objects,
                ops,
              )
            }
            None => ()
          }
        None => ()
      }
      true
    }
    Err(_) => {
      ignore(
        ops.reject_subscription(
          inbound,
          replay_request_error(@protocol.request_error_internal_error),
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
          replay_request_error(@protocol.request_error_does_not_exist),
        ),
      )
      return true
    }
  }
  if !self.history.contains(track) {
    ignore(
      ops.reject_subscription_update(
        update,
        replay_request_error(@protocol.request_error_does_not_exist),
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
      match @protocol.fill_parameters(requested_parameters) {
        Some(fill) =>
          match ops.fill_fetch_bounds(update.update_id()) {
            Some((start, end)) => {
              let descending = @protocol.fill_group_order(
                  requested_parameters,
                  b"",
                  fallback=effective_parameters,
                )
                is Descending
              let objects = self.history.range(track, start, end, descending~)
              let filter_parameters = @protocol.without_fill_parameters(
                @protocol.merge_parameters(effective_parameters, fill),
              )
              let objects = replay_filter_objects(objects, filter_parameters)
              self.queue_fill_response(
                update.update_id(),
                update.request_id(),
                objects,
                ops,
              )
            }
            None => ()
          }
        None => ()
      }
      true
    }
    Err(_) => {
      ignore(
        ops.reject_subscription_update(
          update,
          replay_request_error(@protocol.request_error_internal_error),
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
  bounds : @session.PeerFetchBounds,
  parameters : Array[@protocol.MessageParameter],
  ops : @driver.SessionOperations,
) -> Bool {
  if !self.history.contains(track) {
    ignore(
      ops.reject_fetch(
        inbound,
        replay_request_error(@protocol.request_error_does_not_exist),
      ),
    )
    return true
  }
  let latest = self.history.latest(track)
  let (range_start, range_end) = match bounds {
    Resolved(start, end) => (start, end)
    Unresolved =>
      match
        @protocol.resolve_peer_fetch_window(
          @protocol.location_filter(parameters),
          replay_largest_location(latest),
        ) {
        Some(window) => (window.start, window.end)
        None => {
          ignore(
            ops.reject_fetch(
              inbound,
              replay_request_error(@protocol.request_error_invalid_range),
            ),
          )
          return true
        }
      }
    @session.PeerFetchBounds::.. => {
      ignore(
        ops.reject_fetch(
          inbound,
          replay_request_error(@protocol.request_error_invalid_range),
        ),
      )
      return true
    }
  }
  let end_location = match
    @protocol.fetch_clamped_end_location(
      range_start,
      range_end,
      replay_largest_location(latest),
    ) {
    Some(location) => location
    None => {
      ignore(
        ops.reject_fetch(
          inbound,
          replay_request_error(@protocol.request_error_invalid_range),
        ),
      )
      return true
    }
  }
  let descending = @protocol.fetch_group_order(parameters) is Descending
  let objects = self.history.range(track, range_start, range_end, descending~)
  let objects = replay_filter_objects(objects, parameters)
  if self.would_exceed_limits(objects) {
    ignore(
      ops.reject_fetch(
        inbound,
        replay_request_error(@protocol.request_error_excessive_load),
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
        ops.reject_fetch(
          inbound,
          replay_request_error(@protocol.request_error_internal_error),
        ),
      )
      true
    }
  }
}

///|
/// Returns true when the notice was a peer SUBSCRIBE, SUBSCRIPTION UPDATE, or
/// FETCH that this responder answered (accepted or rejected), or when a
/// `PeerFetchResetNotice`, `PeerFetchCancelledNotice`, or
/// `PeerSubscriptionEndedNotice` discarded a queued response. Unrelated
/// notices, and subscription notices while `accept_subscriptions` is false,
/// return false.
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
    Fetch(PeerFetchRequestedNotice(inbound, track, bounds, parameters)) =>
      self.handle_fetch_requested(inbound, track, bounds, parameters, ops)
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
    | Lifecycle(_)
    | Track(_) => false
    @session.SessionNotice::.. => false
  }
}

///|
fn replay_abort_failed_response(
  entry : ResponseEntry,
  ops : @driver.SessionOperations,
) -> Unit {
  if entry.fill_owner is Some(_) {
    ignore(ops.abort_fetch(entry.request_id, 1UL))
  } else {
    ignore(ops.cancel_request(entry.request_id))
  }
}

///|
/// Sends queued FETCH responses in insertion order.
///
/// Does nothing while `ops.is_closed()`. While `ops.backpressured()` is true
/// no object or FIN is sent and the remaining work stays queued. A
/// `Session(UnknownStream)` result from `send_fetch_object` or `finish_fetch`
/// keeps that response for the next `poll` and moves on to the next response.
/// Any other error aborts a fill fetch stream or cancels a standalone fetch
/// before discarding that response.
pub fn ReplayResponder::poll(
  self : ReplayResponder,
  ops : @driver.SessionOperations,
) -> Unit {
  if ops.is_closed() || ops.backpressured() {
    return
  }
  let mut index = 0
  while index < self.responses.length() {
    let entry = self.responses[index]
    let request_id = entry.request_id
    let objects = entry.objects
    let mut retry_later = false
    let mut discard = false
    while entry.next < objects.length() {
      if ops.backpressured() {
        return
      }
      let object = objects[entry.next]
      match ops.send_fetch_object(request_id, object) {
        Ok(_) => {
          entry.next = entry.next + 1
          let size = replay_object_size(object)
          entry.bytes = entry.bytes - size
          self.pending_objects = self.pending_objects - 1UL
          self.pending_bytes = self.pending_bytes - size
        }
        Err(Session(UnknownStream)) => {
          retry_later = true
          break
        }
        Err(_) => {
          replay_abort_failed_response(entry, ops)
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
        replay_abort_failed_response(entry, ops)
        self.discard_response(index)
        continue
      }
    }
  }
}

///|
/// Number of queued FETCH responses. A response is removed when `finish_fetch`
/// returns `Ok` (the FIN has been handed to the session) or when a send error
/// aborts its stream.
pub fn ReplayResponder::pending_fetches(self : ReplayResponder) -> Int32 {
  self.responses.length()
}

///|
/// A fill fetch is aborted and a standalone fetch is cancelled before the
/// queue and pending totals are cleared; errors from those calls are ignored.
/// A data stream that opens after `clear` is aborted by the session without
/// sending a header or FIN.
pub fn ReplayResponder::clear(
  self : ReplayResponder,
  ops : @driver.SessionOperations,
) -> Unit {
  for entry in self.responses {
    if entry.fill_owner is Some(_) {
      ignore(ops.abort_fetch(entry.request_id, 1UL))
    } else {
      ignore(ops.cancel_request(entry.request_id))
    }
  }
  self.responses.clear()
  self.pending_objects = 0UL
  self.pending_bytes = 0UL
}
