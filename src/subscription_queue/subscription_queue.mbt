///|
#warnings("-missing_doc")
#derive(Eq, Debug)
pub(all) struct SubscriptionQueueConfig {
  /// Delay in milliseconds before a request deferred by backpressure or a
  /// pending update is retried. Zero retries on the next poll without waiting.
  retry_interval_ms : UInt64
  /// Maximum number of queued entries. Zero accepts no new entries. Updating an
  /// existing queued entry is always allowed.
  max_entries : UInt64
}

///|
#warnings("-missing_doc")
pub fn SubscriptionQueueConfig::default() -> SubscriptionQueueConfig {
  { retry_interval_ms: 100UL, max_entries: 1024UL, }
}

///|
#warnings("-missing_doc")
#non_exhaustive
#derive(Eq, Debug)
pub(all) enum SubscriptionQueueEvent {
  SubscribeSent(@protocol.TrackName, @session.RequestId)
  /// Issued for subscription `request_id`; the second value is the update
  /// request ID assigned by the session.
  UpdateSent(@session.RequestId, @session.RequestId)
  SubscribeFailed(@protocol.TrackName, @driver.SessionOperationError)
  UpdateFailed(@session.RequestId, @driver.SessionOperationError)
}

///|
priv enum QueueKey {
  Track(@protocol.TrackName)
  Request(@session.RequestId)
}

///|
fn queue_track_key(track : @protocol.TrackName) -> String {
  "t:" + @primitives.track_name_key(track.namespace_fields, track.name)
}

///|
fn queue_request_key(request_id : @session.RequestId) -> String {
  "r:\{request_id.to_uint64()}"
}

///|
/// Readiness is driven by session notices only: a SUBSCRIBE issued by this
/// queue starts as `Awaiting` until its established notice arrives, and an
/// unknown request id is issued immediately so the session can report the
/// terminal error.
priv enum RequestReadiness {
  Awaiting
  Established
}

///|
priv struct QueueEntry {
  key : QueueKey
  mut parameters : Array[@protocol.MessageParameter]
  mut previous_groups : UInt64?
  mut ready_at : UInt64
  mut in_flight : Bool
  mut in_flight_update : @session.RequestId?
  mut has_pending : Bool
}

///|
struct SubscriptionQueue {
  config : SubscriptionQueueConfig
  entries : Map[String, QueueEntry]
  order : Array[String]
  readiness : Map[String, RequestReadiness]
  mut stopped : Bool
}

///|
#warnings("-missing_doc")
pub fn SubscriptionQueue::new(
  config~ : SubscriptionQueueConfig = SubscriptionQueueConfig::default(),
) -> SubscriptionQueue {
  { config, entries: {}, order: [], readiness: {}, stopped: false, }
}

///|
/// A SUBSCRIBE that is still queued for the same track is replaced with the
/// latest parameters, keeping its queue position. A new entry is ignored when
/// `max_entries` is reached.
pub fn SubscriptionQueue::subscribe(
  self : SubscriptionQueue,
  track : @protocol.TrackName,
  parameters~ : Array[@protocol.MessageParameter] = [],
) -> Unit {
  self.enqueue_subscribe(track, parameters, None)
}

///|
/// Queue a `SUBSCRIBE` that asks for the largest group plus `previous_groups`
/// earlier groups in the same message.
pub fn SubscriptionQueue::subscribe_latest(
  self : SubscriptionQueue,
  track : @protocol.TrackName,
  previous_groups : UInt64,
  parameters~ : Array[@protocol.MessageParameter] = [],
) -> Unit {
  self.enqueue_subscribe(track, parameters, Some(previous_groups))
}

///|
/// A queued or in-flight update for the same subscription is replaced with the
/// latest parameters, keeping its queue position. At most one update per
/// subscription is in flight until its accepted or rejected notice arrives.
/// A new entry is ignored when `max_entries` is reached.
pub fn SubscriptionQueue::update(
  self : SubscriptionQueue,
  request_id : @session.RequestId,
  parameters : Array[@protocol.MessageParameter],
) -> Unit {
  self.enqueue_update(request_id, parameters, None)
}

///|
/// Queue a `REQUEST_UPDATE` that asks for the largest group plus
/// `previous_groups` earlier groups in the same message.
pub fn SubscriptionQueue::update_latest(
  self : SubscriptionQueue,
  request_id : @session.RequestId,
  previous_groups : UInt64,
  parameters~ : Array[@protocol.MessageParameter] = [],
) -> Unit {
  self.enqueue_update(request_id, parameters, Some(previous_groups))
}

///|
/// Drop a queued subscribe for `track` that has not been issued yet.
pub fn SubscriptionQueue::cancel_subscribe(
  self : SubscriptionQueue,
  track : @protocol.TrackName,
) -> Unit {
  ignore(self.remove_key(queue_track_key(track)))
}

///|
/// Drop a queued or in-flight update for `request_id`.
pub fn SubscriptionQueue::cancel_update(
  self : SubscriptionQueue,
  request_id : @session.RequestId,
) -> Unit {
  ignore(self.remove_key(queue_request_key(request_id)))
}

///|
/// Update accepted/rejected notices release the in-flight update only when
/// their update ID matches the issued update, the subscribe established notice
/// establishes readiness and releases a deferred update, subscribe-ended and
/// subscribe-rejected notices drop queued updates and readiness, and GOAWAY or
/// session end stops issuance until `clear`.
pub fn SubscriptionQueue::on_notice(
  self : SubscriptionQueue,
  notice : @session.SessionNotice,
) -> Unit {
  match notice {
    Control(control_notice) =>
      match control_notice {
        ControlGoAwayReceivedNotice(_, _) => self.stopped = true
        _ => ()
      }
    Lifecycle(lifecycle_notice) =>
      match lifecycle_notice {
        SessionEndedNotice(_) => self.stopped = true
        _ => ()
      }
    Subscribe(subscribe_notice) =>
      match subscribe_notice {
        LocalSubscribeEstablishedNotice(request_id, _) =>
          self.release_established(request_id)
        LocalSubscriptionUpdateAcceptedNotice(request_id, update_id, _) =>
          self.release_update(request_id, update_id)
        LocalSubscriptionUpdateRejectedNotice(request_id, update_id, _) =>
          self.release_update(request_id, update_id)
        LocalSubscriptionEndedNotice(request_id, _, _) =>
          self.drop_update(request_id)
        LocalSubscribeRejectedNotice(request_id, _) =>
          self.drop_update(request_id)
        _ => ()
      }
    Publish(_) => ()
    SubscribeTracks(_) => ()
    Fetch(_) => ()
    Namespace(_) => ()
    TrackStatus(_) => ()
    Object(_) => ()
    Datagram(_) => ()
    Stream(_) => ()
    Track(_) => ()
    @session.SessionNotice::.. => ()
  }
}

///|
/// Issues ready entries in insertion order.
///
/// Nothing is issued while the session is closed or the peer sent a GOAWAY;
/// queued entries are retained and the queue becomes stopped. While the driver
/// is backpressured, unsent entries are deferred by `retry_interval_ms`. A
/// `RequestUpdatePending` rejection defers that entry without emitting an
/// event. An update whose subscription was issued by this queue and has not
/// received its established notice is skipped without a retry deadline until
/// that notice arrives.
pub fn SubscriptionQueue::poll(
  self : SubscriptionQueue,
  ops : @driver.SessionOperations,
  now_ms : UInt64,
) -> Array[SubscriptionQueueEvent] {
  let events : Array[SubscriptionQueueEvent] = []
  if self.stopped {
    return events
  }
  if ops.is_closed() || ops.goaway_received() {
    self.stopped = true
    return events
  }
  if ops.backpressured() {
    self.defer_unsent(
      @primitives.deadline_after(now_ms, self.config.retry_interval_ms),
    )
    return events
  }
  let mut index = 0
  while index < self.order.length() {
    if ops.is_closed() || ops.goaway_received() {
      self.stopped = true
      break
    }
    let key_string = self.order[index]
    let entry = match self.entries.get(key_string) {
      Some(entry) => entry
      None => {
        ignore(self.order.remove(index))
        continue
      }
    }
    if !entry.has_pending || entry.in_flight || entry.ready_at > now_ms {
      index = index + 1
      continue
    }
    if ops.backpressured() {
      self.defer_unsent(
        @primitives.deadline_after(now_ms, self.config.retry_interval_ms),
      )
      break
    }
    match entry.key {
      Request(request_id) =>
        match self.readiness.get(queue_request_key(request_id)) {
          Some(Awaiting) => {
            index = index + 1
            continue
          }
          _ => ()
        }
      Track(_) => ()
    }
    let outcome = match entry.key {
      Track(track) =>
        match entry.previous_groups {
          Some(previous_groups) =>
            ops.subscribe_latest(
              track,
              previous_groups,
              parameters=entry.parameters,
            )
          None => ops.subscribe_track(track, parameters=entry.parameters)
        }
      Request(request_id) =>
        match entry.previous_groups {
          Some(previous_groups) =>
            ops.update_subscription_latest(
              request_id,
              previous_groups,
              parameters=entry.parameters,
            )
          None => ops.update_subscription(request_id, entry.parameters)
        }
    }
    match outcome {
      Ok(sent_id) =>
        match entry.key {
          Track(track) => {
            self.readiness[queue_request_key(sent_id)] = Awaiting
            ignore(self.remove_key(key_string))
            events.push(SubscribeSent(track, sent_id))
          }
          Request(request_id) => {
            entry.in_flight = true
            entry.in_flight_update = Some(sent_id)
            entry.has_pending = false
            entry.parameters = []
            entry.previous_groups = None
            events.push(UpdateSent(request_id, sent_id))
            index = index + 1
          }
        }
      Err(error) =>
        match error {
          Session(RequestUpdatePending) => {
            entry.ready_at = @primitives.deadline_after(
              now_ms,
              self.config.retry_interval_ms,
            )
            index = index + 1
          }
          Session(SessionDraining) | Session(SessionClosed) => {
            self.stopped = true
            break
          }
          _ => {
            match entry.key {
              Track(track) => events.push(SubscribeFailed(track, error))
              Request(request_id) =>
                events.push(UpdateFailed(request_id, error))
            }
            ignore(self.remove_key(key_string))
          }
        }
    }
  }
  events
}

///|
/// Earliest time at which a poll can issue a queued entry, or `None` when
/// stopped, when the queue is empty, or when every entry with unsent
/// parameters is an in-flight update or awaits a subscription established
/// notice. An entry that awaits its established notice is released by that
/// notice, not by a timer.
pub fn SubscriptionQueue::next_deadline_ms(self : SubscriptionQueue) -> UInt64? {
  if self.stopped {
    return None
  }
  let mut earliest : UInt64? = None
  for key_string in self.order {
    match self.entries.get(key_string) {
      Some(entry) =>
        if entry.has_pending &&
          !entry.in_flight &&
          !self.request_awaits_established(key_string) {
          earliest = match earliest {
            None => Some(entry.ready_at)
            Some(value) =>
              if entry.ready_at < value {
                Some(entry.ready_at)
              } else {
                Some(value)
              }
          }
        }
      None => ()
    }
  }
  earliest
}

///|
fn SubscriptionQueue::request_awaits_established(
  self : SubscriptionQueue,
  key_string : String,
) -> Bool {
  match self.readiness.get(key_string) {
    Some(Awaiting) => true
    _ => false
  }
}

///|
/// Number of entries with unsent parameters, including an in-flight update
/// that has newer parameters queued behind it.
pub fn SubscriptionQueue::pending_count(self : SubscriptionQueue) -> Int32 {
  let mut count = 0
  for key_string in self.order {
    match self.entries.get(key_string) {
      Some(entry) => if entry.has_pending { count = count + 1 }
      None => ()
    }
  }
  count
}

///|
/// Drop every queued entry, readiness state, and the stopped state. Call this
/// after reconnecting a new session before queueing requests for it.
pub fn SubscriptionQueue::clear(self : SubscriptionQueue) -> Unit {
  self.entries.clear()
  self.order.clear()
  self.readiness.clear()
  self.stopped = false
}

///|
fn SubscriptionQueue::remove_key(
  self : SubscriptionQueue,
  key_string : String,
) -> Bool {
  let removed = match self.entries.remove_and_get(key_string) {
    Some(_) => true
    None => false
  }
  if removed {
    match self.order.search(key_string) {
      Some(index) => ignore(self.order.remove(index))
      None => ()
    }
  }
  removed
}

///|
fn SubscriptionQueue::enqueue_subscribe(
  self : SubscriptionQueue,
  track : @protocol.TrackName,
  parameters : Array[@protocol.MessageParameter],
  previous_groups : UInt64?,
) -> Unit {
  let key_string = queue_track_key(track)
  match self.entries.get(key_string) {
    Some(entry) => {
      entry.parameters = parameters
      entry.previous_groups = previous_groups
      entry.has_pending = true
    }
    None =>
      if self.entries.length().to_uint64() < self.config.max_entries {
        self.order.push(key_string)
        self.entries[key_string] = {
          key: Track(track),
          parameters,
          previous_groups,
          ready_at: 0UL,
          in_flight: false,
          in_flight_update: None,
          has_pending: true,
        }
      }
  }
}

///|
fn SubscriptionQueue::enqueue_update(
  self : SubscriptionQueue,
  request_id : @session.RequestId,
  parameters : Array[@protocol.MessageParameter],
  previous_groups : UInt64?,
) -> Unit {
  let key_string = queue_request_key(request_id)
  match self.entries.get(key_string) {
    Some(entry) => {
      entry.parameters = parameters
      entry.previous_groups = previous_groups
      entry.has_pending = true
    }
    None =>
      if self.entries.length().to_uint64() < self.config.max_entries {
        self.order.push(key_string)
        self.entries[key_string] = {
          key: Request(request_id),
          parameters,
          previous_groups,
          ready_at: 0UL,
          in_flight: false,
          in_flight_update: None,
          has_pending: true,
        }
      }
  }
}

///|
fn SubscriptionQueue::release_established(
  self : SubscriptionQueue,
  request_id : @session.RequestId,
) -> Unit {
  let key_string = queue_request_key(request_id)
  self.readiness[key_string] = Established
  match self.entries.get(key_string) {
    Some(entry) =>
      if entry.has_pending && !entry.in_flight {
        entry.ready_at = 0UL
      }
    None => ()
  }
}

///|
fn SubscriptionQueue::release_update(
  self : SubscriptionQueue,
  request_id : @session.RequestId,
  update_id : @session.RequestId,
) -> Unit {
  let key_string = queue_request_key(request_id)
  match self.entries.get(key_string) {
    Some(entry) =>
      match entry.in_flight_update {
        Some(in_flight_id) =>
          if in_flight_id == update_id {
            entry.in_flight = false
            entry.in_flight_update = None
            if entry.has_pending {
              entry.ready_at = 0UL
            } else {
              ignore(self.remove_key(key_string))
            }
          }
        None => if entry.has_pending { entry.ready_at = 0UL }
      }
    None => ()
  }
}

///|
fn SubscriptionQueue::drop_update(
  self : SubscriptionQueue,
  request_id : @session.RequestId,
) -> Unit {
  let key_string = queue_request_key(request_id)
  self.readiness.remove(key_string)
  ignore(self.remove_key(key_string))
}

///|
fn SubscriptionQueue::defer_unsent(
  self : SubscriptionQueue,
  ready_at : UInt64,
) -> Unit {
  for key_string in self.order {
    match self.entries.get(key_string) {
      Some(entry) => if entry.has_pending { entry.ready_at = ready_at }
      None => ()
    }
  }
}
