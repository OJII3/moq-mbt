///|
/// Tuning for `SubscriptionQueue`.
#derive(Eq, Debug)
pub(all) struct SubscriptionQueueConfig {
  /// Delay in milliseconds before a request deferred by backpressure or a
  /// pending update is retried. Zero retries on the next poll without waiting.
  /// Default 100 ms.
  retry_interval_ms : UInt64
}

///|
/// Default queue configuration with a 100 ms retry interval.
pub fn SubscriptionQueueConfig::default() -> SubscriptionQueueConfig {
  { retry_interval_ms: 100UL, }
}

///|
/// Result of one `SubscriptionQueue::poll` step.
#non_exhaustive
#derive(Eq, Debug)
pub(all) enum SubscriptionQueueEvent {
  /// A queued subscribe was issued for `track` with the session-assigned
  /// request ID.
  SubscribeSent(@protocol.TrackName, @session.RequestId)
  /// A queued update was issued for subscription `request_id`; the second
  /// value is the update request ID assigned by the session.
  UpdateSent(@session.RequestId, @session.RequestId)
  /// A queued subscribe failed and was removed from the queue.
  SubscribeFailed(@protocol.TrackName, @driver.SessionOperationError)
  /// A queued update failed and was removed from the queue.
  UpdateFailed(@session.RequestId, @driver.SessionOperationError)
}

///|
priv enum QueueKey {
  Track(@protocol.TrackName)
  Request(@session.RequestId)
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
/// FIFO queue of subscribe and subscription-update requests.
///
/// The queue issues requests through a `SessionOperations` only while the
/// driver accepts more work. Subscribes are keyed by track and updates by
/// subscription request ID, so repeated calls merge into the latest parameters
/// while preserving insertion order. At most one update per subscription is in
/// flight until the matching accepted or rejected notice arrives.
struct SubscriptionQueue {
  config : SubscriptionQueueConfig
  entries : Array[QueueEntry]
  mut stopped : Bool
}

///|
/// Create an empty queue.
pub fn SubscriptionQueue::new(
  config~ : SubscriptionQueueConfig = SubscriptionQueueConfig::default(),
) -> SubscriptionQueue {
  { config, entries: [], stopped: false, }
}

///|
/// Queue a `SUBSCRIBE` for `track`. A subscribe that is still queued for the
/// same track is replaced with the latest parameters.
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
/// Queue a `REQUEST_UPDATE` for `request_id`. A queued or in-flight update for
/// the same subscription is replaced with the latest parameters.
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
  match self.find_track(track) {
    Some(index) => ignore(self.entries.remove(index))
    None => ()
  }
}

///|
/// Drop a queued or in-flight update for `request_id`.
pub fn SubscriptionQueue::cancel_update(
  self : SubscriptionQueue,
  request_id : @session.RequestId,
) -> Unit {
  match self.find_request(request_id) {
    Some(index) => ignore(self.entries.remove(index))
    None => ()
  }
}

///|
/// Apply a session notice to the queue state. Forward the notices drained from
/// the driver; update accepted/rejected notices release the in-flight update
/// only when their update ID matches the issued update, the subscribe
/// established notice releases a deferred update, subscribe-ended and
/// subscribe-rejected notices drop queued updates, and GOAWAY or session end
/// stops issuance until `clear`.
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
    @session.SessionNotice::.. => ()
  }
}

///|
/// Issue ready entries in insertion order and return the resulting events.
///
/// Nothing is issued while the session is closed, has received a GOAWAY, or is
/// draining; queued entries are retained and the queue becomes stopped. While
/// the driver is backpressured, unsent entries are deferred by
/// `retry_interval_ms`. A `RequestUpdatePending` rejection also defers that
/// entry without emitting an event. An update whose subscription is not yet
/// accepted is deferred until the subscribe established notice arrives.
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
      @moq_core.deadline_after(now_ms, self.config.retry_interval_ms),
    )
    return events
  }
  let mut index = 0
  while index < self.entries.length() {
    if ops.is_closed() || ops.goaway_received() {
      self.stopped = true
      break
    }
    let entry = self.entries[index]
    if !entry.has_pending || entry.in_flight || entry.ready_at > now_ms {
      index = index + 1
      continue
    }
    if ops.backpressured() {
      self.defer_unsent(
        @moq_core.deadline_after(now_ms, self.config.retry_interval_ms),
      )
      break
    }
    match entry.key {
      Request(request_id) =>
        if ops.track_alias_for_request(request_id) is None &&
          ops.track_request_pending(request_id) {
          entry.ready_at = @moq_core.deadline_after(
            now_ms,
            self.config.retry_interval_ms,
          )
          index = index + 1
          continue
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
            ignore(self.entries.remove(index))
            events.push(SubscribeSent(track, sent_id))
          }
          Request(request_id) => {
            entry.in_flight = true
            entry.in_flight_update = Some(sent_id)
            entry.has_pending = false
            entry.parameters = []
            events.push(UpdateSent(request_id, sent_id))
            index = index + 1
          }
        }
      Err(error) =>
        match error {
          Session(RequestUpdatePending) => {
            entry.ready_at = @moq_core.deadline_after(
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
            ignore(self.entries.remove(index))
          }
        }
    }
  }
  events
}

///|
/// Earliest time at which a poll can issue a queued entry, or `None` when
/// stopped or when every entry is an in-flight update.
pub fn SubscriptionQueue::next_deadline_ms(self : SubscriptionQueue) -> UInt64? {
  if self.stopped {
    return None
  }
  let mut earliest : UInt64? = None
  for entry in self.entries {
    if entry.has_pending && !entry.in_flight {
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
  }
  earliest
}

///|
/// Number of entries with unsent parameters, including an in-flight update
/// that has newer parameters queued behind it.
pub fn SubscriptionQueue::pending_count(self : SubscriptionQueue) -> Int32 {
  let mut count = 0
  for entry in self.entries {
    if entry.has_pending {
      count = count + 1
    }
  }
  count
}

///|
/// Drop every queued entry and clear the stopped state. Call this after
/// reconnecting a new session before queueing requests for it.
pub fn SubscriptionQueue::clear(self : SubscriptionQueue) -> Unit {
  self.entries.clear()
  self.stopped = false
}

///|
fn SubscriptionQueue::find_track(
  self : SubscriptionQueue,
  track : @protocol.TrackName,
) -> Int32? {
  for index = 0; index < self.entries.length(); index = index + 1 {
    match self.entries[index].key {
      Track(candidate) if candidate == track => return Some(index)
      _ => ()
    }
  }
  None
}

///|
fn SubscriptionQueue::find_request(
  self : SubscriptionQueue,
  request_id : @session.RequestId,
) -> Int32? {
  for index = 0; index < self.entries.length(); index = index + 1 {
    match self.entries[index].key {
      Request(candidate) if candidate == request_id => return Some(index)
      _ => ()
    }
  }
  None
}

///|
fn SubscriptionQueue::enqueue_subscribe(
  self : SubscriptionQueue,
  track : @protocol.TrackName,
  parameters : Array[@protocol.MessageParameter],
  previous_groups : UInt64?,
) -> Unit {
  match self.find_track(track) {
    Some(index) => {
      let entry = self.entries[index]
      entry.parameters = parameters
      entry.previous_groups = previous_groups
      entry.has_pending = true
    }
    None =>
      self.entries.push({
        key: Track(track),
        parameters,
        previous_groups,
        ready_at: 0UL,
        in_flight: false,
        in_flight_update: None,
        has_pending: true,
      })
  }
}

///|
fn SubscriptionQueue::enqueue_update(
  self : SubscriptionQueue,
  request_id : @session.RequestId,
  parameters : Array[@protocol.MessageParameter],
  previous_groups : UInt64?,
) -> Unit {
  match self.find_request(request_id) {
    Some(index) => {
      let entry = self.entries[index]
      entry.parameters = parameters
      entry.previous_groups = previous_groups
      entry.has_pending = true
    }
    None =>
      self.entries.push({
        key: Request(request_id),
        parameters,
        previous_groups,
        ready_at: 0UL,
        in_flight: false,
        in_flight_update: None,
        has_pending: true,
      })
  }
}

///|
fn SubscriptionQueue::release_established(
  self : SubscriptionQueue,
  request_id : @session.RequestId,
) -> Unit {
  match self.find_request(request_id) {
    Some(index) => {
      let entry = self.entries[index]
      if entry.has_pending && !entry.in_flight {
        entry.ready_at = 0UL
      }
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
  match self.find_request(request_id) {
    Some(index) => {
      let entry = self.entries[index]
      match entry.in_flight_update {
        Some(in_flight_id) =>
          if in_flight_id == update_id {
            entry.in_flight = false
            entry.in_flight_update = None
            if entry.has_pending {
              entry.ready_at = 0UL
            } else {
              ignore(self.entries.remove(index))
            }
          }
        None => if entry.has_pending { entry.ready_at = 0UL }
      }
    }
    None => ()
  }
}

///|
fn SubscriptionQueue::drop_update(
  self : SubscriptionQueue,
  request_id : @session.RequestId,
) -> Unit {
  match self.find_request(request_id) {
    Some(index) => ignore(self.entries.remove(index))
    None => ()
  }
}

///|
fn SubscriptionQueue::defer_unsent(
  self : SubscriptionQueue,
  ready_at : UInt64,
) -> Unit {
  for entry in self.entries {
    if entry.has_pending {
      entry.ready_at = ready_at
    }
  }
}
