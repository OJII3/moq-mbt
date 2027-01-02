///|
priv struct PendingAction {
  action : @session.SessionAction
  offset : Int32
  state : PendingState
  accounted_count : Int64
  accounted_bytes : Int64
}

///|
priv struct PendingState {
  mut failed : Bool
}

///|
/// Cached deadline summary for one action queue. `deadline_count` is the
/// number of actions that carry a deadline; `min_deadline` is exact while
/// `dirty` is false and is recomputed on demand after removing the current
/// minimum.
priv struct DeadlineCache {
  mut deadline_count : Int64
  mut min_deadline : UInt64?
  mut dirty : Bool
}

///|
fn DeadlineCache::new() -> DeadlineCache {
  { deadline_count: 0L, min_deadline: None, dirty: false, }
}

///|
fn DeadlineCache::clear(self : DeadlineCache) -> Unit {
  self.deadline_count = 0L
  self.min_deadline = None
  self.dirty = false
}

///|
fn DeadlineCache::add_action(
  self : DeadlineCache,
  action : @session.SessionAction,
) -> Unit {
  match action_pending_cache_info(action) {
    (Some(deadline), _) => {
      self.deadline_count = self.deadline_count + 1L
      if !self.dirty {
        self.min_deadline = @primitives.min_deadline(
          self.min_deadline,
          Some(deadline),
        )
      }
    }
    _ => ()
  }
}

///|
fn DeadlineCache::remove_action(
  self : DeadlineCache,
  action : @session.SessionAction,
) -> Unit {
  match action_pending_cache_info(action) {
    (Some(deadline), _) => {
      self.deadline_count = self.deadline_count - 1L
      if self.deadline_count <= 0L {
        self.deadline_count = 0L
        self.min_deadline = None
        self.dirty = false
      } else if !self.dirty && self.min_deadline == Some(deadline) {
        self.dirty = true
      }
    }
    _ => ()
  }
}

///|
fn DeadlineCache::min_for_actions(
  self : DeadlineCache,
  actions : @deque.Deque[@session.SessionAction],
) -> UInt64? {
  if self.deadline_count <= 0L {
    return None
  }
  if self.dirty {
    let mut earliest : UInt64? = None
    for action in actions {
      match action_pending_cache_info(action) {
        (Some(deadline), _) =>
          earliest = @primitives.min_deadline(earliest, Some(deadline))
        _ => ()
      }
    }
    self.min_deadline = earliest
    self.dirty = false
  }
  self.min_deadline
}

///|
fn DeadlineCache::min_for_pending(
  self : DeadlineCache,
  items : @deque.Deque[PendingAction],
) -> UInt64? {
  if self.deadline_count <= 0L {
    return None
  }
  if self.dirty {
    let mut earliest : UInt64? = None
    for item in items {
      match action_pending_cache_info(item.action) {
        (Some(deadline), _) =>
          earliest = @primitives.min_deadline(earliest, Some(deadline))
        _ => ()
      }
    }
    self.min_deadline = earliest
    self.dirty = false
  }
  self.min_deadline
}

///|
/// Cached accounting and deadline summary for the deferred staging queue.
priv struct DeferredCache {
  deadlines : DeadlineCache
  mut accounted_count : Int64
  mut accounted_bytes : Int64
}

///|
fn DeferredCache::new() -> DeferredCache {
  { deadlines: DeadlineCache::new(), accounted_count: 0L, accounted_bytes: 0L, }
}

///|
fn DeferredCache::clear(self : DeferredCache) -> Unit {
  self.deadlines.clear()
  self.accounted_count = 0L
  self.accounted_bytes = 0L
}

///|
fn DeferredCache::add_action(
  self : DeferredCache,
  action : @session.SessionAction,
) -> Unit {
  self.deadlines.add_action(action)
  let (count, bytes, _, _) = action_pending_metadata(action)
  self.accounted_count = self.accounted_count + count
  self.accounted_bytes = self.accounted_bytes + bytes
}

///|
fn DeferredCache::remove_action(
  self : DeferredCache,
  action : @session.SessionAction,
) -> Unit {
  self.deadlines.remove_action(action)
  let (count, bytes, _, _) = action_pending_metadata(action)
  self.accounted_count = self.accounted_count - count
  self.accounted_bytes = self.accounted_bytes - bytes
}

///|
fn action_pending_cache_info(
  action : @session.SessionAction,
) -> (UInt64?, Bool) {
  match action {
    SendObjectChunk(_, _, deadline) | SendObjectDatagram(_, _, deadline) =>
      (Some(deadline), false)
    AbortSend(_, _) => (None, true)
    SendChunk(_, _)
    | SendFin(_, _)
    | SendDatagram(_, _)
    | OpenStream(_, _)
    | StopReceiving(_, _)
    | CloseConnection(_, _) => (None, false)
  }
}

///|
fn action_pending_metadata(
  action : @session.SessionAction,
) -> (Int64, Int64, UInt64?, Bool) {
  match action {
    SendChunk(_, data) | SendFin(_, data) | SendDatagram(_, data) =>
      (1L, data.length().to_int64(), None, false)
    SendObjectChunk(_, data, deadline) =>
      (1L, data.length().to_int64(), Some(deadline), false)
    SendObjectDatagram(_, data, deadline) =>
      (1L, data.length().to_int64(), Some(deadline), false)
    OpenStream(_, _) => (1L, 0L, None, false)
    AbortSend(_, _) => (0L, 0L, None, true)
    StopReceiving(_, _) | CloseConnection(_, _) => (0L, 0L, None, false)
  }
}

///|
fn batch_pending_metadata(
  actions : Array[@session.SessionAction],
) -> (Int64, Int64) {
  let mut count = 0L
  let mut bytes = 0L
  for action in actions {
    let (item_count, item_bytes, _, _) = action_pending_metadata(action)
    count = count + item_count
    bytes = bytes + item_bytes
  }
  (count, bytes)
}

///|
fn[T] SessionDriver::deferred_accounted(
  self : SessionDriver[T],
) -> (Int64, Int64) {
  (self.deferred_cache.accounted_count, self.deferred_cache.accounted_bytes)
}

///|
fn[T] SessionDriver::deferred_min_deadline(self : SessionDriver[T]) -> UInt64? {
  self.deferred_cache.deadlines.min_for_actions(self.deferred_actions)
}

///|
fn[T] SessionDriver::deferred_push_back(
  self : SessionDriver[T],
  action : @session.SessionAction,
) -> Unit {
  self.deferred_actions.push_back(action)
  self.deferred_cache.add_action(action)
}

///|
fn[T] SessionDriver::deferred_pop_front(
  self : SessionDriver[T],
) -> @session.SessionAction {
  let action = self.deferred_actions.pop_front().unwrap()
  self.deferred_cache.remove_action(action)
  action
}

///|
fn[T] SessionDriver::deferred_scratch_push_back(
  self : SessionDriver[T],
  action : @session.SessionAction,
) -> Unit {
  self.deferred_scratch.push_back(action)
  self.deferred_scratch_cache.add_action(action)
}

///|
fn[T] SessionDriver::deferred_scratch_clear(self : SessionDriver[T]) -> Unit {
  self.deferred_scratch.clear()
  self.deferred_scratch_cache.clear()
}

///|
fn[T] SessionDriver::swap_deferred_scratch(self : SessionDriver[T]) -> Unit {
  let previous = self.deferred_actions
  self.deferred_actions = self.deferred_scratch
  self.deferred_scratch = previous
  let previous_cache = self.deferred_cache
  self.deferred_cache = self.deferred_scratch_cache
  self.deferred_scratch_cache = previous_cache
}

///|
fn[T] SessionDriver::note_action_deadline_expired(
  self : SessionDriver[T],
  action : @session.TimedActionId,
) -> Unit {
  self.events.push_back(ActionDeadlineExpired(action))
  self.repump = true
}

///|
fn[T] SessionDriver::expire_deferred_actions(self : SessionDriver[T]) -> Unit {
  if self.deferred_actions.is_empty() {
    return
  }
  let now = self.current_time()
  let expired_streams : Map[@session.StreamId, Bool] = Map([])
  let expired_tokens : Map[@session.DatagramToken, Bool] = Map([])
  let mut expired = false
  for action in self.deferred_actions {
    match action {
      SendObjectChunk(stream, _, deadline) if @primitives.deadline_reached(
          now, deadline,
        ) =>
        if !expired_streams.contains(stream) {
          expired_streams[stream] = true
          expired = true
          self.note_action_deadline_expired(StreamSend(stream))
        }
      SendObjectDatagram(token, _, deadline) if @primitives.deadline_reached(
          now, deadline,
        ) =>
        if !expired_tokens.contains(token) {
          expired_tokens[token] = true
          expired = true
          self.note_action_deadline_expired(DatagramSend(token))
        }
      _ => ()
    }
  }
  if !expired {
    return
  }
  self.deferred_scratch_clear()
  while !self.deferred_actions.is_empty() {
    let action = self.deferred_pop_front()
    let drop = match action {
      SendChunk(stream, _)
      | SendFin(stream, _)
      | SendObjectChunk(stream, _, _) => expired_streams.contains(stream)
      SendDatagram(token, _) | SendObjectDatagram(token, _, _) =>
        expired_tokens.contains(token)
      _ => false
    }
    if !drop {
      self.deferred_scratch_push_back(action)
    }
  }
  self.swap_deferred_scratch()
  self.repump = true
}

///|
fn admits_single_action_over_byte_budget(
  pending_empty : Bool,
  count : Int64,
  max_actions : Int64,
  max_bytes : Int64,
) -> Bool {
  pending_empty && count > 0L && count <= max_actions && max_bytes > 0L
}

///|
fn[T : SessionTransport] SessionDriver::flush_deferred_actions(
  self : SessionDriver[T],
) -> Bool {
  if self.deferred_actions.is_empty() {
    return false
  }
  self.expire_deferred_actions()
  if self.deferred_actions.is_empty() {
    return false
  }
  let max_actions = self.config.max_pending_actions.to_int64()
  let max_bytes = self.config.max_pending_bytes
  if max_actions < 0L || max_bytes < 0L {
    self.fail_pending_overflow()
    return false
  }
  self.deferred_scratch_clear()
  let mut added = false
  let mut blocked_data = false
  while !self.deferred_actions.is_empty() {
    let action = self.deferred_pop_front()
    let (count, bytes, deadline, _) = action_pending_metadata(action)
    let is_data = count > 0L || bytes > 0L
    if is_data && blocked_data {
      self.deferred_scratch_push_back(action)
      continue
    }
    let fits_batch = @primitives.pending_batch_fits_limits(
      count, bytes, max_actions, max_bytes,
    )
    let fits_total = @primitives.pending_totals_fit_limits(
      count,
      bytes,
      self.pending_accounted_count,
      self.pending_accounted_bytes,
      max_actions,
      max_bytes,
    )
    let single_over_byte_budget = admits_single_action_over_byte_budget(
      self.pending.is_empty(),
      count,
      max_actions,
      max_bytes,
    )
    if single_over_byte_budget || (fits_batch && fits_total) {
      self.pending_push_back({
        action,
        offset: 0,
        state: { failed: false, },
        accounted_count: count,
        accounted_bytes: bytes,
      })
      self.pending_accounted_count = self.pending_accounted_count + count
      self.pending_accounted_bytes = self.pending_accounted_bytes + bytes
      if deadline is Some(_) {
        self.mark_update()
      }
      added = true
    } else if is_data {
      if count > max_actions {
        self.deferred_scratch_push_back(action)
        while !self.deferred_actions.is_empty() {
          self.deferred_scratch_push_back(self.deferred_pop_front())
        }
        self.swap_deferred_scratch()
        self.fail_pending_overflow()
        return false
      }
      self.deferred_scratch_push_back(action)
      blocked_data = true
    } else {
      self.deferred_scratch_push_back(action)
    }
  }
  self.swap_deferred_scratch()
  added
}

///|
fn[T] SessionDriver::pending_min_deadline(self : SessionDriver[T]) -> UInt64? {
  self.pending_deadline_cache.min_for_pending(self.pending)
}

///|
fn[T] SessionDriver::pending_push_back(
  self : SessionDriver[T],
  item : PendingAction,
) -> Unit {
  self.pending.push_back(item)
  self.pending_deadline_cache.add_action(item.action)
}

///|
fn[T] SessionDriver::pending_push_front(
  self : SessionDriver[T],
  item : PendingAction,
) -> Unit {
  self.pending.push_front(item)
  self.pending_deadline_cache.add_action(item.action)
}

///|
fn[T] SessionDriver::pending_pop_front(
  self : SessionDriver[T],
) -> PendingAction {
  let item = self.pending.pop_front().unwrap()
  self.pending_deadline_cache.remove_action(item.action)
  item
}

///|
fn[T] SessionDriver::pending_pop_back(self : SessionDriver[T]) -> PendingAction {
  let item = self.pending.pop_back().unwrap()
  self.pending_deadline_cache.remove_action(item.action)
  item
}

///|
fn[T] SessionDriver::pending_scratch_push_back(
  self : SessionDriver[T],
  item : PendingAction,
) -> Unit {
  self.pending_scratch.push_back(item)
  self.pending_scratch_deadline_cache.add_action(item.action)
}

///|
fn[T] SessionDriver::pending_scratch_pop_front(
  self : SessionDriver[T],
) -> PendingAction {
  let item = self.pending_scratch.pop_front().unwrap()
  self.pending_scratch_deadline_cache.remove_action(item.action)
  item
}

///|
fn[T] SessionDriver::pending_scratch_clear(self : SessionDriver[T]) -> Unit {
  self.pending_scratch.clear()
  self.pending_scratch_deadline_cache.clear()
}

///|
fn[T] SessionDriver::swap_pending_scratch(self : SessionDriver[T]) -> Unit {
  let previous = self.pending
  self.pending = self.pending_scratch
  self.pending_scratch = previous
  let previous_cache = self.pending_deadline_cache
  self.pending_deadline_cache = self.pending_scratch_deadline_cache
  self.pending_scratch_deadline_cache = previous_cache
}

///|
fn[T] SessionDriver::pending_requeue_front(
  self : SessionDriver[T],
  action : @session.SessionAction,
) -> Unit {
  let (count, bytes, _, _) = action_pending_metadata(action)
  self.pending_push_front({
    action,
    offset: 0,
    state: { failed: false, },
    accounted_count: count,
    accounted_bytes: bytes,
  })
  self.pending_accounted_count = self.pending_accounted_count + count
  self.pending_accounted_bytes = self.pending_accounted_bytes + bytes
}

///|
fn[T] SessionDriver::pending_forget(
  self : SessionDriver[T],
  item : PendingAction,
) -> Unit {
  self.pending_accounted_count = self.pending_accounted_count -
    item.accounted_count
  self.pending_accounted_bytes = self.pending_accounted_bytes -
    item.accounted_bytes
}

///|
fn[T] SessionDriver::clear_pending(self : SessionDriver[T]) -> Unit {
  self.pending.clear()
  self.pending_scratch.clear()
  self.deferred_actions.clear()
  self.deferred_scratch.clear()
  self.pending_deadline_cache.clear()
  self.pending_scratch_deadline_cache.clear()
  self.deferred_cache.clear()
  self.deferred_scratch_cache.clear()
  self.pending_accounted_count = 0L
  self.pending_accounted_bytes = 0L
}

///|
fn[T] SessionDriver::drop_deferred_sends_for_stream(
  self : SessionDriver[T],
  stream : @session.StreamId,
) -> Unit {
  if self.deferred_actions.is_empty() {
    return
  }
  self.deferred_scratch_clear()
  while !self.deferred_actions.is_empty() {
    let action = self.deferred_pop_front()
    let drop = match action {
      SendChunk(candidate, _)
      | SendFin(candidate, _)
      | SendObjectChunk(candidate, _, _) => candidate == stream
      _ => false
    }
    if !drop {
      self.deferred_scratch_push_back(action)
    }
  }
  self.swap_deferred_scratch()
}

///|
fn[T] SessionDriver::drop_deferred_sends_for_streams(
  self : SessionDriver[T],
  streams : Map[@session.StreamId, Bool],
) -> Unit {
  if self.deferred_actions.is_empty() {
    return
  }
  self.deferred_scratch_clear()
  while !self.deferred_actions.is_empty() {
    let action = self.deferred_pop_front()
    let drop = match action {
      SendChunk(stream, _)
      | SendFin(stream, _)
      | SendObjectChunk(stream, _, _) => streams.contains(stream)
      _ => false
    }
    if !drop {
      self.deferred_scratch_push_back(action)
    }
  }
  self.swap_deferred_scratch()
}
