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
  let mut count = 0L
  let mut bytes = 0L
  for action in self.deferred_actions {
    let (item_count, item_bytes, _, _) = action_pending_metadata(action)
    count = count + item_count
    bytes = bytes + item_bytes
  }
  (count, bytes)
}

///|
fn[T] SessionDriver::deferred_min_deadline(self : SessionDriver[T]) -> UInt64? {
  let mut earliest : UInt64? = None
  for action in self.deferred_actions {
    let (deadline, _) = action_pending_cache_info(action)
    match deadline {
      Some(value) => earliest = @primitives.min_deadline(earliest, Some(value))
      None => ()
    }
  }
  earliest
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
  self.deferred_scratch.clear()
  while !self.deferred_actions.is_empty() {
    let action = self.deferred_actions.pop_front().unwrap()
    let drop = match action {
      SendChunk(stream, _)
      | SendFin(stream, _)
      | SendObjectChunk(stream, _, _) => expired_streams.contains(stream)
      SendDatagram(token, _) | SendObjectDatagram(token, _, _) =>
        expired_tokens.contains(token)
      _ => false
    }
    if !drop {
      self.deferred_scratch.push_back(action)
    }
  }
  let previous = self.deferred_actions
  self.deferred_actions = self.deferred_scratch
  self.deferred_scratch = previous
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
  self.deferred_scratch.clear()
  let mut added = false
  let mut blocked_data = false
  while !self.deferred_actions.is_empty() {
    let action = self.deferred_actions.pop_front().unwrap()
    let (count, bytes, deadline, _) = action_pending_metadata(action)
    let is_data = count > 0L || bytes > 0L
    if is_data && blocked_data {
      self.deferred_scratch.push_back(action)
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
      self.pending.push_back({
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
        self.deferred_scratch.push_back(action)
        while !self.deferred_actions.is_empty() {
          self.deferred_scratch.push_back(
            self.deferred_actions.pop_front().unwrap(),
          )
        }
        let previous = self.deferred_actions
        self.deferred_actions = self.deferred_scratch
        self.deferred_scratch = previous
        self.fail_pending_overflow()
        return false
      }
      self.deferred_scratch.push_back(action)
      blocked_data = true
    } else {
      self.deferred_scratch.push_back(action)
    }
  }
  let previous = self.deferred_actions
  self.deferred_actions = self.deferred_scratch
  self.deferred_scratch = previous
  added
}

///|
/// Earliest deadline among the queued object sends, derived from the pending
/// deque itself. The pending deque is the single owner of queued actions, so
/// this index cannot drift from it.
fn[T] SessionDriver::pending_min_deadline(self : SessionDriver[T]) -> UInt64? {
  let mut earliest : UInt64? = None
  for item in self.pending {
    let (deadline, _) = action_pending_cache_info(item.action)
    match deadline {
      Some(value) => earliest = @primitives.min_deadline(earliest, Some(value))
      None => ()
    }
  }
  earliest
}

///|
/// Re-insert an action at the front of the pending deque and restore its
/// accounting. Used when a transport reports a retryable open failure.
fn[T] SessionDriver::pending_requeue_front(
  self : SessionDriver[T],
  action : @session.SessionAction,
) -> Unit {
  let (count, bytes, _, _) = action_pending_metadata(action)
  self.pending.push_front({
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
  self.deferred_scratch.clear()
  while !self.deferred_actions.is_empty() {
    let action = self.deferred_actions.pop_front().unwrap()
    let drop = match action {
      SendChunk(candidate, _)
      | SendFin(candidate, _)
      | SendObjectChunk(candidate, _, _) => candidate == stream
      _ => false
    }
    if !drop {
      self.deferred_scratch.push_back(action)
    }
  }
  let previous = self.deferred_actions
  self.deferred_actions = self.deferred_scratch
  self.deferred_scratch = previous
}

///|
fn[T] SessionDriver::drop_deferred_sends_for_streams(
  self : SessionDriver[T],
  streams : Map[@session.StreamId, Bool],
) -> Unit {
  if self.deferred_actions.is_empty() {
    return
  }
  self.deferred_scratch.clear()
  while !self.deferred_actions.is_empty() {
    let action = self.deferred_actions.pop_front().unwrap()
    let drop = match action {
      SendChunk(stream, _)
      | SendFin(stream, _)
      | SendObjectChunk(stream, _, _) => streams.contains(stream)
      _ => false
    }
    if !drop {
      self.deferred_scratch.push_back(action)
    }
  }
  let previous = self.deferred_actions
  self.deferred_actions = self.deferred_scratch
  self.deferred_scratch = previous
}
