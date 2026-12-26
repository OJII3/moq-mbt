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
    _ => (None, false)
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
    _ => (0L, 0L, None, false)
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
/// Accounted count and payload bytes of the staged ordered actions.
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
/// Earliest deadline among staged timed object actions.
fn[T] SessionDriver::deferred_min_deadline(self : SessionDriver[T]) -> UInt64? {
  let mut earliest : UInt64? = None
  for action in self.deferred_actions {
    let (deadline, _) = action_pending_cache_info(action)
    match deadline {
      Some(value) => earliest = @moq_core.min_deadline(earliest, Some(value))
      None => ()
    }
  }
  earliest
}

///|
/// Drop staged timed actions whose deadline has passed and notify the session
/// through the same neutral deadline events used for pending actions. All
/// staged sends for an expired stream are discarded; staged datagrams are
/// dropped by token. The caller pumps again so `deliver_events` applies them.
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
      SendObjectChunk(stream, _, deadline) if @moq_core.deadline_reached(
          now, deadline,
        ) =>
        if !expired_streams.contains(stream) {
          expired_streams[stream] = true
          expired = true
          self.events.push_back(ActionDeadlineExpired(StreamSend(stream)))
        }
      SendObjectDatagram(token, _, deadline) if @moq_core.deadline_reached(
          now, deadline,
        ) =>
        if !expired_tokens.contains(token) {
          expired_tokens[token] = true
          expired = true
          self.events.push_back(ActionDeadlineExpired(DatagramSend(token)))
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
/// Move as many staged session actions into the bounded pending queue as fit,
/// preserving order. Zero-cost control actions may pass earlier blocked data so
/// aborts stay available; positive-cost data actions never overtake an earlier
/// blocked data action.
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
    let (count, bytes, deadline, abort) = action_pending_metadata(action)
    let is_data = count > 0L || bytes > 0L
    if is_data && blocked_data {
      self.deferred_scratch.push_back(action)
      continue
    }
    let fits_batch = @moq_core.pending_batch_fits_limits(
      count, bytes, max_actions, max_bytes,
    )
    let fits_total = @moq_core.pending_totals_fit_limits(
      count,
      bytes,
      self.pending_accounted_count,
      self.pending_accounted_bytes,
      max_actions,
      max_bytes,
    )
    // An empty pending queue admits one action even when that action alone
    // exceeds the byte budget, so a large session action cannot stall or be
    // lost. The action count limit still applies.
    let soft_single = is_data &&
      self.pending.is_empty() &&
      count > 0L &&
      count <= max_actions
    if soft_single || (fits_batch && fits_total) {
      self.pending.push_back({
        action,
        offset: 0,
        state: { failed: false, },
        accounted_count: count,
        accounted_bytes: bytes,
      })
      self.pending_accounted_count = self.pending_accounted_count + count
      self.pending_accounted_bytes = self.pending_accounted_bytes + bytes
      self.pending_note_add(deadline, abort)
      if deadline is Some(_) {
        self.mark_update()
      }
      added = true
    } else if is_data {
      if count > max_actions {
        // The configured action-count limit cannot admit even one action.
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
      // Zero-cost control actions fit non-negative limits; retain defensively.
      self.deferred_scratch.push_back(action)
    }
  }
  let previous = self.deferred_actions
  self.deferred_actions = self.deferred_scratch
  self.deferred_scratch = previous
  added
}

///|
fn[T] SessionDriver::pending_advance_min_deadline(
  self : SessionDriver[T],
) -> Unit {
  if self.pending_deadline_counts.is_empty() {
    self.pending_min_deadline = None
    self.pending_min_deadline_count = 0
    return
  }
  let mut earliest : UInt64? = None
  for (deadline, count) in self.pending_deadline_counts {
    if count > 0 {
      earliest = match earliest {
        None => Some(deadline)
        Some(current) =>
          if deadline < current {
            Some(deadline)
          } else {
            Some(current)
          }
      }
    }
  }
  match earliest {
    Some(deadline) => {
      let count = self.pending_deadline_counts.get(deadline).unwrap_or(0)
      self.pending_deadline_counts.remove(deadline)
      self.pending_min_deadline = Some(deadline)
      self.pending_min_deadline_count = count
    }
    None => {
      self.pending_min_deadline = None
      self.pending_min_deadline_count = 0
    }
  }
}

///|
fn[T] SessionDriver::pending_note_add(
  self : SessionDriver[T],
  deadline : UInt64?,
  abort : Bool,
) -> Unit {
  if abort {
    self.pending_abort_count = self.pending_abort_count + 1
  }
  match deadline {
    Some(deadline) => {
      self.pending_timed_count = self.pending_timed_count + 1
      match self.pending_min_deadline {
        None => {
          self.pending_min_deadline = Some(deadline)
          self.pending_min_deadline_count = 1
        }
        Some(current) =>
          if deadline == current {
            self.pending_min_deadline_count = self.pending_min_deadline_count +
              1
          } else if deadline < current {
            let previous_count = self.pending_min_deadline_count
            self.pending_deadline_counts[current] = self.pending_deadline_counts
              .get(current)
              .unwrap_or(0) +
              previous_count
            self.pending_min_deadline = Some(deadline)
            self.pending_min_deadline_count = 1
          } else {
            self.pending_deadline_counts[deadline] = self.pending_deadline_counts
              .get(deadline)
              .unwrap_or(0) +
              1
          }
      }
    }
    None => ()
  }
}

///|
fn[T] SessionDriver::pending_note_remove(
  self : SessionDriver[T],
  deadline : UInt64?,
  abort : Bool,
) -> Unit {
  if abort && self.pending_abort_count > 0 {
    self.pending_abort_count = self.pending_abort_count - 1
  }
  match deadline {
    Some(deadline) => {
      if self.pending_timed_count > 0 {
        self.pending_timed_count = self.pending_timed_count - 1
      }
      match self.pending_min_deadline {
        Some(current) =>
          if deadline == current {
            self.pending_min_deadline_count = self.pending_min_deadline_count -
              1
            if self.pending_min_deadline_count <= 0 {
              self.pending_advance_min_deadline()
            }
          } else {
            match self.pending_deadline_counts.get(deadline) {
              Some(count) if count > 1 =>
                self.pending_deadline_counts[deadline] = count - 1
              Some(_) => self.pending_deadline_counts.remove(deadline)
              None => ()
            }
          }
        None => ()
      }
    }
    None => ()
  }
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
  let (deadline, abort) = action_pending_cache_info(item.action)
  self.pending_note_remove(deadline, abort)
}

///|
fn[T] SessionDriver::clear_pending(self : SessionDriver[T]) -> Unit {
  self.pending.clear()
  self.pending_scratch.clear()
  self.deferred_actions.clear()
  self.deferred_scratch.clear()
  self.pending_accounted_count = 0L
  self.pending_accounted_bytes = 0L
  self.pending_timed_count = 0
  self.pending_abort_count = 0
  self.pending_deadline_counts.clear()
  self.pending_min_deadline = None
  self.pending_min_deadline_count = 0
}

///|
/// Drop staged send actions for `stream` after an abort or deadline expiry.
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
/// Drop staged send actions for every stream in `streams`.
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
