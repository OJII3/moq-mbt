///|
/// Meaning and owner of one session deadline. The key is the single identity
/// used to register, clear, and query the timer.
#derive(Eq, Hash)
priv enum DeadlineKey {
  /// Control GOAWAY sent by this session with a non-zero timeout.
  ControlGoAway
  /// Request-stream GOAWAY received from the peer with a non-zero timeout.
  ReceivedRequestGoAway(StreamId)
  /// Request-stream GOAWAY sent by this session with a non-zero timeout.
  SentRequestGoAway(StreamId)
  /// PUBLISH_DONE drain wait for a subscription request.
  PublishDoneDrain(RequestId)
  /// Subgroup delivery timeout for a finished outgoing Object stream.
  OutgoingObjectDelivery(StreamId)
  /// Subgroup delivery timeout for a finished unopened Object stream.
  PendingObjectFinish(ObjectStreamToken)
}

///|
/// Single owner of every session timer. Values are absolute deadlines in the
/// session clock domain. `Session::next_deadline_ms` is derived from the
/// minimum entry, and expiry handling clears each key when its condition is
/// resolved.
priv struct DeadlineRegistry {
  deadlines : Map[DeadlineKey, UInt64]
}

///|
fn DeadlineRegistry::new() -> DeadlineRegistry {
  { deadlines: {}, }
}

///|
fn DeadlineRegistry::clear(self : DeadlineRegistry) -> Unit {
  self.deadlines.clear()
}

///|
fn DeadlineRegistry::set(
  self : DeadlineRegistry,
  key : DeadlineKey,
  deadline : UInt64?,
) -> Unit {
  match deadline {
    Some(value) => self.deadlines_set(key, value)
    None => self.deadlines.remove(key)
  }
}

///|
fn DeadlineRegistry::deadlines_set(
  self : DeadlineRegistry,
  key : DeadlineKey,
  deadline : UInt64,
) -> Unit {
  self.deadlines[key] = deadline
}

///|
fn DeadlineRegistry::clear_key(
  self : DeadlineRegistry,
  key : DeadlineKey,
) -> Unit {
  self.deadlines.remove(key)
}

///|
fn DeadlineRegistry::deadline(
  self : DeadlineRegistry,
  key : DeadlineKey,
) -> UInt64? {
  self.deadlines.get(key)
}

///|
fn DeadlineRegistry::has(self : DeadlineRegistry, key : DeadlineKey) -> Bool {
  self.deadlines.contains(key)
}

///|
fn DeadlineRegistry::min_deadline(self : DeadlineRegistry) -> UInt64? {
  let mut result : UInt64? = None
  for (_, deadline) in self.deadlines {
    result = match result {
      Some(current) => Some(if deadline < current { deadline } else { current })
      None => Some(deadline)
    }
  }
  result
}

///|
fn DeadlineRegistry::expired(
  self : DeadlineRegistry,
  now_ms : UInt64,
) -> Array[DeadlineKey] {
  let keys : Array[DeadlineKey] = []
  for (key, deadline) in self.deadlines {
    if @primitives.deadline_reached(now_ms, deadline) {
      keys.push(key)
    }
  }
  keys
}
