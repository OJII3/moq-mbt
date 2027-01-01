///|
#derive(Eq, Hash)
priv enum DeadlineKey {
  ControlGoAway
  ReceivedRequestGoAway(StreamId)
  SentRequestGoAway(StreamId)
  PublishDoneDrain(RequestId)
  OutgoingObjectDelivery(StreamId)
  PendingObjectFinish(ObjectStreamToken)
}

///|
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
