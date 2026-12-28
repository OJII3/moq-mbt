///|
/// Shared incrementally maintained byte total for every receive buffer of one
/// session. Each `ByteQueue` created with `ByteQueue::tracked` adds its
/// retained bytes to this counter at every mutation, so the aggregate session
/// budget check is O(1) instead of scanning the retained request maps.
priv struct BufferCounter {
  mut bytes : UInt64
}

///|
fn BufferCounter::new() -> BufferCounter {
  { bytes: 0UL, }
}

///|
fn BufferCounter::add(self : BufferCounter, delta : Int32) -> Unit {
  if delta > 0 {
    self.bytes = self.bytes + delta.to_uint64()
  }
}

///|
fn BufferCounter::subtract(self : BufferCounter, delta : Int32) -> Unit {
  if delta > 0 {
    let amount = delta.to_uint64()
    if self.bytes >= amount {
      self.bytes = self.bytes - amount
    } else {
      self.bytes = 0UL
    }
  }
}

///|
fn BufferCounter::reset(self : BufferCounter) -> Unit {
  self.bytes = 0UL
}
