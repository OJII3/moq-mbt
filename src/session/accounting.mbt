///|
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
fn BufferCounter::add_u64(self : BufferCounter, delta : UInt64) -> Unit {
  if delta > 0UL {
    self.bytes = self.bytes + delta
  }
}

///|
fn BufferCounter::subtract_u64(self : BufferCounter, delta : UInt64) -> Unit {
  if delta > 0UL {
    if self.bytes >= delta {
      self.bytes = self.bytes - delta
    } else {
      self.bytes = 0UL
    }
  }
}

///|
fn BufferCounter::reset(self : BufferCounter) -> Unit {
  self.bytes = 0UL
}
