///|
/// Monotonic fake clock for tests; time only moves forward through `set` and
/// `advance`.
#warnings("-pub_struct_all_private")
pub struct FakeClock {
  priv mut now_ms : UInt64
}

///|
#warnings("-missing_doc")
pub fn FakeClock::new(now_ms~ : UInt64 = 0UL) -> FakeClock {
  { now_ms, }
}

///|
/// Current fake time in milliseconds.
pub fn FakeClock::now(self : FakeClock) -> UInt64 {
  self.now_ms
}

///|
/// Set the fake time; values below the current time are ignored, so the clock
/// never moves backwards.
pub fn FakeClock::set(self : FakeClock, now_ms : UInt64) -> UInt64 {
  if now_ms > self.now_ms {
    self.now_ms = now_ms
  }
  self.now_ms
}

///|
#warnings("-missing_doc")
pub fn FakeClock::advance(self : FakeClock, delta_ms : UInt64) -> UInt64 {
  self.now_ms = self.now_ms + delta_ms
  self.now_ms
}

///|
#warnings("-missing_doc")
pub fn FakeClock::clock(self : FakeClock) -> () -> UInt64 {
  fn() { self.now_ms }
}
