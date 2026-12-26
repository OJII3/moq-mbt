///|
priv struct DriverClock {
  mut now_ms : UInt64
  mut source : (() -> UInt64)?
  mut configured : Bool
}

///|
fn DriverClock::new() -> DriverClock {
  { now_ms: 0UL, source: None, configured: false, }
}

///|
fn DriverClock::sample(self : DriverClock) -> UInt64 {
  let observed = match self.source {
    Some(source) => source()
    None => self.now_ms
  }
  self.now_ms = @moq_core.monotonic_clock_next(self.now_ms, observed)
  self.now_ms
}

///|
/// Install an explicit effective time and remove any installed clock source.
/// The value is clamped against the driver's effective monotonic time, so an
/// explicit time can never move the shared clock backwards. Call `tick` or
/// `pump` to apply it to session deadlines.
pub fn[T] SessionDriver::set_now_ms(
  self : SessionDriver[T],
  now_ms : UInt64,
) -> Unit {
  self.clock.source = None
  self.clock.now_ms = @moq_core.monotonic_clock_next(self.clock.now_ms, now_ms)
  self.clock.configured = true
}

///|
/// Supply the monotonic clock shared by the driver and its session. The
/// source is sampled at each driver boundary and clamped to the effective
/// monotonic time. Session `Clock` events and driver-side queue deadline
/// checks both use the sampled effective time. A later `set_now_ms` replaces
/// this source with an explicit time.
pub fn[T] SessionDriver::set_clock(
  self : SessionDriver[T],
  clock : () -> UInt64,
) -> Unit {
  self.clock.source = Some(clock)
  self.clock.configured = true
}

///|
fn[T] SessionDriver::current_time(self : SessionDriver[T]) -> UInt64 {
  self.clock.now_ms
}

///|
priv enum ClockAdvanceOutcome {
  NoExpiry
  ExpiryActions
}

///|
fn[T : SessionTransport] SessionDriver::advance_session_clock(
  self : SessionDriver[T],
) -> ClockAdvanceOutcome {
  if self.failed || self.session.is_closed() || !self.clock.configured {
    return NoExpiry
  }
  let now_ms = self.clock.sample()
  match self.last_clock_ms {
    Some(last) if now_ms <= last => return NoExpiry
    _ => ()
  }
  self.last_clock_ms = Some(now_ms)
  let previous_deadline = self.session.next_deadline_ms()
  match self.session.receive(Clock(now_ms)) {
    Ok(actions) => {
      self.drain_session_notices()
      let produced_actions = !actions.is_empty()
      if !self.failed {
        self.route_session_actions(actions)
      }
      if self.session.next_deadline_ms() != previous_deadline {
        self.mark_update()
      }
      if produced_actions {
        ExpiryActions
      } else {
        NoExpiry
      }
    }
    Err(error) => {
      self.drain_session_notices()
      if !self.failed {
        self.fail_session(error)
      }
      ExpiryActions
    }
  }
}
