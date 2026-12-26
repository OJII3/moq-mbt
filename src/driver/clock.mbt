///|
/// Monotonic clock shared by a driver and its session. `now_ms` is the last
/// effective monotonic time; `source` supplies observations that are clamped
/// against it, and `configured` records whether a time source or explicit time
/// has been installed.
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
/// Sample the configured time source (or the explicit time when no source is
/// installed) and clamp the observation to the previously accepted effective
/// time. This is the single monotonic time domain used for both `Clock`
/// events sent to the session and driver-side queue deadline checks.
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
/// The driver's current effective monotonic time. It is the value most
/// recently sampled from the installed source or explicit time, clamped so it
/// never moves backwards. Session `Clock` events and driver queue deadlines
/// are evaluated against this same value.
fn[T] SessionDriver::current_time(self : SessionDriver[T]) -> UInt64 {
  self.clock.now_ms
}

///|
/// Sample the effective monotonic time at a driver boundary and advance the
/// session to it. Returns true when expiry produced actions.
fn[T : SessionTransport] SessionDriver::advance_session_clock(
  self : SessionDriver[T],
) -> Bool {
  if self.failed || self.session.is_closed() || !self.clock.configured {
    return false
  }
  let now_ms = self.clock.sample()
  match self.last_clock_ms {
    Some(last) if now_ms <= last => return false
    _ => ()
  }
  self.last_clock_ms = Some(now_ms)
  let previous_deadline = self.session.next_deadline_ms()
  match self.session.receive(Clock(now_ms)) {
    Ok(actions) => {
      self.drain_session_notices()
      let had_actions = !actions.is_empty()
      if !self.failed {
        self.route_session_actions(actions)
      }
      if self.session.next_deadline_ms() != previous_deadline {
        self.mark_update()
      }
      had_actions
    }
    Err(error) => {
      self.drain_session_notices()
      if !self.failed {
        self.fail_session(error)
      }
      true
    }
  }
}
