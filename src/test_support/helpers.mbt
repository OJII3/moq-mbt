///|
/// A controllable monotonic clock for driver and session tests.
struct FakeClock {
  mut now_ms : UInt64
}

///|
/// Create a fake clock starting at `now_ms` (default 0).
pub fn FakeClock::new(now_ms~ : UInt64 = 0UL) -> FakeClock {
  { now_ms, }
}

///|
/// Current fake time in milliseconds.
pub fn FakeClock::now(self : FakeClock) -> UInt64 {
  self.now_ms
}

///|
/// Set the fake time. The value is clamped so the clock never moves backwards.
pub fn FakeClock::set(self : FakeClock, now_ms : UInt64) -> UInt64 {
  if now_ms > self.now_ms {
    self.now_ms = now_ms
  }
  self.now_ms
}

///|
/// Advance the fake time by `delta_ms` and return the new time.
pub fn FakeClock::advance(self : FakeClock, delta_ms : UInt64) -> UInt64 {
  self.now_ms = self.now_ms + delta_ms
  self.now_ms
}

///|
/// Return a clock source suitable for `clock~` parameters and
/// `SessionDriver::set_clock`.
pub fn FakeClock::clock(self : FakeClock) -> () -> UInt64 {
  fn() { self.now_ms }
}

///|
/// Empty Draft 22 SETUP used by the test helpers.
pub fn test_setup() -> @protocol.Setup {
  { options: [], }
}

///|
/// Create a Draft 22 client session with an empty SETUP by default.
///
/// The default SETUP cannot fail to construct, so this helper unwraps the
/// result. Pass a custom `setup` to `Session::new` directly when testing a
/// SETUP error.
pub fn client_session(
  setup~ : @protocol.Setup = test_setup(),
  desired_subscriptions~ : Array[@session.DesiredSubscription] = [],
  config~ : @session.SessionConfig = @session.SessionConfig::default(),
) -> @session.Session {
  @session.Session::new(Client, Draft22, setup, desired_subscriptions~, config~).unwrap()
}

///|
/// Create a Draft 22 server session with an empty SETUP by default.
pub fn server_session(
  setup~ : @protocol.Setup = test_setup(),
  desired_subscriptions~ : Array[@session.DesiredSubscription] = [],
  config~ : @session.SessionConfig = @session.SessionConfig::default(),
) -> @session.Session {
  @session.Session::new(Server, Draft22, setup, desired_subscriptions~, config~).unwrap()
}

///|
/// Build a `SessionDriver` for `transport` and `session` with the default
/// driver configuration unless `config` overrides it.
pub fn[T] session_driver(
  transport : T,
  session : @session.Session,
  config~ : @driver.SessionDriverConfig = @driver.SessionDriverConfig::default(),
) -> @driver.SessionDriver[T] {
  @driver.SessionDriver::new(transport, session, config)
}

///|
/// Build a `SessionDriver` and install `clock` as its shared monotonic clock.
/// Use `FakeClock::clock` for a controllable time source.
pub fn[T] session_driver_with_clock(
  transport : T,
  session : @session.Session,
  clock : () -> UInt64,
  config~ : @driver.SessionDriverConfig = @driver.SessionDriverConfig::default(),
) -> @driver.SessionDriver[T] {
  let driver = session_driver(transport, session, config~)
  driver.set_clock(clock)
  driver
}

///|
/// Append acceptance results for successive open attempts.
pub fn ScriptedTransport::script_opens(
  self : ScriptedTransport,
  acceptances : Array[@driver.TransportAcceptance],
) -> Unit {
  for acceptance in acceptances {
    self.script_open(acceptance)
  }
}

///|
/// Append acceptance results for successive send attempts, across all streams.
pub fn ScriptedTransport::script_sends(
  self : ScriptedTransport,
  acceptances : Array[@driver.TransportAcceptance],
) -> Unit {
  for acceptance in acceptances {
    self.script_send(acceptance)
  }
}

///|
/// Append acceptance results for successive datagram send attempts.
pub fn ScriptedTransport::script_datagrams(
  self : ScriptedTransport,
  acceptances : Array[@driver.TransportAcceptance],
) -> Unit {
  for acceptance in acceptances {
    self.script_datagram(acceptance)
  }
}
