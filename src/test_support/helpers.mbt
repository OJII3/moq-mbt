///|
#warnings("-missing_doc")
struct FakeClock {
  mut now_ms : UInt64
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

///|
#warnings("-missing_doc")
pub fn test_setup() -> @protocol.Setup {
  { options: [], }
}

///|
/// Panics when `setup` cannot be encoded; use `Session::new` to test SETUP
/// errors.
pub fn client_session(
  setup~ : @protocol.Setup = test_setup(),
  desired_subscriptions~ : Array[@session.DesiredSubscription] = [],
  config~ : @session.SessionConfig = @session.SessionConfig::default(),
) -> @session.Session {
  @session.Session::new(Client, Draft22, setup, desired_subscriptions~, config~).unwrap()
}

///|
/// Panics when `setup` is invalid for a server or cannot be encoded; use
/// `Session::new` to test SETUP errors.
pub fn server_session(
  setup~ : @protocol.Setup = test_setup(),
  desired_subscriptions~ : Array[@session.DesiredSubscription] = [],
  config~ : @session.SessionConfig = @session.SessionConfig::default(),
) -> @session.Session {
  @session.Session::new(Server, Draft22, setup, desired_subscriptions~, config~).unwrap()
}

///|
#warnings("-missing_doc")
pub fn[T] session_driver(
  transport : T,
  session : @session.Session,
  config~ : @driver.SessionDriverConfig = @driver.SessionDriverConfig::default(),
) -> @driver.SessionDriver[T] {
  @driver.SessionDriver::new(transport, session, config)
}

///|
#warnings("-missing_doc")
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
#warnings("-missing_doc")
pub fn ScriptedTransport::script_opens(
  self : ScriptedTransport,
  acceptances : Array[@driver.TransportAcceptance],
) -> Unit {
  for acceptance in acceptances {
    self.script_open(acceptance)
  }
}

///|
#warnings("-missing_doc")
pub fn ScriptedTransport::script_sends(
  self : ScriptedTransport,
  acceptances : Array[@driver.TransportAcceptance],
) -> Unit {
  for acceptance in acceptances {
    self.script_send(acceptance)
  }
}

///|
#warnings("-missing_doc")
pub fn ScriptedTransport::script_datagrams(
  self : ScriptedTransport,
  acceptances : Array[@driver.TransportAcceptance],
) -> Unit {
  for acceptance in acceptances {
    self.script_datagram(acceptance)
  }
}
