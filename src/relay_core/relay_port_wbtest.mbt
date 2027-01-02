///|
priv struct CountingRelayDriver {
  driver : @driver.SessionDriver[@test_support.ScriptedTransport]
  calls : Ref[Array[String]]
}

///|
impl RelayConnectionDriver for CountingRelayDriver with fn operations(self) {
  @driver.SessionDriver::operations(self.driver)
}

///|
impl RelayConnectionDriver for CountingRelayDriver with fn failed(self) {
  self.calls.val.push("failed")
  @driver.SessionDriver::failed(self.driver)
}

///|
impl RelayConnectionDriver for CountingRelayDriver with fn failure_reason(self) {
  self.calls.val.push("failure_reason")
  @driver.SessionDriver::failure(self.driver)
}

///|
impl RelayConnectionDriver for CountingRelayDriver with fn receive(self, event) {
  self.calls.val.push("receive")
  ignore(@driver.SessionDriver::receive(self.driver, event))
}

///|
impl RelayConnectionDriver for CountingRelayDriver with fn set_time(
  self,
  now_ms,
) {
  self.calls.val.push("set_time:\{now_ms}")
  @driver.SessionDriver::set_now_ms(self.driver, now_ms)
}

///|
impl RelayConnectionDriver for CountingRelayDriver with fn tick(self) {
  self.calls.val.push("tick")
  @driver.SessionDriver::tick(self.driver)
}

///|
impl RelayConnectionDriver for CountingRelayDriver with fn next_deadline_ms(
  self,
) {
  self.calls.val.push("next_deadline_ms")
  @driver.SessionDriver::next_deadline_ms(self.driver)
}

///|
impl RelayConnectionDriver for CountingRelayDriver with fn take_notices(self) {
  self.calls.val.push("take_notices")
  @driver.SessionDriver::take_notices(self.driver)
}

///|
impl RelayConnectionDriver for CountingRelayDriver with fn take_opened_streams(
  self,
) {
  self.calls.val.push("take_opened_streams")
  @driver.SessionDriver::take_opened_streams(self.driver)
}

///|
impl RelayConnectionDriver for CountingRelayDriver with fn close(self) {
  self.calls.val.push("close")
}

///|
test "RelayConnectionPort::from_driver routes every callback to its driver method" {
  let transport = @test_support.ScriptedTransport::new()
  let session = relay_session().unwrap()
  let driver = @driver.SessionDriver::new(
    transport,
    session,
    @driver.SessionDriverConfig::default(),
  )
  let calls : Ref[Array[String]] = Ref([])
  let port = RelayConnectionPort::from_driver(driver=CountingRelayDriver::{
    driver,
    calls,
  })
  assert_false((port.failed)())
  assert_eq((port.failure_reason)(), None)
  (port.set_time)(42UL)
  (port.tick)()
  let _ = (port.next_deadline_ms)()
  ignore((port.take_notices)())
  ignore((port.take_opened_streams)())
  (port.receive)(DatagramSendCapabilityChanged(enabled=true, max_length=100))
  (port.close)()
  assert_eq(calls.val, [
    "failed", "failure_reason", "set_time:42", "tick", "next_deadline_ms", "take_notices",
    "take_opened_streams", "receive", "close",
  ])
}
