///|
test "driver tests can share the fake clock from test_fakes" {
  let transport = FakeTransport::new()
  let session = driver_timed_publisher()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  let clock = @test_fakes.FakeClock::new(now_ms=100UL)
  driver.set_clock(clock.clock())
  driver.tick()
  assert_eq(driver.current_time(), 100UL)
  ignore(clock.advance(20UL))
  driver.tick()
  assert_eq(driver.current_time(), 120UL)
}
