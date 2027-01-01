///|
test "session tests can share the fake clock from test_fakes" {
  let clock = @test_fakes.FakeClock::new(now_ms=100UL)
  let client = client_session_ready()
  assert_eq(client.receive(Clock(clock.now())), Ok([]))
  assert_eq(clock.advance(5UL), 105UL)
  assert_eq(client.receive(Clock(clock.now())), Ok([]))
}
