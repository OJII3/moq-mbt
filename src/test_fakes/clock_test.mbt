///|
test "fake clock is monotonic and injectable" {
  let clock = @test_fakes.FakeClock::new(now_ms=10UL)
  assert_eq(clock.now(), 10UL)
  assert_eq(clock.advance(5UL), 15UL)
  assert_eq(clock.set(3UL), 15UL)
  assert_eq(clock.set(40UL), 40UL)
  let source = clock.clock()
  assert_eq(source(), 40UL)
  ignore(clock.advance(2UL))
  assert_eq(source(), 42UL)
}
