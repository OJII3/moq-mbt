///|
test "DriverReceiveResult keeps a forward-compatible fallback arm" {
  let result : @driver.DriverReceiveResult = Accepted
  let label = match result {
    Accepted => "accepted"
    Backpressure => "backpressure"
    Closed => "closed"
    DriverFailed => "failed"
    @driver.DriverReceiveResult::.. => "future"
  }
  assert_eq(label, "accepted")
}
