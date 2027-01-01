///|
test "object drain state rejects open at maximum observed count" {
  let saturated = ObjectDrainState::{
    observed_streams: 0xffffffffffffffffUL,
    active_streams: 0xffffffffffffffffUL,
  }
  assert_true(saturated.note_open() is Err(StreamCountExhausted))
  assert_eq(saturated.observed_streams(), 0xffffffffffffffffUL)
  assert_eq(saturated.active_streams(), 0xffffffffffffffffUL)
}
