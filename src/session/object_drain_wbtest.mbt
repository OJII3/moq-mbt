///|
test "session object drain count invariant across open close and cancel" {
  let drain = ObjectDrain::{
    state: @lifecycle.ObjectDrainState::new(),
    pending_done: None,
    pending_done_deadline: None,
    pending_done_expired: false,
    pending_done_timeout_ms: 0UL,
  }
  let done = @protocol.PublishDoneMessage::{
    code: 0UL,
    stream_count: 2UL,
    reason: b"",
  }

  ignore(drain.note_stream_open())
  ignore(drain.note_stream_open())
  assert_eq(drain.state.observed_streams(), 2UL)
  assert_eq(drain.state.active_streams(), 2UL)
  assert_true(drain.state.active_streams() <= drain.state.observed_streams())
  assert_true(drain.has_work())
  assert_false(drain.has_pending_done())

  drain.begin(done, 0UL, None)
  assert_false(drain.can_observe_stream())
  assert_true(drain.can_begin(done))
  assert_true(drain.take_ready_done() is None)

  drain.note_stream_closed()
  assert_eq(drain.state.observed_streams(), 2UL)
  assert_eq(drain.state.active_streams(), 1UL)
  assert_true(drain.state.active_streams() <= drain.state.observed_streams())
  assert_true(drain.take_ready_done() is None)

  drain.cancel()
  assert_false(drain.has_pending_done())
  assert_true(drain.has_work())
  assert_eq(drain.state.observed_streams(), 2UL)
  assert_eq(drain.state.active_streams(), 1UL)

  drain.begin(done, 0UL, None)
  drain.note_stream_closed()
  assert_eq(drain.state.observed_streams(), 2UL)
  assert_eq(drain.state.active_streams(), 0UL)
  assert_true(drain.state.active_streams() <= drain.state.observed_streams())
  assert_eq(drain.take_ready_done(), Some(done))
  assert_false(drain.has_pending_done())
  assert_false(drain.has_work())
}

///|
test "session object drain begins only when done covers observed streams" {
  let drain = ObjectDrain::{
    state: @lifecycle.ObjectDrainState::new().note_open().unwrap(),
    pending_done: None,
    pending_done_deadline: None,
    pending_done_expired: false,
    pending_done_timeout_ms: 0UL,
  }
  let too_small = @protocol.PublishDoneMessage::{
    code: 0UL,
    stream_count: 0UL,
    reason: b"",
  }
  let exact = @protocol.PublishDoneMessage::{
    code: 0UL,
    stream_count: 1UL,
    reason: b"",
  }
  assert_false(drain.can_begin(too_small))
  assert_true(drain.can_begin(exact))
  drain.begin(exact, 0UL, None)
  assert_false(drain.can_observe_stream())
  drain.note_stream_closed()
  assert_eq(drain.take_ready_done(), Some(exact))
}
