///|
test "object drain starts idle" {
  let counters = @lifecycle.ObjectDrainCounters::new()
  assert_eq(counters.observed_streams, 0UL)
  assert_eq(counters.active_streams, 0UL)
  assert_true(counters.can_observe_stream(0UL) == false)
  assert_true(counters.can_begin(0UL))
  assert_true(counters.ready(0UL))
  assert_false(counters.has_work(false))
  assert_true(counters.has_work(true))
}

///|
test "object drain open and close keep active within observed" {
  let opened = @lifecycle.ObjectDrainCounters::new().note_open()
  assert_eq(opened.observed_streams, 1UL)
  assert_eq(opened.active_streams, 1UL)
  assert_true(opened.can_observe_stream(2UL))
  assert_true(opened.can_begin(1UL))
  assert_false(opened.ready(1UL))
  assert_true(opened.has_work(false))

  let still_active = opened.note_open().note_close()
  assert_eq(still_active.observed_streams, 2UL)
  assert_eq(still_active.active_streams, 1UL)
  assert_false(still_active.ready(2UL))

  let drained = still_active.note_close()
  assert_eq(drained.observed_streams, 2UL)
  assert_eq(drained.active_streams, 0UL)
  assert_true(drained.ready(2UL))
  assert_false(drained.ready(1UL))
  assert_false(drained.has_work(false))
}

///|
test "object drain observes each stream at most stream_count times" {
  let counters = @lifecycle.ObjectDrainCounters::new().note_open()
  assert_true(counters.can_observe_stream(2UL))
  assert_false(counters.can_observe_stream(1UL))
  assert_false(counters.can_begin(0UL))
  assert_true(counters.can_begin(1UL))
}

///|
test "object drain treats the maximum Stream Count as unknown until streams close" {
  let unknown = 0xffffffffffffffffUL
  let idle = @lifecycle.ObjectDrainCounters::new()
  assert_true(idle.ready(unknown))
  let opened = idle.note_open()
  assert_true(opened.can_begin(unknown))
  assert_true(opened.can_observe_stream(unknown))
  assert_false(opened.ready(unknown))
  assert_true(opened.note_close().ready(unknown))
}

///|
test "object drain state transitions preserve active within observed" {
  let idle = @lifecycle.ObjectDrainState::new()
  assert_eq(idle.observed_streams(), 0UL)
  assert_eq(idle.active_streams(), 0UL)
  assert_true(idle.ready(0UL))
  assert_false(idle.has_work(false))
  assert_true(idle.has_work(true))
  assert_true(idle.note_close() is Err(NoActiveStream))

  let opened = idle.note_open().unwrap()
  assert_eq(opened.observed_streams(), 1UL)
  assert_eq(opened.active_streams(), 1UL)
  assert_false(opened.ready(1UL))
  assert_true(opened.has_work(false))

  let both = opened.note_open().unwrap()
  assert_eq(both.observed_streams(), 2UL)
  assert_eq(both.active_streams(), 2UL)
  assert_true(both.can_begin(2UL))
  assert_false(both.can_observe_stream(2UL))

  let drained = both.note_close().unwrap().note_close().unwrap()
  assert_eq(drained.observed_streams(), 2UL)
  assert_eq(drained.active_streams(), 0UL)
  assert_true(drained.ready(2UL))
  assert_false(drained.ready(1UL))
  assert_false(drained.has_work(false))
}

///|
test "object drain state counters snapshot matches the owned state" {
  let state = @lifecycle.ObjectDrainState::new().note_open().unwrap()
  let counters = state.counters()
  assert_eq(counters.observed_streams, 1UL)
  assert_eq(counters.active_streams, 1UL)
  assert_true(counters.has_work(false))
}

///|
test "object drain state treats the maximum Stream Count as unknown" {
  let unknown = 0xffffffffffffffffUL
  let state = @lifecycle.ObjectDrainState::new().note_open().unwrap()
  assert_true(state.can_begin(unknown))
  assert_true(state.can_observe_stream(unknown))
  assert_false(state.ready(unknown))
  assert_true(state.note_close().unwrap().ready(unknown))
}
