///|
test "session take_notices_while drains a prefix and keeps the rest in order" {
  let subscriber = subscriber_started()
  let goaway = @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap()
  ignore(subscriber.receive(StreamData(StreamId(11), goaway)))
  assert_eq(subscriber.pending_notice_count(), 2)
  assert_eq(subscriber.take_notices_while(fn(_notice) { false }), [])
  assert_eq(subscriber.pending_notice_count(), 2)
  let calls = Ref(0)
  let first = subscriber.take_notices_while(fn(_notice) {
    calls.val = calls.val + 1
    calls.val == 1
  })
  assert_eq(first.length(), 1)
  assert_eq(calls.val, 2)
  assert_eq(subscriber.pending_notice_count(), 1)
  let second = subscriber.take_notices_while(fn(_notice) { true })
  assert_eq(second.length(), 1)
  assert_eq(subscriber.pending_notice_count(), 0)
  assert_eq(first + second, [
    Control(
      ControlMessageReceivedNotice(GoAway({ uri: b"", timeout_ms: 0UL, })),
    ),
    Control(ControlGoAwayReceivedNotice(b"", 0UL)),
  ])
  assert_eq(subscriber.take_notices(), [])
}

///|
test "raw receive queues notices that only take_notices drains" {
  let subscriber = subscriber_started()
  let goaway = @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap()
  let actions = subscriber.receive(StreamData(StreamId(11), goaway)).unwrap()
  // The action batch is separate from the notice queue. This is the raw
  // Sans-I/O contract documented on `Session::receive` and `take_notices`.
  assert_eq(actions, [])
  assert_eq(subscriber.pending_notice_count(), 2)
  let queued = subscriber.take_notices()
  assert_eq(queued.length(), 2)
  assert_eq(subscriber.pending_notice_count(), 0)
}
