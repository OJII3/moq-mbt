///|
fn queue_cache_action_deadline(action : @session.SessionAction) -> UInt64? {
  match action {
    SendObjectChunk(_, _, deadline) | SendObjectDatagram(_, _, deadline) =>
      Some(deadline)
    _ => None
  }
}

///|
fn queue_cache_actions_min_deadline(
  actions : @deque.Deque[@session.SessionAction],
) -> UInt64? {
  let mut earliest : UInt64? = None
  for action in actions {
    match queue_cache_action_deadline(action) {
      Some(deadline) =>
        earliest = @primitives.min_deadline(earliest, Some(deadline))
      None => ()
    }
  }
  earliest
}

///|
fn queue_cache_actions_deadline_count(
  actions : @deque.Deque[@session.SessionAction],
) -> Int64 {
  let mut count = 0L
  for action in actions {
    match queue_cache_action_deadline(action) {
      Some(_) => count = count + 1L
      None => ()
    }
  }
  count
}

///|
fn queue_cache_pending_min_deadline(
  driver : SessionDriver[FakeTransport],
) -> UInt64? {
  let mut earliest : UInt64? = None
  for item in driver.pending {
    match queue_cache_action_deadline(item.action) {
      Some(deadline) =>
        earliest = @primitives.min_deadline(earliest, Some(deadline))
      None => ()
    }
  }
  earliest
}

///|
fn queue_cache_pending_deadline_count(
  driver : SessionDriver[FakeTransport],
) -> Int64 {
  let mut count = 0L
  for item in driver.pending {
    match queue_cache_action_deadline(item.action) {
      Some(_) => count = count + 1L
      None => ()
    }
  }
  count
}

///|
fn queue_cache_pending_accounted(
  driver : SessionDriver[FakeTransport],
) -> (Int64, Int64) {
  let mut count = 0L
  let mut bytes = 0L
  for item in driver.pending {
    let (item_count, item_bytes, _, _) = action_pending_metadata(item.action)
    count = count + item_count
    bytes = bytes + item_bytes
  }
  (count, bytes)
}

///|
fn queue_cache_deferred_accounted(
  driver : SessionDriver[FakeTransport],
) -> (Int64, Int64) {
  let mut count = 0L
  let mut bytes = 0L
  for action in driver.deferred_actions {
    let (item_count, item_bytes, _, _) = action_pending_metadata(action)
    count = count + item_count
    bytes = bytes + item_bytes
  }
  (count, bytes)
}

///|
fn queue_cache_expected_next_deadline(
  driver : SessionDriver[FakeTransport],
) -> UInt64? {
  if driver.is_closed() {
    return None
  }
  let pending_deadline = @primitives.min_deadline(
    queue_cache_pending_min_deadline(driver),
    queue_cache_actions_min_deadline(driver.deferred_actions),
  )
  @primitives.min_deadline(pending_deadline, driver.session.next_deadline_ms())
}

///|
fn assert_driver_queue_caches(
  driver : SessionDriver[FakeTransport],
) -> Unit raise {
  assert_eq(
    driver.pending_min_deadline(),
    queue_cache_pending_min_deadline(driver),
  )
  assert_eq(
    driver.pending_deadline_cache.deadline_count,
    queue_cache_pending_deadline_count(driver),
  )
  let (pending_count, pending_bytes) = queue_cache_pending_accounted(driver)
  assert_eq(driver.pending_accounted_count, pending_count)
  assert_eq(driver.pending_accounted_bytes, pending_bytes)
  assert_eq(
    driver.deferred_min_deadline(),
    queue_cache_actions_min_deadline(driver.deferred_actions),
  )
  assert_eq(
    driver.deferred_cache.deadlines.deadline_count,
    queue_cache_actions_deadline_count(driver.deferred_actions),
  )
  assert_eq(driver.deferred_accounted(), queue_cache_deferred_accounted(driver))
  assert_eq(driver.pending_scratch_deadline_cache.deadline_count, 0L)
  assert_eq(driver.deferred_scratch_cache.deadlines.deadline_count, 0L)
  assert_eq(driver.deferred_scratch_cache.accounted_count, 0L)
  assert_eq(driver.deferred_scratch_cache.accounted_bytes, 0L)
  assert_eq(
    driver.next_deadline_ms(),
    queue_cache_expected_next_deadline(driver),
  )
}

///|
test "queue deadline cache tracks pending retries and aborts against brute force" {
  let transport = FakeTransport::new()
  transport.send_acceptance = Retry
  transport.datagram_acceptance = Retry
  let driver = SessionDriver::new(transport, driver_session(), {
    ..driver_config(8, 8, 8),
    max_pending_actions: 6,
    max_pending_bytes: 1024L,
    max_deferred_actions: 32,
    max_deferred_bytes: 4096L,
  })
  let now = Ref(100UL)
  driver.set_clock(fn() { now.val })
  assert_eq(
    driver.dispatch_actions([
      SendObjectChunk(StreamId(4L), b"aaaa", 200UL),
      SendChunk(StreamId(5L), b"bb"),
      SendObjectDatagram(DatagramToken(1UL), b"dd", 170UL),
    ]),
    Accepted,
  )
  assert_driver_queue_caches(driver)
  assert_eq(
    driver.dispatch_actions([
      SendObjectChunk(StreamId(6L), b"cccc", 150UL),
      AbortSend(StreamId(5L), 3UL),
    ]),
    Accepted,
  )
  assert_driver_queue_caches(driver)
  driver.route_session_actions([
    SendObjectChunk(StreamId(8L), b"ee", 120UL),
    SendObjectDatagram(DatagramToken(2UL), b"ff", 130UL),
    SendChunk(StreamId(9L), b"gg"),
    SendObjectChunk(StreamId(8L), b"hh", 110UL),
  ])
  assert_driver_queue_caches(driver)
  assert_true(driver.deferred_actions.length() > 0)
  assert_eq(driver.dispatch_actions([AbortSend(StreamId(8L), 5UL)]), Accepted)
  assert_driver_queue_caches(driver)
  now.val = 125UL
  driver.pump()
  assert_driver_queue_caches(driver)
  now.val = 200UL
  driver.pump()
  assert_driver_queue_caches(driver)
  transport.send_acceptance = Accepted
  transport.datagram_acceptance = Accepted
  driver.pump()
  assert_driver_queue_caches(driver)
  assert_eq(driver.pending_action_count(), 0)
}

///|
test "queue deadline cache tracks chunked send requeues and completion" {
  let transport = FakeTransport::new()
  let driver = SessionDriver::new(transport, driver_session(), {
    ..driver_config(8, 8, 8),
    max_send_chunk_bytes: 2,
    max_in_flight_sends: 1,
  })
  driver.set_now_ms(10UL)
  assert_eq(
    driver.dispatch_actions([
      SendObjectChunk(StreamId(4L), b"abcdef", 90UL),
      SendChunk(StreamId(5L), b"xy"),
    ]),
    Accepted,
  )
  assert_driver_queue_caches(driver)
  assert_eq(driver.next_deadline_ms(), Some(90UL))
  transport.complete_send(StreamId(4L), Written)
  assert_driver_queue_caches(driver)
  transport.complete_send(StreamId(4L), Written)
  assert_driver_queue_caches(driver)
  transport.complete_send(StreamId(4L), Written)
  assert_driver_queue_caches(driver)
  assert_eq(driver.pending_action_count(), 0)
  assert_eq(driver.next_deadline_ms(), None)
}

///|
test "queue deadline cache tracks deferred expiry and abort drops" {
  let transport = FakeTransport::new()
  transport.send_acceptance = Retry
  transport.datagram_acceptance = Retry
  let driver = SessionDriver::new(transport, driver_session(), {
    ..driver_config(8, 8, 8),
    max_pending_actions: 1,
    max_pending_bytes: 1024L,
    max_deferred_actions: 32,
    max_deferred_bytes: 4096L,
  })
  let now = Ref(100UL)
  driver.set_clock(fn() { now.val })
  assert_eq(
    driver.dispatch_actions([SendChunk(StreamId(4L), b"fill")]),
    Accepted,
  )
  driver.route_session_actions([
    SendChunk(StreamId(5L), b"a"),
    SendObjectChunk(StreamId(5L), b"b", 110UL),
    SendFin(StreamId(5L), b"c"),
    SendObjectDatagram(DatagramToken(1UL), b"d", 120UL),
    SendDatagram(DatagramToken(1UL), b"e"),
    SendChunk(StreamId(6L), b"f"),
    SendObjectChunk(StreamId(7L), b"g", 140UL),
  ])
  assert_driver_queue_caches(driver)
  assert_true(driver.deferred_actions.length() > 0)
  now.val = 110UL
  driver.pump()
  assert_driver_queue_caches(driver)
  now.val = 120UL
  driver.pump()
  assert_driver_queue_caches(driver)
  assert_eq(driver.dispatch_actions([AbortSend(StreamId(6L), 9UL)]), Accepted)
  assert_driver_queue_caches(driver)
  now.val = 140UL
  driver.pump()
  assert_driver_queue_caches(driver)
}

///|
test "deferred accounting cache is exact across overflow and clear" {
  let transport = FakeTransport::new()
  transport.send_acceptance = Retry
  let driver = SessionDriver::new(transport, driver_session(), {
    ..driver_config(8, 8, 8),
    max_pending_actions: 1,
    max_pending_bytes: 1024L,
    max_deferred_actions: 2,
    max_deferred_bytes: 1024L,
  })
  driver.set_now_ms(0UL)
  assert_eq(
    driver.dispatch_actions([SendChunk(StreamId(4L), b"fill")]),
    Accepted,
  )
  driver.route_session_actions([
    SendChunk(StreamId(5L), b"aa"),
    SendObjectChunk(StreamId(6L), b"bbb", 50UL),
  ])
  assert_driver_queue_caches(driver)
  assert_eq(driver.deferred_accounted(), (2L, 5L))
  driver.route_session_actions([SendChunk(StreamId(7L), b"cccc")])
  assert_true(driver.failed())
  assert_eq(driver.failure(), Some(PendingOverflow))
  assert_driver_queue_caches(driver)
  assert_eq(driver.deferred_accounted(), (0L, 0L))
  assert_eq(driver.deferred_actions.length(), 0)
}

///|
test "deadline cache dirty recompute matches brute force" {
  let cache = DeadlineCache::new()
  let actions : @deque.Deque[@session.SessionAction] = @deque.from_array([])
  let first : @session.SessionAction = SendObjectChunk(StreamId(1L), b"a", 50UL)
  let second : @session.SessionAction = SendObjectChunk(
    StreamId(2L),
    b"b",
    20UL,
  )
  let third : @session.SessionAction = SendObjectDatagram(
    DatagramToken(1UL),
    b"c",
    20UL,
  )
  let fourth : @session.SessionAction = SendChunk(StreamId(3L), b"d")
  let fifth : @session.SessionAction = SendObjectDatagram(
    DatagramToken(2UL),
    b"e",
    30UL,
  )
  for action in [first, second, third, fourth, fifth] {
    actions.push_back(action)
    cache.add_action(action)
  }
  assert_eq(cache.deadline_count, 4L)
  assert_eq(cache.min_for_actions(actions), Some(20UL))
  let removed = actions.pop_front().unwrap()
  cache.remove_action(removed)
  assert_eq(cache.min_for_actions(actions), Some(20UL))
  let removed = actions.pop_front().unwrap()
  cache.remove_action(removed)
  assert_true(cache.dirty)
  let added : @session.SessionAction = SendObjectChunk(StreamId(4L), b"f", 10UL)
  actions.push_back(added)
  cache.add_action(added)
  assert_eq(cache.min_for_actions(actions), Some(10UL))
  let removed = actions.pop_front().unwrap()
  cache.remove_action(removed)
  assert_eq(cache.min_for_actions(actions), Some(10UL))
  let removed = actions.pop_front().unwrap()
  cache.remove_action(removed)
  assert_eq(cache.min_for_actions(actions), Some(10UL))
  let removed = actions.pop_front().unwrap()
  cache.remove_action(removed)
  assert_eq(cache.min_for_actions(actions), Some(10UL))
  let removed = actions.pop_front().unwrap()
  cache.remove_action(removed)
  assert_eq(cache.min_for_actions(actions), None)
  assert_eq(cache.deadline_count, 0L)
  cache.clear()
  assert_eq(cache.min_for_actions(actions), None)
}

///|
test "deferred cache add and remove match action metadata" {
  let cache = DeferredCache::new()
  let actions : Array[@session.SessionAction] = [
    SendChunk(StreamId(1L), b"abc"),
    SendObjectChunk(StreamId(2L), b"de", 40UL),
    AbortSend(StreamId(3L), 1UL),
    StopReceiving(StreamId(4L), 2UL),
    SendObjectDatagram(DatagramToken(1UL), b"fghi", 20UL),
  ]
  let deque : @deque.Deque[@session.SessionAction] = @deque.from_array([])
  for action in actions {
    deque.push_back(action)
    cache.add_action(action)
  }
  assert_eq((cache.accounted_count, cache.accounted_bytes), (3L, 9L))
  assert_eq(cache.deadlines.min_for_actions(deque), Some(20UL))
  for _ in actions {
    let removed = deque.pop_front().unwrap()
    cache.remove_action(removed)
  }
  assert_eq((cache.accounted_count, cache.accounted_bytes), (0L, 0L))
  assert_eq(cache.deadlines.min_for_actions(deque), None)
  cache.clear()
}
