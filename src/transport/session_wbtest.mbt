///|
test "transport errors map to typed session failures" {
  assert_eq(transport_failure_from_error(DatagramSendFailed(-7)), Backend(-7L))
  assert_eq(transport_failure_from_error(ConnectionClosed), Closed)
  assert_eq(transport_failure_from_error(ServerClosed), Closed)
  assert_eq(transport_failure_from_error(SendQueueFull), Unavailable)
  assert_eq(transport_failure_from_error(DatagramSendUnavailable), Unavailable)
  assert_eq(
    transport_failure_from_error(DatagramSendAllocationFailed),
    Unavailable,
  )
  assert_eq(transport_failure_from_error(TransportError("failed")), Unavailable)
  assert_eq(transport_failure_from_error(SendTooLarge(4, 2)), Internal)
  assert_eq(transport_failure_from_error(DatagramTooLarge(4, 2)), Internal)
}

///|
test "transport events translate to session events" {
  assert_eq(
    session_event_from_transport_event(StreamStarted(4L, Unidirectional)),
    Some(InboundStreamStarted(4L, Unidirectional)),
  )
  assert_eq(
    session_event_from_transport_event(StreamStarted(6L, Bidirectional)),
    Some(InboundStreamStarted(6L, Bidirectional)),
  )
  assert_eq(
    session_event_from_transport_event(Data(4L, b"bytes")),
    Some(StreamData(4L, b"bytes")),
  )
  assert_eq(
    session_event_from_transport_event(Datagram(b"datagram")),
    Some(DatagramReceived(b"datagram")),
  )
  assert_eq(
    session_event_from_transport_event(
      DatagramStateChanged({ enabled: true, max_length: 1200, }),
    ),
    Some(DatagramSendCapabilityChanged(enabled=true, max_length=1200)),
  )
  assert_eq(
    session_event_from_transport_event(StreamFinished(4L)),
    Some(InboundStreamFinished(4L)),
  )
  assert_eq(
    session_event_from_transport_event(StreamReset(4L, 7L)),
    Some(StreamReset(4L, 7UL)),
  )
  assert_eq(
    session_event_from_transport_event(SendStopped(4L, 8L)),
    Some(SendStopped(4L, 8UL)),
  )
  assert_eq(
    session_event_from_transport_event(Closed(9L)),
    Some(PeerClosed(9UL)),
  )
  assert_eq(
    session_event_from_transport_event(TransportClosed(-10)),
    Some(TransportFailed(Backend(-10L))),
  )
  assert_eq(
    session_event_from_transport_event(QueueOverflow),
    Some(TransportFailed(QueueOverflow)),
  )
}

///|
test "completion and timeout events are handled by the driver facade" {
  assert_eq(session_event_from_transport_event(Connected), None)
  assert_eq(session_event_from_transport_event(StreamClosed(4L)), None)
  assert_eq(session_event_from_transport_event(SendComplete(4L, true)), None)
  assert_eq(
    session_event_from_transport_event(
      DatagramSendStateChanged(1L, Acknowledged),
    ),
    None,
  )
  assert_eq(session_event_from_transport_event(StreamDataCommitted(4L)), None)
  assert_eq(session_event_from_transport_event(Timeout), None)
}

///|
fn closed_test_connection() -> Connection {
  {
    raw: None,
    streams: {},
    send_sizes: {},
    datagram_send_sizes: {},
    next_datagram_id: 1L,
    pending_sends: 0,
    pending_send_bytes: 0,
    pending_datagram_bytes: 0,
    pending_datagrams: 0,
  }
}

///|
test "session transport pairs stream completions in order" {
  let transport = QuicSessionTransport::new(closed_test_connection())
  let outcomes : Array[@driver.TransportWriteOutcome] = []
  transport.send_waiters[4L] = [
    fn(outcome) { outcomes.push(outcome) },
    fn(outcome) { outcomes.push(outcome) },
  ]
  transport.complete_send(StreamId(4L), false)
  transport.complete_send(StreamId(4L), true)
  transport.complete_send(StreamId(4L), false)
  assert_eq(outcomes, [Written, WriteCanceled])
  assert_true(transport.send_waiters.get(4L) is None)

  transport.send_waiters[5L] = [fn(outcome) { outcomes.push(outcome) }]
  transport.abandon_send(5L)
  assert_eq(outcomes[2], Abandoned)
  assert_true(transport.send_waiters.get(5L) is None)
}

///|
test "datagram send states map to transport write outcomes" {
  let non_final : @driver.TransportWriteOutcome? = None
  assert_eq(datagram_send_outcome(Unknown(0)), non_final)
  assert_eq(datagram_send_outcome(Sent), non_final)
  assert_eq(datagram_send_outcome(LostSuspect), non_final)
  assert_eq(datagram_send_outcome(Acknowledged), Some(Written))
  assert_eq(datagram_send_outcome(AcknowledgedSpurious), Some(Written))
  assert_eq(datagram_send_outcome(Canceled), Some(WriteCanceled))
  assert_eq(
    datagram_send_outcome(LostDiscarded),
    Some(WriteFailed(Unavailable)),
  )
}

///|
test "datagram completions are keyed by send ID and released once" {
  let transport = QuicSessionTransport::new(closed_test_connection())
  let outcomes : Array[(Int64, @driver.TransportWriteOutcome)] = []
  transport.datagram_waiters[10L] = fn(outcome) {
    outcomes.push((10L, outcome))
  }
  transport.datagram_waiters[20L] = fn(outcome) {
    outcomes.push((20L, outcome))
  }
  transport.complete_datagram(20L, Sent)
  transport.complete_datagram(20L, LostSuspect)
  transport.complete_datagram(20L, Unknown(7))
  assert_true(outcomes.is_empty())
  assert_eq(transport.datagram_waiters.length(), 2)

  transport.complete_datagram(20L, LostDiscarded)
  transport.complete_datagram(20L, Acknowledged)
  transport.complete_datagram(99L, Canceled)
  assert_eq(outcomes, [(20L, WriteFailed(Unavailable))])
  assert_true(transport.datagram_waiters.get(20L) is None)

  transport.complete_datagram(10L, AcknowledgedSpurious)
  assert_eq(outcomes, [(20L, WriteFailed(Unavailable)), (10L, Written)])
  assert_true(transport.datagram_waiters.is_empty())

  transport.datagram_waiters[30L] = fn(outcome) {
    outcomes.push((30L, outcome))
  }
  transport.complete_datagram(30L, Canceled)
  assert_eq(outcomes[2], (30L, WriteCanceled))
}

///|
test "abandoning datagrams releases every pending waiter once" {
  let transport = QuicSessionTransport::new(closed_test_connection())
  let first : Array[@driver.TransportWriteOutcome] = []
  let second : Array[@driver.TransportWriteOutcome] = []
  transport.datagram_waiters[1L] = fn(outcome) { first.push(outcome) }
  transport.datagram_waiters[2L] = fn(outcome) { second.push(outcome) }
  transport.abandon_datagrams()
  transport.abandon_datagrams()
  assert_eq(first, [Abandoned])
  assert_eq(second, [Abandoned])
  assert_true(transport.datagram_waiters.is_empty())
  transport.complete_datagram(1L, Acknowledged)
  assert_eq(first, [Abandoned])
}

///|
test "QuicSessionDriver forwards next_deadline_ms" {
  let session = @session.Session::new(Client, Draft22, { options: [], }).unwrap()
  let driver = QuicSessionDriver::new(closed_test_connection(), session)
  assert_eq(driver.next_deadline_ms(), None)
}

///|
test "transport monotonic clock advances" {
  let first = monotonic_now_ms()
  native_sleep_ms(2)
  let second = monotonic_now_ms()
  assert_true(second > first)
}
