///|
test "transport errors map to typed session failures" {
  assert_eq(transport_failure_from_error(DatagramSendFailed(-7)), Backend(-7L))
  assert_eq(transport_failure_from_error(ClientClosed), Closed)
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
fn closed_test_client() -> Client {
  {
    raw: None,
    streams: {},
    send_sizes: [],
    datagram_send_sizes: {},
    next_datagram_id: 1L,
    pending_send_bytes: 0,
    pending_datagram_bytes: 0,
    pending_datagrams: 0,
  }
}

///|
test "session transport pairs stream and datagram completions in order" {
  let transport = QuicSessionTransport::new(closed_test_client())
  let outcomes : Array[@driver.TransportWriteOutcome] = []
  transport.send_waiters[4L] = [
    fn(outcome) { outcomes.push(outcome) },
    fn(outcome) { outcomes.push(outcome) },
  ]
  transport.complete_send(4L, false)
  transport.complete_send(4L, true)
  transport.complete_send(4L, false)
  assert_eq(outcomes, [Written, WriteCanceled])
  assert_true(transport.send_waiters.get(4L) is None)

  transport.datagram_waiters.push(fn(outcome) { outcomes.push(outcome) })
  transport.complete_datagram()
  transport.complete_datagram()
  assert_eq(outcomes, [Written, WriteCanceled, Written])
  assert_true(transport.datagram_waiters.is_empty())

  transport.send_waiters[5L] = [fn(outcome) { outcomes.push(outcome) }]
  transport.abandon_send(5L)
  assert_eq(outcomes[3], Abandoned)
  assert_true(transport.send_waiters.get(5L) is None)
}
