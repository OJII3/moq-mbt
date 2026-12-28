///|
test "datagram send states distinguish interim and final results" {
  assert_true(!Sent.is_final())
  assert_true(!LostSuspect.is_final())
  assert_true(!Unknown(77).is_final())
  assert_true(LostDiscarded.is_final())
  assert_true(Acknowledged.is_final())
  assert_true(AcknowledgedSpurious.is_final())
  assert_true(Canceled.is_final())
  assert_eq(datagram_send_state_from_code(4), Acknowledged)
  assert_eq(datagram_send_state_from_code(5), AcknowledgedSpurious)
  assert_eq(datagram_send_state_from_code(88), Unknown(88))
}

///|
test "datagram send preflight reports disabled, size, and queue limits" {
  let config = TransportConfig::default()
  let capability = DatagramSendCapability::{ enabled: false, max_length: 0, }
  let disabled = try {
    validate_datagram_send(1, capability, 0, 0, config)
    0
  } catch {
    DatagramSendUnavailable => 1
    _ => 2
  }
  assert_eq(disabled, 1)

  let capability = DatagramSendCapability::{ enabled: true, max_length: 5, }
  let oversized = try {
    validate_datagram_send(6, capability, 0, 0, config)
    0
  } catch {
    DatagramTooLarge(actual, maximum) if actual == 6 && maximum == 5 => 1
    _ => 2
  }
  assert_eq(oversized, 1)

  let queue_full = try {
    validate_datagram_send(1, capability, 0, config.max_datagram_sends, config)
    0
  } catch {
    DatagramSendQueueFull => 1
    _ => 2
  }
  assert_eq(queue_full, 1)
}

///|
test "stream send completion releases only its matching queued buffer" {
  let send_sizes : Map[Int64, @deque.Deque[Int32]] = Map([])
  send_sizes[7L] = @deque.from_array([4, 5])
  send_sizes[11L] = @deque.from_array([6])
  let connection = Connection::{
    raw: None,
    config: TransportConfig::default(),
    version: Draft22,
    closing: false,
    close_started_ms: None,
    force_shutdown_requested: false,
    force_shutdown_ms: None,
    event_queue_failed: false,
    pending_event: None,
    negotiated_alpn: None,
    datagram_capability: { enabled: false, max_length: 0, },
    close_observers: [],
    streams: {},
    stream_origins: {},
    active_incoming: 0,
    active_outgoing: 0,
    send_sizes,
    datagram_send_sizes: {},
    next_datagram_id: 1L,
    pending_sends: 3,
    pending_send_bytes: 15,
    pending_datagram_bytes: 0,
    pending_datagrams: 0,
    fingerprint_pins: [],
  }
  connection.record_send_complete(11L)
  assert_eq(connection.pending_send_bytes, 9)
  assert_eq(connection.pending_sends, 2)
  assert_true(connection.send_sizes.get(11L) is None)
  assert_eq(connection.send_sizes.get(7L).unwrap().to_array(), [4, 5])

  connection.record_send_complete(7L)
  assert_eq(connection.pending_send_bytes, 5)
  assert_eq(connection.pending_sends, 1)
  assert_eq(connection.send_sizes.get(7L).unwrap().to_array(), [5])

  connection.record_send_complete(7L)
  assert_eq(connection.pending_send_bytes, 0)
  assert_eq(connection.pending_sends, 0)
  assert_true(connection.send_sizes.get(7L) is None)

  connection.record_send_complete(99L)
  assert_eq(connection.pending_send_bytes, 0)
  assert_eq(connection.pending_sends, 0)
}

///|
test "interim datagram states retain buffers and final states release them" {
  let connection = Connection::{
    raw: None,
    config: TransportConfig::default(),
    version: Draft22,
    closing: false,
    close_started_ms: None,
    force_shutdown_requested: false,
    force_shutdown_ms: None,
    event_queue_failed: false,
    pending_event: None,
    negotiated_alpn: None,
    datagram_capability: { enabled: false, max_length: 0, },
    close_observers: [],
    streams: {},
    stream_origins: {},
    active_incoming: 0,
    active_outgoing: 0,
    send_sizes: {},
    datagram_send_sizes: {},
    next_datagram_id: 3L,
    pending_sends: 0,
    pending_send_bytes: 0,
    pending_datagram_bytes: 9,
    pending_datagrams: 2,
    fingerprint_pins: [],
  }
  connection.datagram_send_sizes[1L] = 5
  connection.datagram_send_sizes[2L] = 4

  connection.record_datagram_send_state(1L, LostSuspect)
  assert_eq(connection.pending_datagram_bytes, 9)
  assert_eq(connection.pending_datagrams, 2)

  connection.record_datagram_send_state(1L, Acknowledged)
  assert_eq(connection.pending_datagram_bytes, 4)
  assert_eq(connection.pending_datagrams, 1)
  assert_true(connection.datagram_send_sizes.get(1L) is None)
  assert_eq(connection.datagram_send_sizes.get(2L), Some(4))

  let unknown_final = try {
    connection.record_datagram_send_state(99L, Canceled)
    false
  } catch {
    TransportError(_) => true
    _ => false
  }
  assert_true(unknown_final)
}

///|
fn datagram_result_name(result : TransportError?) -> String {
  match result {
    None => "ok"
    Some(DatagramSendAllocationFailed) => "alloc"
    Some(DatagramSendFailed(status)) => "backend \{status}"
    Some(_) => "other"
  }
}

///|
test "datagram send result fields map to allocation and backend failures" {
  assert_eq(datagram_result_name(datagram_send_result_error(0, false)), "ok")
  assert_eq(datagram_result_name(datagram_send_result_error(0, true)), "alloc")
  assert_eq(
    datagram_result_name(datagram_send_result_error(123, false)),
    "backend 123",
  )
  assert_eq(
    datagram_result_name(datagram_send_result_error(123, true)),
    "alloc",
  )
}
