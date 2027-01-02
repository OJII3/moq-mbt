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
test "transport error messages include sizes, status, and detail" {
  assert_eq(TransportError("boom").message(), "boom")
  assert_eq(TransportError("boom").to_string(), "boom")
  assert_eq(ConnectionClosed.message(), "Connection is closed")
  assert_eq(ServerClosed.message(), "Server is closed")
  assert_eq(SendQueueFull.message(), "Transport send queue is full")
  assert_eq(
    SendTooLarge(9000, 4096).message(),
    "Stream send of 9000 bytes exceeds the transport limit of 4096 bytes",
  )
  assert_eq(StreamLimitReached.message(), "Local stream limit reached")
  assert_eq(
    DatagramSendUnavailable.message(),
    "Datagram sending is unavailable on this transport",
  )
  assert_eq(
    DatagramTooLarge(1300, 1200).message(),
    "Encoded datagram is 1300 bytes, exceeding the transport limit of 1200 bytes",
  )
  assert_eq(DatagramSendQueueFull.message(), "Datagram send queue is full")
  assert_eq(
    DatagramSendAllocationFailed.message(),
    "Datagram send allocation failed",
  )
  assert_eq(
    DatagramSendFailed(-7).message(),
    "Datagram send failed with status -7",
  )
  assert_eq(
    WebTransportFrame(NegativeSessionId).message(),
    "WebTransport frame encoding failed: WebTransport session ID must be non-negative",
  )
  let errors : Array[TransportError] = [
    ConnectionClosed,
    ServerClosed,
    SendQueueFull,
    SendTooLarge(1, 0),
    StreamLimitReached,
    DatagramSendUnavailable,
    DatagramTooLarge(1, 0),
    DatagramSendQueueFull,
    DatagramSendAllocationFailed,
    DatagramSendFailed(1),
    WebTransportFrame(NegativeStreamId),
  ]
  for error in errors {
    assert_eq(error.to_string(), error.message())
  }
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
test "stream send completion releases the reported buffer length in any order" {
  let send_sizes : Map[Int64, Int32] = Map([])
  send_sizes[7L] = 9
  send_sizes[11L] = 6
  let send_counts : Map[Int64, Int32] = Map([])
  send_counts[7L] = 2
  send_counts[11L] = 1
  let connection = Connection::{
    raw: None,
    config: TransportConfig::default(),
    version: Draft22,
    closing: false,
    close_started_ms: None,
    force_shutdown_requested: false,
    force_shutdown_ms: None,
    event_queue_failed: false,
    negotiated_alpn: None,
    datagram_capability: { enabled: false, max_length: 0, },
    close_observers: [],
    streams: {},
    stream_origins: {},
    paused_receive_streams: {},
    active_incoming: 0,
    active_outgoing: 0,
    send_sizes,
    send_counts,
    datagram_send_sizes: {},
    next_datagram_id: 1L,
    pending_sends: 3,
    pending_send_bytes: 15,
    pending_datagram_bytes: 0,
    pending_datagrams: 0,
    fingerprint_pins: [],
    verify_roots_pem: None,
    server_name: "",
  }
  connection.record_send_complete(11L, 6)
  assert_eq(connection.pending_send_bytes, 9)
  assert_eq(connection.pending_sends, 2)
  assert_true(connection.send_sizes.get(11L) is None)
  assert_eq(connection.send_sizes.get(7L), Some(9))

  connection.record_send_complete(7L, 5)
  assert_eq(connection.pending_send_bytes, 4)
  assert_eq(connection.pending_sends, 1)
  assert_eq(connection.send_sizes.get(7L), Some(4))

  connection.record_send_complete(7L, 4)
  assert_eq(connection.pending_send_bytes, 0)
  assert_eq(connection.pending_sends, 0)
  assert_true(connection.send_sizes.get(7L) is None)

  connection.record_send_complete(99L, 1)
  assert_eq(connection.pending_send_bytes, 0)
  assert_eq(connection.pending_sends, 0)
}

///|
test "closing a stream releases its purged pending send accounting" {
  let send_sizes : Map[Int64, Int32] = Map([])
  send_sizes[7L] = 9
  send_sizes[11L] = 6
  let send_counts : Map[Int64, Int32] = Map([])
  send_counts[7L] = 2
  send_counts[11L] = 1
  let connection = Connection::{
    raw: None,
    config: TransportConfig::default(),
    version: Draft22,
    closing: false,
    close_started_ms: None,
    force_shutdown_requested: false,
    force_shutdown_ms: None,
    event_queue_failed: false,
    negotiated_alpn: None,
    datagram_capability: { enabled: false, max_length: 0, },
    close_observers: [],
    streams: {},
    stream_origins: {},
    paused_receive_streams: {},
    active_incoming: 0,
    active_outgoing: 0,
    send_sizes,
    send_counts,
    datagram_send_sizes: {},
    next_datagram_id: 1L,
    pending_sends: 3,
    pending_send_bytes: 15,
    pending_datagram_bytes: 0,
    pending_datagrams: 0,
    fingerprint_pins: [],
    verify_roots_pem: None,
    server_name: "",
  }
  connection.release_stream_sends(7L)
  assert_eq(connection.pending_send_bytes, 6)
  assert_eq(connection.pending_sends, 1)
  assert_true(connection.send_sizes.get(7L) is None)
  assert_true(connection.send_counts.get(7L) is None)
  assert_eq(connection.send_sizes.get(11L), Some(6))
  assert_eq(connection.send_counts.get(11L), Some(1))
  connection.release_stream_sends(7L)
  assert_eq(connection.pending_send_bytes, 6)
  assert_eq(connection.pending_sends, 1)
  connection.release_stream_sends(11L)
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
    negotiated_alpn: None,
    datagram_capability: { enabled: false, max_length: 0, },
    close_observers: [],
    streams: {},
    stream_origins: {},
    paused_receive_streams: {},
    active_incoming: 0,
    active_outgoing: 0,
    send_sizes: {},
    send_counts: {},
    datagram_send_sizes: {},
    next_datagram_id: 3L,
    pending_sends: 0,
    pending_send_bytes: 0,
    pending_datagram_bytes: 9,
    pending_datagrams: 2,
    fingerprint_pins: [],
    verify_roots_pem: None,
    server_name: "",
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
