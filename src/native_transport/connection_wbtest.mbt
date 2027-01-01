///|
fn stream_action_name(action : StreamEventAction?) -> String {
  match action {
    None => "none"
    Some(Closed(Some(Local))) => "closed-local"
    Some(Closed(Some(Peer))) => "closed-peer"
    Some(Closed(None)) => "closed-unknown"
    Some(Started(Unidirectional)) => "started-uni"
    Some(Started(Bidirectional)) => "started-bidi"
    Some(Dropped) => "dropped"
  }
}

///|
fn close_decision_name(decision : CloseDecision) -> String {
  match decision {
    Wait => "wait"
    RequestForceShutdown => "force"
    Release => "release"
    Abandon => "abandon"
  }
}

///|
test "close polling waits, requests force shutdown, then releases or abandons" {
  assert_eq(
    close_decision_name(decide_close_step(false, false, 50UL, 100UL, 0UL)),
    "wait",
  )
  assert_eq(
    close_decision_name(decide_close_step(false, false, 100UL, 100UL, 0UL)),
    "force",
  )
  assert_eq(
    close_decision_name(decide_close_step(false, true, 100UL, 100UL, 0UL)),
    "wait",
  )
  assert_eq(
    close_decision_name(decide_close_step(false, true, 200UL, 100UL, 100UL)),
    "abandon",
  )
  assert_eq(
    close_decision_name(decide_close_step(false, false, 0UL, 0UL, 0UL)),
    "force",
  )
  assert_eq(
    close_decision_name(decide_close_step(false, true, 0UL, 0UL, 0UL)),
    "abandon",
  )
  assert_eq(
    close_decision_name(decide_close_step(true, true, 200UL, 100UL, 100UL)),
    "release",
  )
}

///|
test "failed native event queue stops close draining instead of spinning" {
  assert_true(should_drain_close_events(false, false))
  assert_false(should_drain_close_events(false, true))
  assert_false(should_drain_close_events(true, false))
  assert_false(should_drain_close_events(true, true))
  let codes = NativeEventCodes::new()
  assert_true(is_event_queue_failed_code(codes.event_queue_failed))
  assert_false(is_event_queue_failed_code(0))
  assert_false(is_event_queue_failed_code(codes.connection_connected))
}

///|
test "stream event decoding separates table, active, and peer limits" {
  let config = TransportConfig::default()
  let codes = NativeEventCodes::new()
  let started = codes.connection_peer_stream_started
  let closed = codes.stream_shutdown_complete
  assert_eq(
    stream_action_name(decide_stream_event(started, 2L, None, 0, 0, config)),
    "started-uni",
  )
  assert_eq(
    stream_action_name(decide_stream_event(started, 4L, None, 0, 0, config)),
    "started-bidi",
  )
  assert_eq(
    stream_action_name(
      decide_stream_event(
        started,
        4L,
        None,
        config.max_local_streams,
        0,
        config,
      ),
    ),
    "dropped",
  )
  assert_eq(
    stream_action_name(
      decide_stream_event(
        started,
        4L,
        None,
        0,
        config.max_active_incoming_streams,
        config,
      ),
    ),
    "dropped",
  )
  assert_eq(
    stream_action_name(
      decide_stream_event(started, 4L, None, 0, 0, {
        ..config,
        max_active_outgoing_streams: 1,
      }),
    ),
    "started-bidi",
  )
  assert_eq(
    stream_action_name(
      decide_stream_event(started, 4L, None, 0, 0, {
        ..config,
        max_peer_bidi_streams: 0,
        max_peer_unidi_streams: 0,
      }),
    ),
    "started-bidi",
  )
  assert_eq(
    stream_action_name(
      decide_stream_event(started, 2L, None, 0, 0, {
        ..config,
        max_peer_bidi_streams: 0,
        max_peer_unidi_streams: 0,
      }),
    ),
    "started-uni",
  )
  assert_eq(
    stream_action_name(
      decide_stream_event(closed, 4L, Some(Local), 0, 0, config),
    ),
    "closed-local",
  )
  assert_eq(
    stream_action_name(
      decide_stream_event(closed, 4L, Some(Peer), 0, 0, config),
    ),
    "closed-peer",
  )
  assert_eq(
    stream_action_name(decide_stream_event(closed, 4L, None, 0, 0, config)),
    "closed-unknown",
  )
  assert_eq(
    stream_action_name(
      decide_stream_event(codes.stream_data, 4L, None, 0, 0, config),
    ),
    "none",
  )
  assert_true(is_stream_lifecycle_event_code(closed))
  assert_true(is_stream_lifecycle_event_code(started))
  assert_false(is_stream_lifecycle_event_code(codes.stream_data))
}

///|
test "transport config defaults preserve existing limits and policy" {
  let config = TransportConfig::default()
  assert_eq(config.max_queued_bytes, 1024 * 1024)
  assert_eq(config.max_queued_events, 256)
  assert_eq(config.resume_queued_bytes, 512 * 1024)
  assert_eq(config.resume_queued_events, 128)
  assert_eq(config.max_local_streams, 64)
  assert_eq(config.max_active_incoming_streams, 64)
  assert_eq(config.max_active_outgoing_streams, 64)
  assert_eq(config.max_peer_bidi_streams, 64)
  assert_eq(config.max_peer_unidi_streams, 64)
  assert_eq(config.handshake_timeout_ms, 10000)
  assert_eq(config.idle_timeout_ms, 30000)
  assert_eq(config.max_datagram_sends, 64)
  assert_eq(config.max_pending_actions, 256)
  assert_true(config.execution_profile == LowLatency)
  assert_true(!config.send_buffering)
  assert_true(config.datagram_receive)
  assert_eq(config.internal_shutdown_code, 1L)
  assert_true(config.bind_address_family == PreferIPv4)
  assert_eq(config.close_timeout_ms, 1000)
  config.validate()
}

///|
test "transport config validation rejects unusable limits" {
  let base = TransportConfig::default()
  let invalid : Array[TransportConfig] = [
    { ..base, max_queued_bytes: 0, },
    { ..base, max_queued_events: 0, },
    { ..base, resume_queued_bytes: -1, },
    { ..base, resume_queued_bytes: base.max_queued_bytes + 1, },
    { ..base, resume_queued_events: base.max_queued_events + 1, },
    { ..base, max_local_streams: 0, },
    { ..base, max_active_incoming_streams: 0, },
    { ..base, max_active_outgoing_streams: 0, },
    { ..base, max_peer_bidi_streams: -1, },
    { ..base, max_peer_bidi_streams: 65536, },
    { ..base, max_peer_unidi_streams: 65536, },
    { ..base, handshake_timeout_ms: 0, },
    { ..base, idle_timeout_ms: 0, },
    { ..base, max_datagram_sends: 0, },
    { ..base, max_pending_actions: 0, },
    { ..base, internal_shutdown_code: -1L, },
    { ..base, internal_shutdown_code: 4611686018427387904L, },
    { ..base, close_timeout_ms: 0, },
  ]
  for config in invalid {
    let rejected = try {
      config.validate()
      false
    } catch {
      TransportError(_) => true
      _ => false
    }
    assert_true(rejected)
  }
}

///|
test "execution profiles map to stable native codes" {
  assert_eq(LowLatency.code(), 0)
  assert_eq(MaxThroughput.code(), 1)
  assert_eq(Scavenger.code(), 2)
  assert_eq(RealTime.code(), 3)
}

///|
test "bind address family preferences map to stable native codes" {
  assert_eq(PreferIPv4.code(), 0)
  assert_eq(PreferIPv6.code(), 1)
}

///|
test "stream close purge codes select only stream-scoped native events" {
  let purge = stream_event_purge_codes()
  let listed : Array[Int32] = []
  for index in 0..<(purge.length() / 4) {
    listed.push(read_i32_le(purge, index * 4))
  }
  let codes = NativeEventCodes::new()
  for
    event_type in [
      codes.stream_data,
      codes.stream_peer_send_shutdown,
      codes.stream_peer_send_aborted,
      codes.stream_send_complete,
      codes.stream_peer_receive_aborted,
      codes.stream_shutdown_complete,
      codes.stream_send_shutdown_complete,
    ] {
    assert_true(listed.contains(event_type))
  }
  assert_false(listed.contains(codes.connection_peer_stream_started))
  assert_false(listed.contains(codes.connection_connected))
}

///|
fn closed_connection() -> Connection {
  {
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
    next_datagram_id: 1L,
    pending_sends: 0,
    pending_send_bytes: 0,
    pending_datagram_bytes: 0,
    pending_datagrams: 0,
    fingerprint_pins: [],
    verify_roots_pem: None,
    server_name: "",
  }
}

///|
test "closed connection reports ConnectionClosed from next_event" {
  let connection = closed_connection()
  let next_raised = try {
    ignore(connection.next_event(0))
    false
  } catch {
    ConnectionClosed => true
    _ => false
  }
  assert_true(next_raised)
}

///|
test "remaining_event_wait_ms respects the deadline and Int32 range" {
  assert_eq(remaining_event_wait_ms(100UL, 0UL), 100)
  assert_eq(remaining_event_wait_ms(100UL, 40UL), 60)
  assert_eq(remaining_event_wait_ms(100UL, 100UL), 0)
  assert_eq(remaining_event_wait_ms(100UL, 200UL), 0)
  assert_eq(remaining_event_wait_ms(5000000000UL, 0UL), 2147483647)
}

///|
test "native event codes are unique and fit the purge mask" {
  let codes = NativeEventCodes::new()
  let values : Array[Int32] = [
    codes.stream_data,
    codes.stream_peer_send_shutdown,
    codes.stream_peer_send_aborted,
    codes.stream_peer_receive_aborted,
    codes.stream_send_complete,
    codes.stream_send_shutdown_complete,
    codes.stream_shutdown_complete,
    codes.connection_connected,
    codes.connection_datagram_state_changed,
    codes.connection_datagram_received,
    codes.connection_datagram_send_state_changed,
    codes.connection_peer_shutdown,
    codes.connection_transport_shutdown,
    codes.connection_shutdown_complete,
    codes.connection_peer_stream_started,
    codes.event_queue_failed,
    codes.connection_peer_certificate_received,
  ]
  assert_eq(values.length(), 17)
  assert_eq(codes.to_bytes().length(), 68)
  let seen : Map[Int32, Bool] = Map([])
  for value in values {
    assert_true(value > 0 && value < 32)
    assert_false(seen.contains(value))
    seen[value] = true
  }
}

///|
test "connect_with_alpn rejects an empty primary ALPN before networking" {
  let rejected = try {
    ignore(Connection::connect_with_alpn("127.0.0.1", 443, alpn=b""))
    false
  } catch {
    TransportError(message) => message.contains("ALPN")
    _ => false
  }
  assert_true(rejected)
}

///|
test "single receive event at the queue limit does not pause the stream" {
  let config = {
    ..TransportConfig::default(),
    max_queued_events: 1,
    resume_queued_events: 0,
  }
  let server = Server::listen_tls(
    ServerTls::generate(["localhost", "127.0.0.1"]),
    "127.0.0.1",
    0,
    config~,
  )
  defer server.close()
  let port = server.port()
  let client = Connection::connect_with_trust(
    "127.0.0.1",
    port,
    trust=Trust::fingerprints([server.certificate_sha256()]),
    config~,
  )
  defer client.close()
  let deadline = monotonic_now_ms() + 5000UL
  let mut client_connected = false
  while !client_connected && monotonic_now_ms() < deadline {
    let event = client.next_event(50) catch { _ => break }
    match event {
      Connected => client_connected = true
      _ => ()
    }
  }
  assert_true(client_connected)
  let mut accepted : Connection? = None
  while accepted is None && monotonic_now_ms() < deadline {
    accepted = server.accept(50)
  }
  let server_conn = accepted.unwrap()
  defer server_conn.close()
  let mut server_connected = false
  while !server_connected && monotonic_now_ms() < deadline {
    let event = server_conn.next_event(50) catch { _ => break }
    match event {
      Connected => server_connected = true
      _ => ()
    }
  }
  assert_true(server_connected)
  let stream = server_conn.open_uni() catch {
    _ => fail("server could not open a stream")
  }
  server_conn.send(stream, b"first") catch {
    _ => fail("server could not send the first chunk")
  }
  let mut received_first = false
  while !received_first && monotonic_now_ms() < deadline {
    let event = client.next_event(50) catch { _ => break }
    match event {
      StreamData(_, data) if data == b"first" => received_first = true
      _ => ()
    }
  }
  assert_true(received_first)
  // The queue was already empty when the single event was popped, so the
  // stream must not be paused and the next blocking wait must not stall.
  assert_eq(client.paused_receive_streams.length(), 0)
  let mut first_complete = false
  while !first_complete && monotonic_now_ms() < deadline {
    let event = server_conn.next_event(50) catch { _ => break }
    match event {
      SendCompleted(_, _) => first_complete = true
      _ => ()
    }
  }
  server_conn.send(stream, b"second", fin=true) catch {
    _ => fail("server could not send the second chunk")
  }
  let mut received_second = false
  while !received_second && monotonic_now_ms() < deadline {
    let event = client.next_event(-1) catch { _ => break }
    match event {
      StreamData(_, data) if data == b"second" => received_second = true
      _ => ()
    }
  }
  assert_true(received_second)
}

///|
test "live receive flow pauses above the limits and resumes after draining" {
  let config = TransportConfig::default()
  let server = Server::listen_tls(
    ServerTls::generate(["localhost", "127.0.0.1"]),
    "127.0.0.1",
    0,
    config~,
  )
  defer server.close()
  let port = server.port()
  let client = Connection::connect_with_trust(
    "127.0.0.1",
    port,
    trust=Trust::fingerprints([server.certificate_sha256()]),
    config~,
  )
  defer client.close()
  let deadline = monotonic_now_ms() + 10000UL
  let mut client_connected = false
  while !client_connected && monotonic_now_ms() < deadline {
    let event = client.next_event(50) catch { _ => break }
    match event {
      Connected => client_connected = true
      _ => ()
    }
  }
  assert_true(client_connected)
  let mut accepted : Connection? = None
  while accepted is None && monotonic_now_ms() < deadline {
    accepted = server.accept(50)
  }
  let server_conn = accepted.unwrap()
  defer server_conn.close()
  let mut server_connected = false
  while !server_connected && monotonic_now_ms() < deadline {
    let event = server_conn.next_event(50) catch { _ => break }
    match event {
      Connected => server_connected = true
      _ => ()
    }
  }
  assert_true(server_connected)
  let stream = server_conn.open_uni() catch {
    _ => fail("server could not open a stream")
  }
  let chunk_size = 600 * 1024
  let chunk = Bytes::make(chunk_size, b'a')
  server_conn.send(stream, chunk) catch {
    _ => fail("server could not send the first chunk")
  }
  let mut first_complete = false
  while !first_complete && monotonic_now_ms() < deadline {
    let event = server_conn.next_event(50) catch { _ => break }
    match event {
      SendCompleted(_, _) => first_complete = true
      _ => ()
    }
  }
  assert_true(first_complete)
  server_conn.send(stream, chunk, fin=true) catch {
    _ => fail("server could not send the second chunk")
  }
  let mut second_complete = false
  while !second_complete && monotonic_now_ms() < deadline {
    let event = server_conn.next_event(50) catch { _ => break }
    match event {
      SendCompleted(_, _) => second_complete = true
      _ => ()
    }
  }
  assert_true(second_complete)
  // Let the receive callbacks queue more than max_queued_bytes before the
  // application starts draining.
  native_sleep_ms(100)
  let mut saw_paused = false
  let mut saw_resumed = false
  let mut finished = false
  let mut total_bytes = 0
  while !finished && monotonic_now_ms() < deadline {
    let event = client.next_event(50) catch { _ => break }
    match event {
      StreamData(_, data) => total_bytes += data.length()
      StreamFinished(_) => finished = true
      _ => ()
    }
    if client.paused_receive_streams.length() > 0 {
      saw_paused = true
    } else if saw_paused {
      saw_resumed = true
    }
  }
  assert_true(saw_paused)
  assert_true(saw_resumed)
  assert_true(finished)
  assert_eq(total_bytes, 2 * chunk_size)
}

///|
fn receive_flow_name(decision : ReceiveFlowDecision) -> String {
  match decision {
    Keep => "keep"
    PauseStream => "pause"
    ResumeStreams => "resume"
  }
}

///|
test "receive flow pauses at the queue limits and resumes only after draining" {
  let config = TransportConfig::default()
  // The drained occupancy decides first: a single event that alone reaches
  // the limit must not pause its stream when the queue is already empty.
  assert_eq(
    receive_flow_name(
      decide_receive_flow(0, 0, config.max_queued_bytes, true, false, config),
    ),
    "keep",
  )
  assert_eq(
    receive_flow_name(
      decide_receive_flow(0, 0, config.max_queued_events, true, false, config),
    ),
    "keep",
  )
  // A receive-data event pauses its stream when the drained queue is still
  // above the resume thresholds and the occupancy including the event reaches
  // either limit.
  assert_eq(
    receive_flow_name(
      decide_receive_flow(
        config.max_queued_bytes - 1,
        0,
        1,
        true,
        false,
        config,
      ),
    ),
    "pause",
  )
  assert_eq(
    receive_flow_name(
      decide_receive_flow(
        config.max_queued_bytes - 1,
        0,
        0,
        true,
        false,
        config,
      ),
    ),
    "keep",
  )
  assert_eq(
    receive_flow_name(
      decide_receive_flow(
        0,
        config.max_queued_events - 1,
        0,
        true,
        false,
        config,
      ),
    ),
    "pause",
  )
  assert_eq(
    receive_flow_name(
      decide_receive_flow(
        0,
        config.max_queued_events - 2,
        0,
        true,
        false,
        config,
      ),
    ),
    "keep",
  )
  // Non-receive events never pause a stream.
  assert_eq(
    receive_flow_name(
      decide_receive_flow(
        config.max_queued_bytes,
        config.max_queued_events,
        1024,
        false,
        false,
        config,
      ),
    ),
    "keep",
  )
  // Hysteresis: paused streams stay paused above the resume thresholds and
  // resume once the drained occupancy reaches them, even if the event just
  // popped crossed the pause limit.
  assert_eq(
    receive_flow_name(
      decide_receive_flow(
        config.resume_queued_bytes + 1,
        0,
        config.max_queued_bytes,
        true,
        true,
        config,
      ),
    ),
    "pause",
  )
  assert_eq(
    receive_flow_name(
      decide_receive_flow(
        config.resume_queued_bytes,
        0,
        config.max_queued_bytes,
        true,
        true,
        config,
      ),
    ),
    "resume",
  )
  assert_eq(
    receive_flow_name(
      decide_receive_flow(
        0,
        config.resume_queued_events + 1,
        0,
        true,
        true,
        config,
      ),
    ),
    "keep",
  )
  assert_eq(
    receive_flow_name(
      decide_receive_flow(0, config.resume_queued_events, 0, true, true, config),
    ),
    "resume",
  )
  // Without paused streams the resume threshold alone changes nothing.
  assert_eq(
    receive_flow_name(
      decide_receive_flow(
        config.resume_queued_bytes,
        config.resume_queued_events,
        0,
        true,
        false,
        config,
      ),
    ),
    "keep",
  )
  // resume == max is valid; the drained occupancy decides and never pauses
  // because the queue is always at or below the resume threshold.
  let tight = { ..config, resume_queued_events: config.max_queued_events, }
  assert_eq(
    receive_flow_name(
      decide_receive_flow(0, config.max_queued_events, 0, true, true, tight),
    ),
    "resume",
  )
  assert_eq(
    receive_flow_name(
      decide_receive_flow(
        0,
        config.max_queued_events - 1,
        0,
        true,
        false,
        tight,
      ),
    ),
    "keep",
  )
  // A queue limit of one still only pauses while another event is queued, so
  // the next blocking pop can make progress.
  let single = { ..config, max_queued_events: 1, resume_queued_events: 0, }
  assert_eq(
    receive_flow_name(decide_receive_flow(0, 0, 1, true, false, single)),
    "keep",
  )
  assert_eq(
    receive_flow_name(decide_receive_flow(0, 1, 1, true, false, single)),
    "pause",
  )
  assert_eq(
    receive_flow_name(decide_receive_flow(0, 0, 1, true, true, single)),
    "resume",
  )
}
