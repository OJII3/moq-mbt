///|
impl NativeConnectionOps for FakeConnection with fn next_event(
  self,
  _timeout_ms,
) {
  if self.events.is_empty() {
    Timeout
  } else {
    self.events.remove(0)
  }
}

///|
impl NativeConnectionOps for FakeConnection with fn offered_version(self) {
  self.offered_version
}

///|
impl NativeConnectionOps for FakeConnection with fn negotiated_alpn(self) {
  self.negotiated_alpn
}

///|
impl NativeConnectionOps for FakeConnection with fn negotiated_version(self) {
  match self.negotiated_version {
    Some(value) => Some(value)
    None =>
      match self.negotiated_alpn {
        Some(alpn) => @protocol.version_from_alpn_bytes(alpn)
        None => None
      }
  }
}

///|
impl NativeConnectionOps for FakeConnection with fn datagram_send_capability(
  self,
) {
  self.datagram_capability
}

///|
impl NativeConnectionOps for FakeConnection with fn close_connection_now(
  self,
  code,
  clock,
) {
  self.closed_code = Some(code)
  self.close_clock_calls += 1
  self.close_clock_value = Some(clock())
}

///|
fn native_test_setup() -> @protocol.Setup {
  { options: [], }
}

///|
fn native_peer_setup_events(connection : FakeConnection) -> Unit {
  connection.events.push(Connected)
  connection.events.push(StreamStarted(StreamId(11), Unidirectional))
  connection.events.push(
    StreamData(StreamId(11), @protocol.encode_setup({ options: [], }).unwrap()),
  )
}

///|
test "native client selects the version from the negotiated ALPN and completes SETUP" {
  let connection = FakeConnection::new()
  native_peer_setup_events(connection)
  let client = match
    NativeClient::from_connection(
      connection,
      native_test_setup(),
      connect_timeout_ms=Some(1000UL),
      clock=fn() { 0UL },
    ) {
    Ok(client) => client
    Err(error) => fail("native client did not open: \{error.to_repr()}")
  }
  assert_eq(client.version(), Draft22)
  assert_true(!client.is_closed())
  assert_true(connection.sends.length() > 0)
  let no_notice = match client.next_notice(timeout_ms=0) {
    Ok(Timeout) => true
    _ => false
  }
  assert_true(no_notice)
  client.close()
  assert_eq(connection.closed_code, Some(0L))
}

///|
test "native client exposes offered and negotiated versions and ALPN" {
  let connection = FakeConnection::new()
  native_peer_setup_events(connection)
  let client = match
    NativeClient::from_connection(
      connection,
      native_test_setup(),
      connect_timeout_ms=Some(1000UL),
      clock=fn() { 0UL },
    ) {
    Ok(client) => client
    Err(error) => fail("native client did not open: \{error.to_repr()}")
  }
  assert_eq(client.version(), Draft22)
  assert_eq(client.negotiated_version(), Draft22)
  assert_eq(client.offered_version(), Draft22)
  assert_eq(client.negotiated_alpn(), Some(b"moqt-22"))
  client.close()
}

///|
test "native client stores the observed WebTransport ALPN" {
  let connection = FakeConnection::new()
  connection.negotiated_alpn = Some(@protocol.http3_alpn_bytes())
  connection.negotiated_version = Some(Draft22)
  native_peer_setup_events(connection)
  let client = match
    NativeClient::from_connection(
      connection,
      native_test_setup(),
      connect_timeout_ms=Some(1000UL),
      clock=fn() { 0UL },
    ) {
    Ok(client) => client
    Err(error) => fail("WebTransport client did not open: \{error.to_repr()}")
  }
  assert_eq(client.negotiated_version(), Draft22)
  assert_eq(client.negotiated_alpn(), Some(@protocol.http3_alpn_bytes()))
  client.close()
}

///|
test "native client reports no ALPN when the transport did not expose one" {
  let connection = FakeConnection::new()
  connection.negotiated_alpn = None
  connection.negotiated_version = Some(Draft22)
  native_peer_setup_events(connection)
  let client = match
    NativeClient::from_connection(
      connection,
      native_test_setup(),
      connect_timeout_ms=Some(1000UL),
      clock=fn() { 0UL },
    ) {
    Ok(client) => client
    Err(error) => fail("native client did not open: \{error.to_repr()}")
  }
  assert_eq(client.negotiated_alpn(), None)
  client.close()
}

///|
test "native client rejects an unsupported negotiated ALPN" {
  let connection = FakeConnection::new()
  connection.negotiated_alpn = Some(b"moqt-21")
  native_peer_setup_events(connection)
  let result = NativeClient::from_connection(
    connection,
    native_test_setup(),
    connect_timeout_ms=Some(1000UL),
    clock=fn() { 0UL },
  )
  match result {
    Err(UnsupportedAlpn(alpn)) => assert_eq(alpn, "moqt-21")
    Ok(_) => fail("an unsupported ALPN was accepted")
    Err(error) => fail("unexpected error: \{error.to_repr()}")
  }
  assert_eq(connection.closed_code, Some(0L))
}

///|
test "native client selects a WebTransport version from negotiated_version" {
  let connection = FakeConnection::new()
  connection.negotiated_alpn = Some(@protocol.http3_alpn_bytes())
  connection.negotiated_version = Some(Draft22)
  native_peer_setup_events(connection)
  let client = match
    NativeClient::from_connection(
      connection,
      native_test_setup(),
      connect_timeout_ms=Some(1000UL),
      clock=fn() { 0UL },
    ) {
    Ok(client) => client
    Err(error) => fail("WebTransport client did not open: \{error.to_repr()}")
  }
  assert_eq(client.version(), Draft22)
  client.close()
}

///|
test "native client fails closed when ALPN is unavailable" {
  let connection = FakeConnection::new()
  connection.negotiated_alpn = None
  native_peer_setup_events(connection)
  let result = NativeClient::from_connection(
    connection,
    native_test_setup(),
    connect_timeout_ms=Some(1000UL),
    clock=fn() { 0UL },
  )
  match result {
    Err(Connection(TransportError(message))) =>
      assert_true(message.contains("negotiated ALPN"))
    Ok(_) => fail("a connection without a negotiated ALPN was accepted")
    Err(error) => fail("unexpected error: \{error.to_repr()}")
  }
  assert_eq(connection.closed_code, Some(0L))
}

///|
test "native client reports handshake timeout and closes the connection" {
  let connection = FakeConnection::new()
  let mut now = 0UL
  let result = NativeClient::from_connection(
    connection,
    native_test_setup(),
    connect_timeout_ms=Some(1000UL),
    clock=fn() {
      now = now + 50UL
      now
    },
  )
  match result {
    Err(Timeout) => ()
    Ok(_) => fail("handshake timeout was not reported")
    Err(error) => fail("unexpected error: \{error.to_repr()}")
  }
  assert_eq(connection.closed_code, Some(0L))
}

///|
test "native client reports peer close before Connected and closes the connection" {
  let connection = FakeConnection::new()
  connection.events.push(PeerClosed(7L))
  let result = NativeClient::from_connection(
    connection,
    native_test_setup(),
    connect_timeout_ms=Some(1000UL),
    clock=fn() { 0UL },
  )
  match result {
    Err(PeerClosed(7L)) => ()
    Ok(_) => fail("peer close was not reported")
    Err(error) => fail("unexpected error: \{error.to_repr()}")
  }
  assert_eq(connection.closed_code, Some(0L))
}

///|
test "native client reports transport failure before Connected" {
  let connection = FakeConnection::new()
  connection.events.push(TransportClosed(42))
  let result = NativeClient::from_connection(
    connection,
    native_test_setup(),
    connect_timeout_ms=Some(1000UL),
    clock=fn() { 0UL },
  )
  match result {
    Err(TransportClosed(42)) => ()
    Ok(_) => fail("transport failure was not reported")
    Err(error) => fail("unexpected error: \{error.to_repr()}")
  }
  assert_eq(connection.closed_code, Some(0L))
}

///|
test "native client keeps reading transport events while output is backpressured" {
  let connection = FakeConnection::new()
  native_peer_setup_events(connection)
  connection.send_error = Some(SendQueueFull)
  let client = match
    NativeClient::from_connection(
      connection,
      native_test_setup(),
      driver_config={
        ..@driver.SessionDriverConfig::default(),
        max_pending_actions: 1,
      },
      connect_timeout_ms=Some(1000UL),
      clock=fn() { 0UL },
    ) {
    Ok(client) => client
    Err(error) => fail("native client did not open: \{error.to_repr()}")
  }
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  ignore(client.operations().subscribe_track(track).unwrap())
  ignore(client.take_notices())
  ignore(client.take_opened_streams())
  assert_true(client.backpressured())

  connection.events.push(StreamStarted(StreamId(50), Unidirectional))
  connection.events.push(StreamData(StreamId(50), b""))
  match client.next_notice(timeout_ms=10) {
    Ok(_) => ()
    Err(error) => fail("unexpected error: \{error.to_repr()}")
  }
  assert_eq(connection.events.length(), 0)

  connection.send_error = None
  client.tick()
  assert_false(client.backpressured())
}

///|
test "native client preserves notices received before SETUP in order" {
  let connection = FakeConnection::new()
  connection.events.push(Connected)
  connection.events.push(StreamDropped(StreamId(5L), ActiveStreamLimit))
  connection.events.push(StreamDropped(StreamId(7L), EventQueueCount))
  connection.events.push(StreamStarted(StreamId(11), Unidirectional))
  connection.events.push(
    StreamData(StreamId(11), @protocol.encode_setup({ options: [], }).unwrap()),
  )
  let client = match
    NativeClient::from_connection(
      connection,
      native_test_setup(),
      connect_timeout_ms=Some(1000UL),
      clock=fn() { 0UL },
    ) {
    Ok(client) => client
    Err(error) => fail("native client did not open: \{error.to_repr()}")
  }
  assert_eq(client.take_notices(), [
    Stream(StreamDroppedNotice(StreamId(5L), ActiveStreamLimit)),
    Stream(StreamDroppedNotice(StreamId(7L), EventQueueCount)),
  ])
  client.close()
}

///|
test "native client drains notices before resuming event reads" {
  let connection = FakeConnection::new()
  native_peer_setup_events(connection)
  let client = match
    NativeClient::from_connection(
      connection,
      native_test_setup(),
      driver_config={
        ..@driver.SessionDriverConfig::default(),
        max_pending_notices: 1,
      },
      connect_timeout_ms=Some(1000UL),
      clock=fn() { 0UL },
    ) {
    Ok(client) => client
    Err(error) => fail("native client did not open: \{error.to_repr()}")
  }
  ignore(client.take_notices())
  ignore(client.take_opened_streams())
  let goaway = @protocol.encode_goaway({ uri: b"abc", timeout_ms: 0UL, }).unwrap()
  assert_eq(
    client.driver.handle_transport_event(StreamData(StreamId(11), goaway)),
    Backpressure,
  )
  assert_true(client.input_backpressured())
  connection.events.push(StreamStarted(StreamId(50), Unidirectional))
  connection.events.push(StreamData(StreamId(50), b""))
  assert_true(client.pump_once(10) is Ok(Progressed))
  assert_false(client.input_backpressured())
  assert_eq(connection.events.length(), 2)
  assert_true(client.pump_once(10) is Ok(Progressed))
  assert_eq(connection.events.length(), 1)
  client.close()
}

///|
test "native client pump_once reports timeout without an event" {
  let connection = FakeConnection::new()
  native_peer_setup_events(connection)
  let client = match
    NativeClient::from_connection(
      connection,
      native_test_setup(),
      connect_timeout_ms=Some(1000UL),
      clock=fn() { 0UL },
    ) {
    Ok(client) => client
    Err(error) => fail("native client did not open: \{error.to_repr()}")
  }
  ignore(client.take_notices())
  assert_true(client.pump_once(0) is Ok(TimedOut))
  client.close()
}

///|
test "native client processes send completion while output is backpressured" {
  let connection = FakeConnection::new()
  native_peer_setup_events(connection)
  connection.send_error = Some(SendQueueFull)
  let client = match
    NativeClient::from_connection(
      connection,
      native_test_setup(),
      driver_config={
        ..@driver.SessionDriverConfig::default(),
        max_pending_actions: 1,
        max_in_flight_sends: 1,
      },
      connect_timeout_ms=Some(1000UL),
      clock=fn() { 0UL },
    ) {
    Ok(client) => client
    Err(error) => fail("native client did not open: \{error.to_repr()}")
  }
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  ignore(client.operations().subscribe_track(track).unwrap())
  let other = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"audio",
  }
  ignore(client.operations().subscribe_track(other).unwrap())
  ignore(client.take_notices())
  ignore(client.take_opened_streams())
  connection.send_error = None
  client.tick()
  assert_true(client.backpressured())
  let sent_before = connection.sends.length()
  let in_flight_stream = connection.sends[0].0
  connection.events.push(SendCompleted(StreamId(in_flight_stream), false))
  match client.next_notice(timeout_ms=10) {
    Ok(_) => ()
    Err(error) => fail("unexpected error: \{error.to_repr()}")
  }
  assert_eq(connection.events.length(), 0)
  assert_true(connection.sends.length() > sent_before)
  client.close()
}

///|
test "native client distinguishes timeout, value, and ended wait results" {
  let connection = FakeConnection::new()
  native_peer_setup_events(connection)
  let client = match
    NativeClient::from_connection(
      connection,
      native_test_setup(),
      connect_timeout_ms=Some(1000UL),
      clock=fn() { 0UL },
    ) {
    Ok(client) => client
    Err(error) => fail("native client did not open: \{error.to_repr()}")
  }
  ignore(client.take_notices())
  ignore(client.take_opened_streams())
  assert_true(client.next_notice(timeout_ms=0) is Ok(Timeout))
  assert_true(client.next_opened_stream(timeout_ms=0) is Ok(Timeout))
  assert_true(client.next_notice() is Ok(Timeout))
  connection.events.push(PeerClosed(3L))
  match client.next_notice(timeout_ms=0) {
    Ok(Value(Lifecycle(SessionEndedNotice(Peer(3UL))))) => ()
    Ok(_) => fail("peer close did not produce the expected notice")
    Err(error) => fail("unexpected error: \{error.to_repr()}")
  }
  assert_true(client.next_notice(timeout_ms=0) is Ok(Ended))
  assert_true(client.next_opened_stream(timeout_ms=0) is Ok(Ended))
  client.close()
}

///|
async test "native client async handshake succeeds and close_async releases the connection" {
  let connection = FakeConnection::new()
  native_peer_setup_events(connection)
  let client = match
    NativeClient::from_connection_async(
      connection,
      native_test_setup(),
      connect_timeout_ms=Some(1000UL),
      setup_timeout_ms=Some(1000UL),
      clock=fn() { 0UL },
    ) {
    Ok(client) => client
    Err(error) => fail("async native client did not open: \{error.to_repr()}")
  }
  assert_eq(client.version(), Draft22)
  assert_true(connection.closed_code is None)
  client.close_async(timeout_ms=100UL)
  assert_eq(connection.closed_code, Some(0L))
  assert_true(connection.close_done)
}

///|
async test "native client async reports connect timeout separately from setup timeout" {
  let no_connect = FakeConnection::new()
  match
    NativeClient::from_connection_async(
      no_connect,
      native_test_setup(),
      connect_timeout_ms=Some(0UL),
      setup_timeout_ms=Some(1000UL),
      clock=fn() { 0UL },
    ) {
    Err(ConnectTimeout) => ()
    Ok(_) => fail("connect timeout was not reported")
    Err(error) => fail("unexpected error: \{error.to_repr()}")
  }
  assert_eq(no_connect.closed_code, Some(0L))
  let no_setup = FakeConnection::new()
  no_setup.events.push(Connected)
  match
    NativeClient::from_connection_async(
      no_setup,
      native_test_setup(),
      connect_timeout_ms=Some(1000UL),
      setup_timeout_ms=Some(0UL),
      clock=fn() { 0UL },
    ) {
    Err(SetupTimeout) => ()
    Ok(_) => fail("setup timeout was not reported")
    Err(error) => fail("unexpected error: \{error.to_repr()}")
  }
  assert_eq(no_setup.closed_code, Some(0L))
}

///|
async test "native client async rejects an unsupported negotiated ALPN" {
  let connection = FakeConnection::new()
  connection.negotiated_alpn = Some(b"moqt-21")
  native_peer_setup_events(connection)
  match
    NativeClient::from_connection_async(
      connection,
      native_test_setup(),
      connect_timeout_ms=Some(1000UL),
      setup_timeout_ms=Some(1000UL),
      clock=fn() { 0UL },
    ) {
    Err(UnsupportedAlpn(alpn)) => assert_eq(alpn, "moqt-21")
    Ok(_) => fail("an unsupported ALPN was accepted")
    Err(error) => fail("unexpected error: \{error.to_repr()}")
  }
  assert_eq(connection.closed_code, Some(0L))
}

///|
async test "native client async handshake cancellation closes the connection" {
  let connection = FakeConnection::new()
  let result = @async.with_timeout_opt(10, async fn() {
    NativeClient::from_connection_async(
      connection,
      native_test_setup(),
      connect_timeout_ms=Some(100000UL),
      setup_timeout_ms=Some(100000UL),
      clock=fn() { 0UL },
    )
  })
  assert_true(result is None)
  assert_eq(connection.closed_code, Some(0L))
}

///|
async test "native client close_async uses a nonzero graceful timeout" {
  let connection = FakeConnection::new()
  native_peer_setup_events(connection)
  let client = match
    NativeClient::from_connection_async(
      connection,
      native_test_setup(),
      connect_timeout_ms=Some(1000UL),
      setup_timeout_ms=Some(1000UL),
      clock=fn() { 0UL },
    ) {
    Ok(client) => client
    Err(error) => fail("async native client did not open: \{error.to_repr()}")
  }
  connection.close_polls_until_done = 3
  client.close_async(timeout_ms=100UL)
  assert_eq(connection.close_polls, 3)
  assert_eq(connection.poll_timeouts.length(), 3)
  for timeout in connection.poll_timeouts {
    assert_eq(timeout, 50UL)
  }
  assert_true(connection.close_done)
}

///|
async test "native client close_async forces only after the deadline" {
  let connection = FakeConnection::new()
  native_peer_setup_events(connection)
  let client = match
    NativeClient::from_connection_async(
      connection,
      native_test_setup(),
      connect_timeout_ms=Some(1000UL),
      setup_timeout_ms=Some(1000UL),
      clock=fn() { 0UL },
    ) {
    Ok(client) => client
    Err(error) => fail("async native client did not open: \{error.to_repr()}")
  }
  connection.close_polls_until_done = 1000
  client.close_async(timeout_ms=0UL)
  assert_eq(connection.close_polls, 2)
  assert_eq(connection.poll_timeouts.length(), 2)
  assert_eq(connection.poll_timeouts[0], 0UL)
  assert_eq(connection.poll_timeouts[1], 0UL)
  assert_true(!connection.close_done)
  let before = connection.poll_timeouts.length()
  client.close_async(timeout_ms=5UL)
  let total = connection.poll_timeouts.length()
  assert_true(total - before >= 3)
  let grace = connection.poll_timeouts[before]
  assert_true(grace > 0UL)
  let mut index = before
  while index < total - 2 {
    assert_eq(connection.poll_timeouts[index], grace)
    index += 1
  }
  assert_eq(connection.poll_timeouts[total - 2], 0UL)
  assert_eq(connection.poll_timeouts[total - 1], 0UL)
  assert_true(connection.close_polls < 100)
  assert_true(!connection.close_done)
}

///|
test "native client records stream purposes for opened streams" {
  let connection = FakeConnection::new()
  native_peer_setup_events(connection)
  let client = match
    NativeClient::from_connection(
      connection,
      native_test_setup(),
      connect_timeout_ms=Some(1000UL),
      clock=fn() { 0UL },
    ) {
    Ok(client) => client
    Err(error) => fail("native client did not open: \{error.to_repr()}")
  }
  ignore(client.take_notices())
  ignore(client.take_opened_streams())
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  ignore(client.operations().subscribe_track(track).unwrap())
  client.tick()
  let opened = client.take_opened_streams()
  assert_true(opened.length() > 0)
  let (purpose, stream) = opened[0]
  assert_eq(client.stream_purpose(stream), Some(purpose))
  client.close()
}

///|
test "native client stream purpose history is bounded FIFO" {
  let connection = FakeConnection::new()
  native_peer_setup_events(connection)
  let client = match
    NativeClient::from_connection(
      connection,
      native_test_setup(),
      connect_timeout_ms=Some(1000UL),
      clock=fn() { 0UL },
    ) {
    Ok(client) => client
    Err(error) => fail("native client did not open: \{error.to_repr()}")
  }
  ignore(client.take_notices())
  ignore(client.take_opened_streams())
  for index in 0..<1025 {
    client.record_opened(Control, StreamId(10000L + index.to_int64()))
  }
  assert_true(client.stream_purpose(StreamId(10000L)) is None)
  assert_eq(client.stream_purpose(StreamId(10001L)), Some(Control))
  assert_eq(client.stream_purpose(StreamId(11024L)), Some(Control))
  client.close()
}

///|
test "native client retains the session end from ended notices" {
  let connection = FakeConnection::new()
  native_peer_setup_events(connection)
  let client = match
    NativeClient::from_connection(
      connection,
      native_test_setup(),
      connect_timeout_ms=Some(1000UL),
      clock=fn() { 0UL },
    ) {
    Ok(client) => client
    Err(error) => fail("native client did not open: \{error.to_repr()}")
  }
  ignore(client.take_notices())
  assert_true(client.session_end() is None)
  connection.events.push(PeerClosed(3L))
  match client.next_notice(timeout_ms=0) {
    Ok(Value(Lifecycle(SessionEndedNotice(Peer(3UL))))) => ()
    Ok(_) => fail("peer close did not produce the expected notice")
    Err(error) => fail("unexpected error: \{error.to_repr()}")
  }
  assert_eq(client.session_end(), Some(Peer(3UL)))
  client.close()
}

///|
test "native client sync setup_timeout_ms expires separately and closes the connection" {
  let connection = FakeConnection::new()
  connection.events.push(Connected)
  match
    NativeClient::from_connection(
      connection,
      native_test_setup(),
      connect_timeout_ms=Some(1000UL),
      setup_timeout_ms=Some(0UL),
      clock=fn() { 0UL },
    ) {
    Err(Timeout) => ()
    Ok(_) => fail("sync setup timeout was not reported")
    Err(error) => fail("unexpected error: \{error.to_repr()}")
  }
  assert_eq(connection.closed_code, Some(0L))
}

///|
async test "native client connect_async reports ConnectSetup for an invalid endpoint" {
  match NativeClient::connect_async("", 0, native_test_setup()) {
    Err(ConnectSetup(_)) => ()
    Ok(_) => fail("invalid endpoint was accepted")
    Err(error) => fail("unexpected error: \{error.to_repr()}")
  }
}

///|
async test "native client async accepts Connected after the connect deadline" {
  let connection = FakeConnection::new()
  native_peer_setup_events(connection)
  let client = match
    NativeClient::from_connection_async(
      connection,
      native_test_setup(),
      connect_timeout_ms=Some(0UL),
      setup_timeout_ms=Some(1000UL),
      clock=fn() { 0UL },
    ) {
    Ok(client) => client
    Err(error) =>
      fail(
        "Connected after the connect deadline was rejected: \{error.to_repr()}",
      )
  }
  assert_eq(client.version(), Draft22)
  client.close()
  assert_eq(connection.closed_code, Some(0L))
}

///|
async test "native client async connect deadline stops a ready-event stream" {
  let connection = FakeConnection::new()
  for _ in 0..<5 {
    connection.events.push(StreamStarted(StreamId(11), Unidirectional))
  }
  match
    NativeClient::from_connection_async(
      connection,
      native_test_setup(),
      connect_timeout_ms=Some(0UL),
      setup_timeout_ms=Some(1000UL),
      clock=fn() { 0UL },
    ) {
    Err(ConnectTimeout) => ()
    Ok(_) => fail("a ready-event stream passed the connect deadline")
    Err(error) => fail("unexpected error: \{error.to_repr()}")
  }
  assert_eq(connection.events.length(), 4)
  assert_eq(connection.closed_code, Some(0L))
}

///|
test "native client error messages include transport detail" {
  let connection_error : NativeClientError = Connection(TransportError("boom"))
  assert_eq(connection_error.message(), "QUIC connection failed: boom")
  assert_eq(connection_error.to_string(), connection_error.message())
  let setup_error : NativeClientError = ConnectSetup(SendTooLarge(5, 4))
  assert_eq(
    setup_error.message(),
    "could not initialize the QUIC connection: Stream send of 5 bytes exceeds the transport limit of 4 bytes",
  )
  let setup_timeout : NativeClientError = SetupTimeout
  assert_eq(setup_timeout.to_string(), setup_timeout.message())
}

///|
async test "native client async abandon polls use the injected clock" {
  let connection = FakeConnection::new()
  let mut clock_calls = 0
  let result = NativeClient::from_connection_async(
    connection,
    native_test_setup(),
    connect_timeout_ms=Some(0UL),
    setup_timeout_ms=Some(1000UL),
    clock=fn() {
      clock_calls += 1
      clock_calls.to_uint64()
    },
  )
  assert_true(result is Err(ConnectTimeout))
  // One call sets the connect deadline, one observes its expiry, and the two
  // forced close polls sample the same injected clock.
  assert_eq(clock_calls, 4)
}

///|
test "native client close passes the stored clock to close_connection_now" {
  let connection = FakeConnection::new()
  native_peer_setup_events(connection)
  let mut now = 100UL
  let client = match
    NativeClient::from_connection(
      connection,
      native_test_setup(),
      connect_timeout_ms=Some(1000UL),
      clock=fn() { now },
    ) {
    Ok(client) => client
    Err(error) => fail("native client did not open: \{error.to_repr()}")
  }
  now = 4242UL
  client.close()
  assert_eq(connection.closed_code, Some(0L))
  assert_eq(connection.close_clock_calls, 1)
  assert_eq(connection.close_clock_value, Some(4242UL))
}

///|
test "native client sync timeout close samples the injected clock" {
  let connection = FakeConnection::new()
  let mut now = 0UL
  let result = NativeClient::from_connection(
    connection,
    native_test_setup(),
    connect_timeout_ms=Some(1000UL),
    clock=fn() {
      now += 50UL
      now
    },
  )
  assert_true(result is Err(Timeout))
  assert_eq(connection.closed_code, Some(0L))
  assert_eq(connection.close_clock_calls, 1)
  assert_eq(connection.close_clock_value, Some(now))
}
