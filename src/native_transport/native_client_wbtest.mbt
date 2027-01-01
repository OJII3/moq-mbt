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
) {
  self.closed_code = Some(code)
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
      handshake_timeout_ms=1000UL,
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
test "native client rejects an unsupported negotiated ALPN" {
  let connection = FakeConnection::new()
  connection.negotiated_alpn = Some(b"moqt-21")
  native_peer_setup_events(connection)
  let result = NativeClient::from_connection(
    connection,
    native_test_setup(),
    handshake_timeout_ms=1000UL,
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
      handshake_timeout_ms=1000UL,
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
    handshake_timeout_ms=1000UL,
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
    handshake_timeout_ms=1000UL,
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
    handshake_timeout_ms=1000UL,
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
    handshake_timeout_ms=1000UL,
    clock=fn() { 0UL },
  )
  match result {
    Err(Connection(_)) => ()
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
      handshake_timeout_ms=1000UL,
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
      handshake_timeout_ms=1000UL,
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
      handshake_timeout_ms=1000UL,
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
      handshake_timeout_ms=1000UL,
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
      handshake_timeout_ms=1000UL,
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
      handshake_timeout_ms=1000UL,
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
