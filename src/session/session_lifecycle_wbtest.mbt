///|
test "lifecycle moves from handshaking through ready and draining to closed" {
  let session = Session::new(Client, Draft22, { options: [], }).unwrap()
  assert_true(session.lifecycle is Handshaking)
  assert_eq(session.state(), Active)
  assert_eq(session.start(), Ok([OpenStream(Unidirectional, Control)]))
  assert_eq(session.start(), Err(UnexpectedMessage))
  ignore(session.receive(StreamOpened(Control, StreamId(10))))
  ignore(session.receive(InboundStreamStarted(StreamId(11), Unidirectional)))
  ignore(session.receive(StreamData(StreamId(11), b"\xaf\x00\x00\x00")))
  assert_true(session.lifecycle is Ready)
  assert_eq(session.state(), Active)
  ignore(
    session.receive(
      StreamData(
        StreamId(11),
        @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap(),
      ),
    ),
  )
  assert_true(session.lifecycle is DrainingPhase)
  assert_eq(session.state(), Draining)
  ignore(session.close(0UL, b""))
  assert_true(session.lifecycle is ClosedPhase)
  assert_eq(session.state(), Closed)
  assert_true(session.is_closed())
}

///|
test "end_session resets connection-scoped capabilities and clock" {
  let session = Session::new(Client, Draft22, { options: [], }).unwrap()
  session.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  ignore(
    session.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=1200),
    ),
  )
  ignore(session.receive(Clock(42UL)))
  assert_true(session.capabilities.stream_committed_supported)
  assert_true(session.capabilities.abort_after_fin_supported)
  assert_true(session.capabilities.datagram_send_enabled)
  assert_eq(session.capabilities.max_datagram_length, 1200)
  assert_true(session.clock.initialized)
  assert_eq(session.clock.now_ms, 42UL)
  ignore(session.close(0UL, b""))
  assert_false(session.capabilities.stream_committed_supported)
  assert_false(session.capabilities.abort_after_fin_supported)
  assert_false(session.capabilities.datagram_send_enabled)
  assert_eq(session.capabilities.max_datagram_length, 0)
  assert_false(session.clock.initialized)
  assert_eq(session.clock.now_ms, 0UL)
}

///|
test "role is derived from the handshake variant" {
  let client = Session::new(Client, Draft22, { options: [], }).unwrap()
  let server = Session::new(Server, Draft22, { options: [], }).unwrap()
  assert_eq(client.handshake.role(), Client)
  assert_eq(server.handshake.role(), Server)
  assert_eq(client.local_request_id_parity(), 0UL)
  assert_eq(server.local_request_id_parity(), 1UL)
}
