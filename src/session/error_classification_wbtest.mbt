///|
test "unknown control message preserves the codec error detail" {
  let session = budget_wbtest_ready(64UL * 1024UL * 1024UL)
  let error : SessionError = match
    session.decode_control_messages(b"\x7f\x00\x00") {
    Ok(_) => fail("expected a decode error")
    Err(error) => error
  }
  assert_eq(
    error,
    Decode(
      @protocol.DecodeError::new(
        UnsupportedControlMessage(0x7f),
        ControlMessageField,
        3,
      ),
    ),
  )
  assert_eq(error.disposition(), ConnectionClose(3UL))
}

///|
test "unknown control message on the control stream closes the session" {
  let session = budget_wbtest_ready(64UL * 1024UL * 1024UL)
  assert_eq(
    session.receive(StreamData(StreamId(11), b"\x7f\x00\x00")),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_eq(session.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(3UL, b""))),
  ])
}

///|
test "unknown request-stream message preserves the codec error detail" {
  let session = budget_wbtest_ready(64UL * 1024UL * 1024UL)
  assert_eq(
    session.receive(InboundStreamStarted(StreamId(40), Bidirectional)),
    Ok([]),
  )
  let error : SessionError = match
    session.receive_peer_request(StreamId(40), b"\x7f\x00\x00") {
    Ok(_) => fail("expected a decode error")
    Err(error) => error
  }
  assert_eq(
    error,
    Decode(
      @protocol.DecodeError::new(
        UnsupportedControlMessage(0x7f),
        ControlMessageField,
        3,
      ),
    ),
  )
  assert_eq(session.state(), Active)
}
