///|
test "SETUP exchange handles every split and preserves later control bytes" {
  let setup = @protocol.Setup::{
    options: [{ kind: 7, value: Data(b"test-relay"), }],
  }
  let frame = @protocol.encode_setup(setup).unwrap()
  for split = 0; split < frame.length(); split = split + 1 {
    let handshake = ClientHandshake::new(Draft22, { options: [], }).unwrap()
    assert_eq(handshake.version(), Draft22)
    assert_eq(handshake.outbound_setup(), b"\xaf\x00\x00\x00")
    assert_eq(
      handshake.receive(StreamId(42), frame[:split].to_owned()),
      Ok(Pending),
    )
    assert_eq(
      handshake.receive(
        StreamId(42),
        frame[split:].to_owned() + b"\x10\x00\x00",
      ),
      Ok(Ready(setup, b"\x10\x00\x00")),
    )
    assert_eq(handshake.receive(StreamId(42), b""), Err(AlreadyCompleted))
  }
}

///|
test "SETUP accepts a non-minimal type encoding" {
  let handshake = ClientHandshake::new(Draft22, { options: [], }).unwrap()
  assert_eq(
    handshake.receive(StreamId(1), b"\xc0\x2f\x00\x00\x00"),
    Ok(Ready({ options: [], }, b"")),
  )
}

///|
test "peer control stream identity is stable" {
  let handshake = ClientHandshake::new(Draft22, { options: [], }).unwrap()
  assert_eq(handshake.receive(StreamId(1), b"\xaf"), Ok(Pending))
  assert_eq(
    handshake.receive(StreamId(2), b"\x00\x00\x00"),
    Err(DuplicateControlStream),
  )
  assert_eq(handshake.control_closed().close_code(), 3)
}

///|
test "server cannot send client-only URI options" {
  for
    (kind, error) in [
      (1UL, HandshakeError::InvalidServerPath),
      (5UL, InvalidServerAuthority),
    ] {
    let handshake = ClientHandshake::new(Draft22, { options: [], }).unwrap()
    let frame = @protocol.encode_setup({
      options: [{ kind, value: Data(b"unexpected"), }],
    }).unwrap()
    assert_eq(handshake.receive(StreamId(1), frame), Err(error))
  }
  assert_eq(HandshakeError::InvalidServerPath.close_code(), 0x8)
  assert_eq(HandshakeError::InvalidServerAuthority.close_code(), 0x19)
}

///|
test "malformed SETUP and premature control close are reported" {
  let handshake = ClientHandshake::new(Draft22, { options: [], }).unwrap()
  match handshake.receive(StreamId(1), b"\xaf\x00\x00\x01\x01") {
    Err(InvalidSetup(error)) => {
      assert_eq(error.cause(), MalformedOptions)
      assert_eq(error.field(), SetupOptionField)
      assert_eq(error.offset(), 4)
      assert_eq(
        HandshakeError::InvalidSetup(error).message(),
        "SETUP is malformed or cannot be encoded: SETUP options are malformed (field SETUP option at offset 4)",
      )
    }
    _ => fail("expected InvalidSetup(MalformedOptions)")
  }
  assert_eq(handshake.control_closed(), ControlStreamClosed)
}

///|
test "local SETUP is snapshotted before caller mutation" {
  let setup = @protocol.Setup::{ options: [], }
  let handshake = ClientHandshake::new(Draft22, setup).unwrap()
  setup.options.push({ kind: 7, value: Data(b"changed"), })
  assert_eq(handshake.outbound_setup(), b"\xaf\x00\x00\x00")
}

///|
test "handshake enforces its configured control stream buffer limit" {
  let handshake = ClientHandshake::new(
    Draft22,
    { options: [], },
    buffer_limit=3UL,
  ).unwrap()
  assert_eq(handshake.receive(StreamId(1), b"\xaf\x00"), Ok(Pending))
  assert_eq(
    handshake.receive(StreamId(1), b"\x00\x00"),
    Err(BufferLimitExceeded),
  )
  assert_eq(HandshakeError::BufferLimitExceeded.close_code(), 3)

  let zero = ClientHandshake::new(Draft22, { options: [], }, buffer_limit=0UL).unwrap()
  assert_eq(
    zero.receive(StreamId(1), b"\xaf\x00\x00\x00"),
    Err(BufferLimitExceeded),
  )
}

///|
test "maximum SETUP frame preserves bytes beyond the receive buffer limit" {
  let setup = @protocol.Setup::{
    options: [{ kind: 9, value: Data(Bytes::make(65531, 0)), }],
  }
  let frame = @protocol.encode_setup(setup).unwrap()
  let nonminimal = b"\xff\x00\x00\x00\x00\x00\x00\x2f\x00" +
    frame[2:].to_owned()
  assert_eq(nonminimal.length(), 65546)
  let handshake = ClientHandshake::new(Draft22, { options: [], }).unwrap()
  assert_eq(
    handshake.receive(StreamId(1), nonminimal[:100].to_owned()),
    Ok(Pending),
  )
  assert_eq(
    handshake.receive(
      StreamId(1),
      nonminimal[100:].to_owned() + b"next message",
    ),
    Ok(Ready(setup, b"next message")),
  )
}

///|
test "client handshake reports local SETUP encode failures as handshake errors" {
  let invalid_setup = @protocol.Setup::{
    options: [
      { kind: 5, value: Data(b"example.test"), },
      { kind: 1, value: Data(b"/moq"), },
    ],
  }
  match ClientHandshake::new(Draft22, invalid_setup) {
    Err(InvalidSetup(error)) => {
      assert_eq(error.cause(), OptionsOutOfOrder)
      assert_eq(error.field(), SetupField)
      assert_eq(error.offset(), 0)
      assert_eq(
        error.message(),
        "SETUP options are out of order (field SETUP at offset 0)",
      )
      assert_eq(
        HandshakeError::InvalidSetup(error).message(),
        "SETUP is malformed or cannot be encoded: SETUP options are out of order (field SETUP at offset 0)",
      )
    }
    _ => fail("expected InvalidSetup(OptionsOutOfOrder)")
  }
  match Session::new(Client, Draft22, invalid_setup) {
    Err(Handshake(InvalidSetup(error))) => {
      assert_eq(error.cause(), OptionsOutOfOrder)
      assert_eq(error.field(), SetupField)
      assert_eq(error.offset(), 0)
    }
    _ => fail("expected Handshake(InvalidSetup(OptionsOutOfOrder))")
  }
}
