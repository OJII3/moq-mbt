///|
test "ServerHandshake accepts client SETUP with PATH and AUTHORITY" {
  let setup = @protocol.Setup::{
    options: [
      { kind: 1, value: Data(b"/moq?interop=1"), },
      { kind: 5, value: Data(b"example.test:443"), },
      { kind: 7, value: Data(b"client/1"), },
    ],
  }
  let frame = @protocol.encode_setup(setup).unwrap()
  for split = 0; split < Int32::min(frame.length(), 8); split = split + 1 {
    let handshake = ServerHandshake::new(Draft22, { options: [], }).unwrap()
    assert_eq(handshake.version(), Draft22)
    assert_eq(handshake.outbound_setup(), b"\xaf\x00\x00\x00")
    assert_eq(
      handshake.receive(StreamId(3), frame[:split].to_owned()),
      Ok(Pending),
    )
    assert_eq(
      handshake.receive(StreamId(3), frame[split:].to_owned() + b"\x10\x00\x00"),
      Ok(Ready(setup, b"\x10\x00\x00")),
    )
    assert_eq(handshake.receive(StreamId(3), b""), Err(AlreadyCompleted))
  }
}

///|
test "ServerHandshake accepts client URI options without requiring them" {
  let setup = @protocol.Setup::{ options: [], }
  let handshake = ServerHandshake::new(Draft22, setup).unwrap()
  assert_eq(
    handshake.receive(StreamId(1), @protocol.encode_setup(setup).unwrap()),
    Ok(Ready(setup, b"")),
  )

  let empty_uri = @protocol.Setup::{
    options: [
      { kind: 1, value: Data(b""), },
      { kind: 5, value: Data(b"example.test"), },
    ],
  }
  let empty_handshake = ServerHandshake::new(Draft22, { options: [], }).unwrap()
  assert_eq(
    empty_handshake.receive(
      StreamId(1),
      @protocol.encode_setup(empty_uri).unwrap(),
    ),
    Ok(Ready(empty_uri, b"")),
  )
}

///|
test "ServerHandshake rejects malformed client PATH and AUTHORITY" {
  let malformed_path = @protocol.Setup::{
    options: [{ kind: 1, value: Data(b"relative"), }],
  }
  let path_handshake = ServerHandshake::new(Draft22, { options: [], }).unwrap()
  assert_eq(
    path_handshake.receive(
      StreamId(1),
      @protocol.encode_setup(malformed_path).unwrap(),
    ),
    Err(MalformedPath),
  )
  assert_eq(HandshakeError::MalformedPath.close_code(), 0x9)

  let malformed_authority = @protocol.Setup::{
    options: [{ kind: 5, value: Data(b""), }],
  }
  let authority_handshake = ServerHandshake::new(Draft22, { options: [], }).unwrap()
  assert_eq(
    authority_handshake.receive(
      StreamId(1),
      @protocol.encode_setup(malformed_authority).unwrap(),
    ),
    Err(MalformedAuthority),
  )
  assert_eq(HandshakeError::MalformedAuthority.close_code(), 0x1a)
}

///|
test "ServerHandshake rejects local server PATH and AUTHORITY options" {
  match
    ServerHandshake::new(Draft22, {
      options: [{ kind: 1, value: Data(b"/moq"), }],
    }) {
    Err(InvalidServerPath) => ()
    _ => fail("expected InvalidServerPath")
  }
  match
    ServerHandshake::new(Draft22, {
      options: [{ kind: 5, value: Data(b"example.test"), }],
    }) {
    Err(InvalidServerAuthority) => ()
    _ => fail("expected InvalidServerAuthority")
  }
  match
    Session::new(Server, Draft22, {
      options: [{ kind: 1, value: Data(b"/moq"), }],
    }) {
    Err(Handshake(InvalidServerPath)) => ()
    _ => fail("expected Handshake(InvalidServerPath)")
  }
  match
    Session::new(Server, Draft22, {
      options: [{ kind: 5, value: Data(b"example.test"), }],
    }) {
    Err(Handshake(InvalidServerAuthority)) => ()
    _ => fail("expected Handshake(InvalidServerAuthority)")
  }
}

///|
test "server handshake reports local SETUP encode failures with field detail" {
  match
    ServerHandshake::new(Draft22, {
      options: [
        { kind: 7, value: Data(b"impl/1"), },
        { kind: 4, value: Integer(1), },
      ],
    }) {
    Err(InvalidSetup(error)) => {
      assert_eq(error.cause(), OptionsOutOfOrder)
      assert_eq(error.field(), SetupField)
      assert_eq(error.offset(), 0)
      assert_eq(
        HandshakeError::InvalidSetup(error).message(),
        "SETUP is malformed or cannot be encoded: SETUP options are out of order (field SETUP at offset 0)",
      )
    }
    _ => fail("expected InvalidSetup(OptionsOutOfOrder)")
  }
}

///|
test "ServerHandshake enforces control stream identity and buffer limits" {
  let handshake = ServerHandshake::new(Draft22, { options: [], }).unwrap()
  assert_eq(handshake.receive(StreamId(1), b"\xaf"), Ok(Pending))
  assert_eq(
    handshake.receive(StreamId(2), b"\x00\x00\x00"),
    Err(DuplicateControlStream),
  )
  assert_eq(handshake.control_closed().close_code(), 3)

  let limited = ServerHandshake::new(
    Draft22,
    { options: [], },
    buffer_limit=3UL,
  ).unwrap()
  assert_eq(limited.receive(StreamId(1), b"\xaf\x00"), Ok(Pending))
  assert_eq(limited.receive(StreamId(1), b"\x00\x00"), Err(BufferLimitExceeded))
  let zero = ServerHandshake::new(Draft22, { options: [], }, buffer_limit=0UL).unwrap()
  assert_eq(
    zero.receive(StreamId(1), b"\xaf\x00\x00\x00"),
    Err(BufferLimitExceeded),
  )
}
