///|
test "begin_inbound_request leaves peer request unmapped on Err" {
  let session = Session::new(Server, Draft22, { options: [], }).unwrap()
  let result = session.begin_inbound_request(
    StreamId(40),
    0UL,
    [],
    false,
    false,
    fn(_token, _error) { () },
    fn(_parameters) { Fail(UnexpectedMessage) },
  )
  match result {
    Err(UnexpectedMessage) => ()
    _ => fail("expected UnexpectedMessage")
  }
  assert_true(session.requests.peer_request_ids.get(RequestId(0UL)) is None)
  let rejected = session.begin_inbound_request(
    StreamId(42),
    2UL,
    [],
    false,
    false,
    fn(_token, _error) { () },
    fn(_parameters) { Reject(@protocol.RequestErrorMessage::does_not_exist()) },
  )
  assert_true(rejected is Ok(_))
  assert_eq(
    session.requests.peer_request_ids.get(RequestId(2UL)),
    Some(StreamId(42)),
  )
}

///|
test "inbound PUBLISH AliasInUse leaves peer request unmapped" {
  let session = Session::new(Server, Draft22, { options: [], }).unwrap()
  session.requests.register_track_alias(RequestId(9UL), TrackAlias(1UL))
  let message = @protocol.PublishMessage::{
    request_id: 4UL,
    track: { namespace_fields: [b"demo"], name: b"video", },
    track_alias: 1UL,
    parameters: [],
    properties: b"",
  }
  assert_eq(
    session.receive_peer_publication(StreamId(40), message),
    Err(AliasInUse),
  )
  assert_true(session.requests.peer_request_ids.get(RequestId(4UL)) is None)
  assert_true(session.requests.track_request(RequestId(4UL)) is None)
}
