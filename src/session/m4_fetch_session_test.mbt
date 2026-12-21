///|
test "GROUP_ORDER Byte values are accepted for FETCH" {
  let ascending : Array[@protocol.MessageParameter] = [
    { kind: 0x22UL, value: Byte(1), },
  ]
  let descending : Array[@protocol.MessageParameter] = [
    { kind: 0x22UL, value: Byte(2), },
  ]
  let track = client_track(b"archive")
  let client = client_session_ready()
  assert_true(
    client.fetch_track(
      track,
      { group: 0UL, object: 0UL, },
      { group: 1UL, object: 0UL, },
      descending,
    )
    is Ok(_),
  )
  assert_true(
    client.fetch_track(
      track,
      { group: 0UL, object: 0UL, },
      { group: 1UL, object: 0UL, },
      ascending,
    )
    is Ok(_),
  )
}

///|
test "peer FETCH GROUP_ORDER Byte selects descending object order" {
  let server = client_session_ready()
  let track = client_track(b"archive")
  let request_id = 1UL
  let start = @protocol.FetchLocation::{ group: 1UL, object: 0UL, }
  let end = @protocol.FetchLocation::{ group: 3UL, object: 0UL, }
  let fetch = @protocol.FetchMessage::{
    request_id,
    track,
    parameters: [
      {
        kind: 0x21UL,
        value: LocationFilter(
          AbsoluteGroupRange(start.group, start.object, end.group),
        ),
      },
      { kind: 0x22UL, value: Byte(2), },
    ],
  }
  ignore(server.receive(InboundStreamStarted(StreamId(20), Bidirectional)))
  ignore(server.take_notices())
  assert_true(
    server.receive(
      StreamData(StreamId(20), @protocol.encode_fetch(fetch).unwrap()),
    )
    is Ok(_),
  )

  let client = client_session_ready()
  let (local_id, _) = client
    .fetch_track(track, start, end, [{ kind: 0x22UL, value: Byte(2), }])
    .unwrap()
  ignore(client.receive(StreamOpened(Request(local_id), StreamId(22))))
  ignore(client.take_notices())
  let response = @protocol.FetchOkMessage::{
    end_of_track: 0,
    end_location: end,
    parameters: [],
    track_properties: b"",
  }
  ignore(
    client.receive(
      StreamData(StreamId(22), @protocol.encode_fetch_ok(response).unwrap()),
    ),
  )
  ignore(client.take_notices())
  let object = @protocol.FetchObject::{
    group_id: 2UL,
    subgroup_id: Some(0UL),
    object_id: 0UL,
    publisher_priority: 0,
    datagram_forwarding: false,
    properties: b"",
    payload: b"payload",
  }
  let peer_response = @protocol.FetchOkMessage::{
    end_of_track: 0,
    end_location: end,
    parameters: [],
    track_properties: b"",
  }
  assert_true(
    server.accept_fetch(
      @session.InboundRequest::new(request_id, 20),
      peer_response,
    )
    is Ok(_),
  )
  assert_true(
    server.receive(StreamOpened(FetchData(request_id), StreamId(32))) is Ok(_),
  )
  assert_true(server.send_fetch_object(request_id, object) is Ok(_))
  assert_true(
    server.send_fetch_object(request_id, { ..object, group_id: 1UL, }) is Ok(_),
  )

  let encoder = @protocol.FetchDataEncoder::new(Descending)
  let data = @protocol.encode_fetch_header({ request_id: local_id.to_uint64(), }) +
    encoder.encode(FetchDataObject(object)).unwrap() +
    encoder.encode(FetchDataObject({ ..object, group_id: 1UL, })).unwrap()
  ignore(client.receive(InboundStreamStarted(StreamId(30), Unidirectional)))
  ignore(client.take_notices())
  assert_eq(client.receive(StreamData(StreamId(30), data)), Ok([]))
  assert_eq(client.take_notices(), [
    Fetch(FetchObjectReceivedNotice(local_id, object)),
    Fetch(FetchObjectReceivedNotice(local_id, { ..object, group_id: 1UL, })),
  ])
}

///|
test "FETCH data stream FIN prevents another stream for the same request" {
  let client = client_session_ready()
  let track = client_track(b"archive")
  let (request_id, _) = client
    .fetch_track(
      track,
      { group: 0UL, object: 0UL, },
      { group: 1UL, object: 0UL, },
      [],
    )
    .unwrap()
  ignore(client.receive(StreamOpened(Request(request_id), StreamId(20))))
  ignore(client.take_notices())
  ignore(client.receive(InboundStreamStarted(StreamId(30), Unidirectional)))
  ignore(client.take_notices())
  let header = @protocol.encode_fetch_header({
    request_id: request_id.to_uint64(),
  })
  assert_eq(client.receive(StreamData(StreamId(30), header)), Ok([]))
  assert_eq(client.receive(InboundStreamFinished(StreamId(30))), Ok([]))

  ignore(client.receive(InboundStreamStarted(StreamId(32), Unidirectional)))
  ignore(client.take_notices())
  ignore(client.receive(StreamData(StreamId(32), header)))
  ignore(client.take_notices())
  assert_eq(client.state(), Closed)
}
