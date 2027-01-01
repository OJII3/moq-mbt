///|
fn group_order_property(value : UInt64) -> Bytes {
  @protocol.encode_vi64(@protocol.track_property_default_publisher_group_order) +
  @protocol.encode_vi64(value)
}

///|
fn group_order_invalid_wire(encoded : Bytes) -> Bytes {
  let array = encoded.to_array()
  array[array.length() - 1] = b'\x03'
  Bytes::from_array(array)
}

///|
test "SUBSCRIBE_OK DEFAULT_PUBLISHER_GROUP_ORDER sets the subscription order" {
  let client = client_session_ready()
  let track = client_track(b"video")
  let (request_id, _) = client.subscribe_track(track).unwrap()
  ignore(client.receive(StreamOpened(Request(request_id), StreamId(30))))
  ignore(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_subscribe_ok({
          track_alias: 1UL,
          parameters: [],
          properties: group_order_property(2UL),
        }).unwrap(),
      ),
    ),
  )
  let request = client.requests.track_request(request_id).unwrap()
  assert_eq(request.group_order, Descending)

  let explicit = client_session_ready()
  let (explicit_id, _) = explicit
    .subscribe_track(track, parameters=[GroupOrder(Ascending)])
    .unwrap()
  ignore(explicit.receive(StreamOpened(Request(explicit_id), StreamId(30))))
  ignore(
    explicit.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_subscribe_ok({
          track_alias: 1UL,
          parameters: [],
          properties: group_order_property(2UL),
        }).unwrap(),
      ),
    ),
  )
  assert_eq(
    explicit.requests.track_request(explicit_id).unwrap().group_order,
    Ascending,
  )
}

///|
test "inbound PUBLISH DEFAULT_PUBLISHER_GROUP_ORDER sets the request order" {
  let client = server_session_ready()
  let track = client_track(b"video")
  ignore(client.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  ignore(
    client.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_publish({
          request_id: 2UL,
          track,
          track_alias: 1UL,
          parameters: [],
          properties: group_order_property(2UL),
        }).unwrap(),
      ),
    ),
  )
  let request = client.requests.track_request(RequestId(2UL)).unwrap()
  assert_eq(request.group_order, Descending)
}

///|
test "invalid DEFAULT_PUBLISHER_GROUP_ORDER closes the session with PROTOCOL_VIOLATION" {
  let client = client_session_ready()
  let track = client_track(b"video")
  let (request_id, _) = client.subscribe_track(track).unwrap()
  ignore(client.receive(StreamOpened(Request(request_id), StreamId(30))))
  let subscribe_ok = @protocol.encode_subscribe_ok({
    track_alias: 1UL,
    parameters: [],
    properties: group_order_property(1UL),
  }).unwrap()
  assert_eq(
    client.receive(
      StreamData(StreamId(30), group_order_invalid_wire(subscribe_ok)),
    ),
    Ok([CloseConnection(3UL, b"")]),
  )

  let server = server_session_ready()
  ignore(server.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  let publish = @protocol.encode_publish({
    request_id: 2UL,
    track,
    track_alias: 1UL,
    parameters: [],
    properties: group_order_property(1UL),
  }).unwrap()
  assert_eq(
    server.receive(StreamData(StreamId(40), group_order_invalid_wire(publish))),
    Ok([CloseConnection(3UL, b"")]),
  )

  let fetcher = client_session_ready()
  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let end = @protocol.FetchLocation::{ group: 1UL, object: 0UL, }
  let (fetch_id, _) = fetcher.fetch_track(track, start, end, []).unwrap()
  ignore(fetcher.receive(StreamOpened(Request(fetch_id), StreamId(20))))
  let fetch_ok = @protocol.encode_fetch_ok({
    end_of_track: 0,
    end_location: end,
    parameters: [],
    track_properties: group_order_property(1UL),
  }).unwrap()
  assert_eq(
    fetcher.receive(
      StreamData(StreamId(20), group_order_invalid_wire(fetch_ok)),
    ),
    Ok([CloseConnection(3UL, b"")]),
  )
}

///|
test "local publish APIs reject invalid DEFAULT_PUBLISHER_GROUP_ORDER" {
  let session = client_session_ready()
  let track = client_track(b"video")
  let invalid = group_order_property(3UL)
  assert_eq(
    session.publish_track(track, TrackAlias(1UL), properties=invalid),
    Err(InvalidTrackProperties),
  )
  assert_eq(
    session.register_published_track(track, properties=invalid),
    Err(InvalidTrackProperties),
  )
}

///|
test "FETCH defaults to Ascending even when track properties prefer Descending" {
  let client = client_session_ready()
  let track = client_track(b"video")
  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let end = @protocol.FetchLocation::{ group: 1UL, object: 0UL, }
  let (request_id, _) = client.fetch_track(track, start, end, []).unwrap()
  ignore(client.receive(StreamOpened(Request(request_id), StreamId(20))))
  ignore(
    client.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_fetch_ok({
          end_of_track: 0,
          end_location: end,
          parameters: [],
          track_properties: group_order_property(2UL),
        }).unwrap(),
      ),
    ),
  )
  let fetch = client.requests.fetch_record(request_id).unwrap()
  assert_eq(client.fetch_group_order(fetch), Ascending)

  let explicit = client_session_ready()
  let (explicit_id, _) = explicit
    .fetch_track(track, start, end, [GroupOrder(Descending)])
    .unwrap()
  ignore(explicit.receive(StreamOpened(Request(explicit_id), StreamId(20))))
  ignore(
    explicit.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_fetch_ok({
          end_of_track: 0,
          end_location: end,
          parameters: [],
          track_properties: b"",
        }).unwrap(),
      ),
    ),
  )
  assert_eq(
    explicit.fetch_group_order(
      explicit.requests.fetch_record(explicit_id).unwrap(),
    ),
    Descending,
  )
}

///|
test "peer SUBSCRIBE with FILL inherits the published track group order" {
  let publisher = client_session_ready()
  ignore(
    publisher
    .publish_track(
      publisher_track(),
      TrackAlias(1UL),
      properties=group_order_property(2UL),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(publisher.receive(StreamOpened(Request(0), StreamId(20))).unwrap())
  ignore(publisher.take_notices())
  ignore(publisher.receive(StreamData(StreamId(20), b"\x07\x00\x01\x00")))
  ignore(publisher.take_notices())
  ignore(
    publisher.set_largest_published_location(RequestId(0UL), 1UL, 0UL).unwrap(),
  )
  let actions = accept_peer_filter_subscription(publisher, 3UL, 42, [
    FillParameters([LocationFilter(AbsoluteStart(0UL, 0UL))]),
  ])
  assert_true(
    actions.contains(OpenStream(Unidirectional, FetchData(RequestId(3UL)))),
  )
  ignore(
    publisher
    .receive(StreamOpened(FetchData(RequestId(3UL)), StreamId(60)))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  // Descending order: group 1 then group 0 is valid; ascending would reject
  // the second object.
  assert_true(
    publisher.send_fetch_object(RequestId(3UL), fill_fetch_object(1UL)) is Ok(_),
  )
  assert_true(
    publisher.send_fetch_object(RequestId(3UL), fill_fetch_object(0UL)) is Ok(_),
  )
}
