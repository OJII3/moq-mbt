///|
fn test_unsupported_extension_error() -> @protocol.RequestErrorMessage {
  @protocol.RequestErrorMessage::unsupported_extension()
}

///|
fn mandatory_property_bytes() -> Bytes {
  @protocol.encode_vi64(0x4000UL) + @protocol.encode_vi64(1UL)
}

///|
fn optional_property_bytes() -> Bytes {
  @protocol.encode_vi64(0x02UL) + @protocol.encode_vi64(100UL)
}

///|
test "inbound PUBLISH with an unknown mandatory property is rejected with UNSUPPORTED_EXTENSION" {
  let server = server_session_ready()
  ignore(server.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  let actions = server
    .receive(
      StreamData(
        StreamId(40),
        @protocol.encode_publish({
          request_id: 2UL,
          track: client_track(b"video"),
          track_alias: 1UL,
          parameters: [],
          properties: mandatory_property_bytes(),
        }).unwrap(),
      ),
    )
    .unwrap()
  assert_eq(actions, [
    SendFin(
      StreamId(40),
      @protocol.encode_request_error(test_unsupported_extension_error()).unwrap(),
    ),
  ])
  assert_eq(server.take_notices(), [
    Publish(
      PeerPublicationRejectedNotice(
        InboundRequest::new(2UL, 40),
        test_unsupported_extension_error(),
      ),
    ),
  ])
}

///|
test "inbound SUBSCRIBE_OK with an unknown mandatory property cancels the subscription" {
  let client = client_session_ready()
  let track = client_track(b"video")
  let (request_id, _) = client.subscribe_track(track).unwrap()
  ignore(client.receive(StreamOpened(Request(request_id), StreamId(30))))
  let actions = client
    .receive(
      StreamData(
        StreamId(30),
        @protocol.encode_subscribe_ok({
          track_alias: 1UL,
          parameters: [],
          properties: mandatory_property_bytes(),
        }).unwrap(),
      ),
    )
    .unwrap()
  assert_eq(actions, [
    AbortSend(StreamId(30), 1UL),
    StopReceiving(StreamId(30), 1UL),
  ])
  assert_true(client.requests.track_request(request_id).unwrap().is_terminal())
  assert_eq(client.take_notices(), [
    Subscribe(LocalSubscriptionEndedNotice(request_id, StreamId(30), track)),
    Subscribe(
      LocalSubscribeRejectedNotice(
        request_id,
        test_unsupported_extension_error(),
      ),
    ),
  ])
}

///|
test "inbound FETCH_OK with an unknown mandatory track property cancels the fetch" {
  let client = client_session_ready()
  let track = client_track(b"archive")
  let start = @protocol.FetchLocation::{ group: 2UL, object: 1UL, }
  let end = @protocol.FetchLocation::{ group: 3UL, object: 0UL, }
  let (request_id, _) = client.fetch_track(track, start, end, []).unwrap()
  ignore(client.receive(StreamOpened(Request(request_id), StreamId(20))))
  let actions = client
    .receive(
      StreamData(
        StreamId(20),
        @protocol.encode_fetch_ok({
          end_of_track: 0,
          end_location: { group: 3UL, object: 0UL, },
          parameters: [],
          track_properties: mandatory_property_bytes(),
        }).unwrap(),
      ),
    )
    .unwrap()
  assert_eq(actions, [SendFin(StreamId(20), b"")])
  assert_eq(client.take_notices(), [
    Fetch(
      LocalFetchFailedNotice(request_id, test_unsupported_extension_error()),
    ),
  ])
}

///|
test "FETCH_OK unknown mandatory property resets an open fetch data stream with CANCELLED" {
  let client = client_session_ready()
  let track = client_track(b"archive")
  let start = @protocol.FetchLocation::{ group: 2UL, object: 1UL, }
  let end = @protocol.FetchLocation::{ group: 3UL, object: 0UL, }
  let (request_id, _) = client.fetch_track(track, start, end, []).unwrap()
  ignore(client.receive(StreamOpened(Request(request_id), StreamId(20))))
  ignore(client.receive(InboundStreamStarted(StreamId(30), Unidirectional)))
  ignore(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_fetch_header({ request_id: request_id.to_uint64(), }),
      ),
    ),
  )
  ignore(client.take_notices())
  let actions = client
    .receive(
      StreamData(
        StreamId(20),
        @protocol.encode_fetch_ok({
          end_of_track: 0,
          end_location: end,
          parameters: [],
          track_properties: mandatory_property_bytes(),
        }).unwrap(),
      ),
    )
    .unwrap()
  assert_eq(actions, [
    StopReceiving(StreamId(30), 1UL),
    SendFin(StreamId(20), b""),
  ])
  assert_true(
    client.requests.fetch_record(request_id).unwrap().core.state.is_terminal(),
  )
}

///|
test "outbound publish APIs reject unknown mandatory track properties" {
  let session = client_session_ready()
  let track = client_track(b"video")
  assert_eq(
    session.publish_track(
      track,
      TrackAlias(1UL),
      properties=mandatory_property_bytes(),
    ),
    Err(UnknownMandatoryTrackProperty(0x4000UL)),
  )
  assert_eq(
    session.register_published_track(
      track,
      properties=mandatory_property_bytes(),
    ),
    Err(UnknownMandatoryTrackProperty(0x4000UL)),
  )
  assert_true(
    session.publish_track(
      track,
      TrackAlias(1UL),
      properties=optional_property_bytes(),
    )
    is Ok(_),
  )
  assert_true(
    session.register_published_track(
      track,
      properties=optional_property_bytes(),
    )
    is Ok(_),
  )
}
