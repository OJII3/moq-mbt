///|
fn ip_delta(delta : UInt64, value : UInt64) -> Bytes {
  @protocol.encode_vi64(delta) + @protocol.encode_vi64(value)
}

///|
fn ip_subscribe_ok_payload(track_alias : UInt64, properties : Bytes) -> Bytes {
  @protocol.encode_vi64(track_alias) + @protocol.encode_vi64(0UL) + properties
}

///|
test "SUBSCRIBE_OK immutable track properties are honored" {
  let client = client_session_ready()
  let track = client_track(b"video")
  let (request_id, _) = client.subscribe_track(track).unwrap()
  ignore(client.take_notices())
  ignore(client.receive(StreamOpened(Request(request_id), StreamId(30))))
  ignore(client.take_notices())
  let nested = @protocol.encode_vi64(0x02UL) +
    @protocol.encode_vi64(500UL) +
    ip_delta(4UL, 600UL) +
    ip_delta(8UL, 64UL) +
    ip_delta(0x14UL, 2UL) +
    ip_delta(0x0eUL, 1UL)
  ignore(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_subscribe_ok({
          track_alias: 1UL,
          parameters: [],
          properties: mt_immutable(nested),
        }).unwrap(),
      ),
    ),
  )
  assert_eq(client.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(request_id, 1UL)),
  ])
  let request = client.requests.track_request(request_id).unwrap()
  assert_eq(request.object_timeout, 500UL)
  assert_eq(request.subgroup_timeout, 600UL)
  assert_eq(request.group_order, Descending)
  assert_eq(request.dynamic_groups, true)
}

///|
test "property filters match values inside immutable properties" {
  let properties = mt_immutable(mt_varint_property(0x02UL, 5UL))
  let matching : FixedArray[@protocol.FilterSpan] = [
    { start: 5UL, end: Some(5UL), },
  ]
  let other : FixedArray[@protocol.FilterSpan] = [
    { start: 6UL, end: Some(6UL), },
  ]
  assert_true(
    @protocol.property_varint_values_match(properties, 0x02UL, matching),
  )
  assert_false(
    @protocol.property_varint_values_match(properties, 0x02UL, other),
  )
}

///|
test "malformed immutable properties in SUBSCRIBE_OK cancel the subscription" {
  let client = subscriber_pending()
  let actions = client
    .receive(
      StreamData(
        StreamId(30),
        mt_control_frame(
          0x04UL,
          ip_subscribe_ok_payload(1UL, mt_nested_immutable()),
        ),
      ),
    )
    .unwrap()
  assert_eq(actions, [
    AbortSend(StreamId(30), 18UL),
    StopReceiving(StreamId(30), 18UL),
  ])
  assert_eq(client.state(), Active)
  assert_eq(client.take_notices(), [
    Track(
      MalformedSubscriptionTrackNotice(
        0,
        subscriber_track(),
        InvalidImmutableProperties,
      ),
    ),
    Subscribe(LocalSubscriptionEndedNotice(0, 30, subscriber_track())),
  ])
}

///|
test "mandatory track property inside immutable track properties is rejected" {
  let server = server_session_ready()
  ignore(server.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  ignore(server.take_notices())
  let actions = server
    .receive(
      StreamData(
        StreamId(40),
        @protocol.encode_publish({
          request_id: 2UL,
          track: client_track(b"video"),
          track_alias: 1UL,
          parameters: [],
          properties: mt_immutable(mt_varint_property(0x4000UL, 1UL)),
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

  let client = subscriber_pending()
  let cancel_actions = client
    .receive(
      StreamData(
        StreamId(30),
        @protocol.encode_subscribe_ok({
          track_alias: 1UL,
          parameters: [],
          properties: mt_immutable(mt_varint_property(0x4000UL, 1UL)),
        }).unwrap(),
      ),
    )
    .unwrap()
  assert_eq(cancel_actions, [
    AbortSend(StreamId(30), 1UL),
    StopReceiving(StreamId(30), 1UL),
  ])
  assert_eq(client.take_notices(), [
    Subscribe(LocalSubscriptionEndedNotice(0, 30, subscriber_track())),
    Subscribe(
      LocalSubscribeRejectedNotice(0, test_unsupported_extension_error()),
    ),
  ])
}

///|
test "local publish APIs reject malformed immutable and gap properties" {
  let session = client_session_ready()
  let track = client_track(b"video")
  let invalid : Array[Bytes] = [
    mt_nested_immutable(),
    mt_duplicate_immutable(),
    mt_varint_property(0x3cUL, 1UL),
    mt_immutable(mt_varint_property(0x3eUL, 1UL)),
  ]
  for properties in invalid {
    assert_eq(
      session.publish_track(track, TrackAlias(1UL), properties~),
      Err(InvalidTrackProperties),
    )
    assert_eq(
      session.register_published_track(track, properties~),
      Err(InvalidTrackProperties),
    )
  }
  let valid = mt_immutable(mt_varint_property(0x02UL, 500UL))
  assert_true(
    session.publish_track(track, TrackAlias(1UL), properties=valid) is Ok(_),
  )
  assert_true(
    session.register_published_track(track, properties=valid) is Ok(_),
  )
}
