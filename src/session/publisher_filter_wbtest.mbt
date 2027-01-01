///|
fn absolute_group_range(
  start_group : UInt64,
  start_object : UInt64,
  end_group : UInt64,
) -> @protocol.MessageParameter {
  LocationFilter(AbsoluteGroupRange(start_group, start_object, end_group))
}

///|
test "Accepted absolute range constrains publisher Object sends" {
  let publisher = publisher_started()
  let filter = [absolute_group_range(10UL, 2UL, 12UL)]
  ignore(
    publisher
    .receive(StreamData(StreamId(40), request_update_bytes(3UL, filter)))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .accept_subscription_update(
      InboundRequestUpdate::new(1, 3UL, 40),
      update_ok(),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(publisher_open(publisher, 40, 50, publisher_header(10UL, false)))
  assert_eq(
    publisher.send_object(StreamId(50), publisher_frame(0UL, b"outside")),
    Err(SubscriptionNotAccepted),
  )
  assert_true(
    publisher.send_object(StreamId(50), publisher_frame(2UL, b"inside"))
    is Ok(_),
  )
}

///|
test "Accepted absolute range constrains publisher Object Datagrams" {
  let publisher = publisher_started()
  let filter = [absolute_group_range(10UL, 0UL, 12UL)]
  ignore(
    publisher
    .receive(StreamData(StreamId(40), request_update_bytes(3UL, filter)))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .accept_subscription_update(
      InboundRequestUpdate::new(1, 3UL, 40),
      update_ok(),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.send_object_datagram(
      StreamId(40),
      update_datagram(1UL, 0UL, b"outside"),
    ),
    Err(SubscriptionNotAccepted),
  )
  let beyond_range = @protocol.ObjectDatagram::{
    track_alias: 1UL,
    group_id: 13UL,
    object_id: 0UL,
    publisher_priority: None,
    end_of_group: false,
    properties: b"",
    status: Normal,
    payload: b"outside",
  }
  assert_eq(
    publisher.send_object_datagram(StreamId(40), beyond_range),
    Err(SubscriptionNotAccepted),
  )
  let inside = @protocol.ObjectDatagram::{
    track_alias: 1UL,
    group_id: 12UL,
    object_id: 0UL,
    publisher_priority: None,
    end_of_group: false,
    properties: b"",
    status: Normal,
    payload: b"inside",
  }
  assert_true(publisher.send_object_datagram(StreamId(40), inside) is Ok(_))
}

///|
test "Relative filter snapshots only when its filter parameter is updated" {
  let publisher = publisher_started()
  ignore(
    publisher
    .send_object_datagram(StreamId(40), update_datagram(1UL, 5UL, b"seed"))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  let largest_object : Array[@protocol.MessageParameter] = [
    LocationFilter(NextObject),
  ]
  ignore(
    publisher
    .receive(
      StreamData(StreamId(40), request_update_bytes(3UL, largest_object)),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .accept_subscription_update(
      InboundRequestUpdate::new(1, 3UL, 40),
      update_ok(),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.send_object_datagram(
      StreamId(40),
      update_datagram(1UL, 5UL, b"old"),
    ),
    Err(SubscriptionNotAccepted),
  )
  ignore(
    publisher
    .send_object_datagram(
      StreamId(40),
      update_datagram(1UL, 8UL, b"new largest"),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  let priority = [subscriber_priority_parameter(4)]
  ignore(
    publisher
    .receive(StreamData(StreamId(40), request_update_bytes(5UL, priority)))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .accept_subscription_update(
      InboundRequestUpdate::new(1, 5UL, 40),
      update_ok(),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_true(
    publisher.send_object_datagram(
      40,
      update_datagram(1UL, 7UL, b"kept window"),
    )
    is Ok(_),
  )
  ignore(
    publisher
    .receive(
      StreamData(StreamId(40), request_update_bytes(7UL, largest_object)),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .accept_subscription_update(
      InboundRequestUpdate::new(1, 7UL, 40),
      update_ok(),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.send_object_datagram(
      40,
      update_datagram(1UL, 7UL, b"refreshed window"),
    ),
    Err(SubscriptionNotAccepted),
  )
  assert_true(
    publisher.send_object_datagram(
      40,
      update_datagram(1UL, 9UL, b"after snapshot"),
    )
    is Ok(_),
  )
}

///|
test "publisher applies SUBGROUP and OBJECTID Range Filters together" {
  let publisher = filtered_publisher([
    range_filter(0x25, 1, None, [filter_range(5, Some(5))]),
    range_filter(0x26, 1, None, [filter_range(10, Some(20))]),
  ])
  open_filtered_stream(publisher, 50, filter_subgroup_header(5, None, false))
  assert_eq(
    publisher.send_object(StreamId(50), client_object(9, b"low")),
    Err(SubscriptionNotAccepted),
  )
  assert_eq(
    publisher.send_object(StreamId(50), client_object(10, b"ok")),
    Ok([SendChunk(StreamId(50), b"\x0a\x02ok")]),
  )
  assert_eq(
    publisher.send_object(StreamId(50), client_object(21, b"high")),
    Err(SubscriptionNotAccepted),
  )
  let (token, _) = publisher
    .open_object_stream(StreamId(40), filter_subgroup_header(6, None, false))
    .unwrap()
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(51))).unwrap())
  ignore(publisher.take_notices())
  assert_eq(
    publisher.send_object(StreamId(51), client_object(11, b"wrong")),
    Err(SubscriptionNotAccepted),
  )
}

///|
test "publisher applies PRIORITY and OBJECT_PROPERTY Range Filters" {
  let publisher = filtered_publisher([
    range_filter(0x27, 2, None, [filter_range(7, Some(7))]),
    range_filter(0x28, 2, Some(0x02), [filter_range(10, Some(20))]),
  ])
  open_filtered_stream(publisher, 50, filter_subgroup_header(0, Some(7), true))
  assert_eq(
    publisher.send_object(StreamId(50), {
      object_id: 1,
      status: Normal,
      properties: b"\x02\x0f",
      payload: b"ok",
    }),
    Ok([SendChunk(StreamId(50), b"\x01\x02\x02\x0f\x02ok")]),
  )
  assert_eq(
    publisher.send_object(StreamId(50), {
      object_id: 2,
      status: Normal,
      properties: b"\x02\x15",
      payload: b"high",
    }),
    Err(SubscriptionNotAccepted),
  )
  open_filtered_stream(publisher, 51, filter_subgroup_header(0, Some(8), true))
  assert_eq(
    publisher.send_object(StreamId(51), {
      object_id: 3,
      status: Normal,
      properties: b"\x02\x0f",
      payload: b"priority",
    }),
    Err(SubscriptionNotAccepted),
  )
}

///|
test "publisher offers track properties to SUBSCRIBE_TRACKS filters" {
  let publisher = client_session_with_filter_budget()
  let track = client_track(b"filtered")
  ignore(publisher.publish_track(track, TrackAlias(1)).unwrap())
  ignore(publisher.take_notices())
  ignore(publisher.receive(StreamOpened(Request(0), StreamId(20))).unwrap())
  ignore(publisher.take_notices())
  ignore(
    publisher
    .receive(
      StreamData(
        StreamId(20),
        @protocol.encode_request_ok(
          { parameters: [], properties: b"", },
          Publish,
        ).unwrap(),
      ),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .receive(InboundStreamStarted(StreamId(40), Bidirectional))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  let filter = range_filter(0x29, 3, Some(0x0e), [filter_range(100, Some(200))])
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe_tracks({
          request_id: 1,
          track_namespace: { fields: [b"demo"], },
          parameters: [filter],
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    SubscribeTracks(
      PeerSubscribeTracksRequestedNotice(
        InboundRequest::new(1, 40),
        { fields: [b"demo"], },
        [filter],
      ),
    ),
  ])

  ignore(publisher.accept_subscribe_tracks(InboundRequest::new(1, 40)).unwrap())
  ignore(publisher.take_notices())
  let pass = @protocol.encode_vi64(0x0eUL) + @protocol.encode_vi64(150UL)
  assert_eq(
    publisher.subscribe_tracks_allows_track(RequestId(1), pass),
    Ok(true),
  )
  assert_eq(
    publisher.subscribe_tracks_allows_track(
      RequestId(1),
      @protocol.encode_vi64(0x0eUL) + @protocol.encode_vi64(90UL),
    ),
    Ok(false),
  )
  assert_eq(
    publisher.subscribe_tracks_allows_track(RequestId(1), b""),
    Ok(false),
  )
  let duplicate_pass = @protocol.encode_vi64(0x0eUL) +
    @protocol.encode_vi64(90UL) +
    @protocol.encode_vi64(0UL) +
    @protocol.encode_vi64(150UL)
  assert_eq(
    publisher.subscribe_tracks_allows_track(RequestId(1), duplicate_pass),
    Ok(true),
  )
  let blob_only = @protocol.encode_vi64(0x0dUL) +
    @protocol.encode_vi64(1UL) +
    b"x"
  assert_eq(
    publisher.subscribe_tracks_allows_track(RequestId(1), blob_only),
    Ok(false),
  )
  assert_eq(
    publisher.subscribe_tracks_allows_track(RequestId(1), b"\x0e"),
    Ok(false),
  )
}

///|
test "publisher filters Object Datagrams by Range Filters" {
  let publisher = filtered_publisher([
    range_filter(0x26, 1, None, [filter_range(2, Some(2))]),
  ])
  let datagram = @protocol.ObjectDatagram::{
    track_alias: 1,
    group_id: 0,
    object_id: 1,
    publisher_priority: None,
    end_of_group: true,
    properties: b"",
    status: Normal,
    payload: b"skip",
  }
  assert_eq(
    publisher.send_object_datagram(StreamId(40), datagram),
    Err(SubscriptionNotAccepted),
  )
  assert_eq(
    publisher.send_object_datagram(StreamId(40), { ..datagram, object_id: 2, }),
    Ok(
      (
        0UL,
        [
          SendDatagram(
            DatagramToken(0),
            @protocol.encode_object_datagram({ ..datagram, object_id: 2, }).unwrap(),
          ),
        ],
      ),
    ),
  )
  assert_eq(publisher.take_notices(), [
    Datagram(DatagramQueuedNotice(DatagramToken(0))),
  ])
}

///|
test "publisher filters FETCH Objects by Range Filters" {
  let publisher = client_session_with_filter_budget()
  let track = client_track(b"video")
  ignore(publisher.publish_track(track, TrackAlias(1)).unwrap())
  ignore(publisher.take_notices())
  ignore(publisher.receive(StreamOpened(Request(0), StreamId(20))).unwrap())
  ignore(publisher.take_notices())
  ignore(
    publisher
    .receive(
      StreamData(
        StreamId(20),
        @protocol.encode_request_ok(
          { parameters: [], properties: b"", },
          Publish,
        ).unwrap(),
      ),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .receive(InboundStreamStarted(StreamId(60), Bidirectional))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  let filter = range_filter(0x26, 1, None, [filter_range(2, Some(2))])
  let fetch = @protocol.FetchMessage::{
    request_id: 1,
    track,
    parameters: [filter],
  }
  assert_eq(
    publisher.receive(
      StreamData(StreamId(60), @protocol.encode_fetch(fetch).unwrap()),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    Fetch(
      PeerFetchRequestedNotice(
        InboundRequest::new(1, 60),
        track,
        Resolved({ group: 0, object: 0, }, {
          group: 0xffffffffffffffffUL,
          object: 0,
        }),
        [filter],
      ),
    ),
  ])

  ignore(
    publisher
    .accept_fetch(InboundRequest::new(1, 60), {
      end_of_track: 0,
      end_location: { group: 0, object: 10, },
      parameters: [],
      track_properties: b"",
    })
    .unwrap(),
  )
  ignore(publisher.take_notices())
  let token = match
    publisher.receive(StreamOpened(FetchData(RequestId(1)), StreamId(70))) {
    Ok([SendChunk(StreamId(70), _)]) => ()
    _ => fail("expected FETCH_HEADER")
  }
  ignore(token)
  let object = @protocol.FetchObject::{
    group_id: 0,
    subgroup_id: Some(0),
    object_id: 1,
    publisher_priority: 128,
    datagram_forwarding: false,
    properties: b"",
    payload: b"skip",
  }
  assert_eq(publisher.send_fetch_object(RequestId(1), object), Ok([]))
  match publisher.send_fetch_object(RequestId(1), { ..object, object_id: 2, }) {
    Ok([SendChunk(StreamId(70), bytes)]) => assert_true(!bytes.is_empty())
    _ => fail("expected one FETCH Object chunk")
  }
}

///|
test "publisher replaces Range Filters on REQUEST_UPDATE" {
  let publisher = filtered_publisher([
    range_filter(0x26, 1, None, [filter_range(2, Some(2))]),
  ])
  open_filtered_stream(publisher, 50, filter_subgroup_header(0, None, false))
  assert_eq(
    publisher.send_object(StreamId(50), client_object(2, b"initial")),
    Ok([SendChunk(StreamId(50), b"\x02\x07initial")]),
  )
  let update = @protocol.RequestUpdateMessage::{
    request_id: 3,
    parameters: [range_filter(0x26, 1, None, [filter_range(5, Some(5))])],
  }
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_request_update(update, RequestStream).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionUpdateRequestedNotice(
        InboundRequestUpdate::new(1, 3, 40),
        update.parameters,
        update.parameters,
      ),
    ),
  ])

  let ok = @protocol.RequestOkMessage::{ parameters: [], properties: b"", }
  ignore(
    publisher
    .accept_subscription_update(InboundRequestUpdate::new(1, 3, 40), ok)
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.send_object(StreamId(50), client_object(3, b"old")),
    Err(SubscriptionNotAccepted),
  )
  assert_eq(
    publisher.send_object(StreamId(50), client_object(5, b"new")),
    Ok([SendChunk(StreamId(50), b"\x02\x03new")]),
  )
}

///|
test "publisher fan-out skips Datagram recipients whose filters exclude it" {
  let publisher = filtered_publisher([
    range_filter(0x26, 1, None, [filter_range(2, Some(2))]),
  ])
  let track = client_track(b"filtered")
  let datagram = @protocol.ObjectDatagram::{
    track_alias: 1,
    group_id: 0,
    object_id: 3,
    publisher_priority: None,
    end_of_group: true,
    properties: b"",
    status: Normal,
    payload: b"skip",
  }
  let (tokens, actions) = publisher
    .send_object_datagram_for_track(track, datagram)
    .unwrap()
  assert_eq(tokens, [])
  assert_eq(actions, [])
  let (tokens, _) = publisher
    .send_object_datagram_for_track(track, { ..datagram, object_id: 2, })
    .unwrap()
  assert_eq(tokens, [0])
}
