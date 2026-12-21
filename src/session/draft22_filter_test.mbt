///|
fn client_session_with_filter_budget(
  local_ranges~ : UInt64 = 64UL,
  peer_ranges~ : UInt64 = 64UL,
) -> @session.Session raise {
  let session = @session.Session::new(Draft22, {
    options: [{ kind: 0x06, value: Integer(local_ranges), }],
  }).unwrap()
  session.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  ignore(
    session.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
  )
  ignore(session.take_notices())
  ignore(session.start())
  ignore(session.take_notices())
  ignore(session.receive(StreamOpened(Control, StreamId(10))))
  ignore(session.take_notices())
  ignore(session.receive(InboundStreamStarted(StreamId(11), Unidirectional)))
  ignore(session.take_notices())
  let peer_setup = @protocol.encode_setup({
    options: [{ kind: 0x06, value: Integer(peer_ranges), }],
  }).unwrap()
  ignore(session.receive(StreamData(StreamId(11), peer_setup)))
  ignore(session.take_notices())
  ignore(session.receive(SendCompleted(StreamId(10), Sent)))
  ignore(session.take_notices())
  assert_eq(session.state(), Active)
  session
}

///|
fn filter_range(start : UInt64, end : UInt64?) -> @protocol.PropertyRange {
  { start, end, }
}

///|
fn range_filter(
  kind : UInt64,
  set_id : Byte,
  property_type : UInt64?,
  ranges : Array[@protocol.PropertyRange],
) -> @protocol.MessageParameter {
  {
    kind,
    value: RangeFilter({ set_id: Some(set_id), property_type, ranges, }),
  }
}

///|
fn filtered_publisher(
  parameters : Array[@protocol.MessageParameter],
) -> @session.Session raise {
  let publisher = client_session_with_filter_budget()
  let track = client_track(b"filtered")
  ignore(publisher.publish_track(track, TrackAlias(1)).unwrap())
  ignore(publisher.take_notices())
  ignore(publisher.receive(StreamOpened(Request(0), StreamId(20))).unwrap())
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_request_ok({ parameters: [], properties: b"", }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    Publish(LocalPublishAcceptedNotice(0, track, 1)),
  ])

  ignore(
    publisher
    .receive(InboundStreamStarted(StreamId(40), Bidirectional))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe({ request_id: 1, track, parameters, }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionRequestedNotice(
        @session.InboundRequest::new(1, 40),
        track,
      ),
    ),
  ])

  ignore(
    publisher.accept_subscription(@session.InboundRequest::new(1, 40)).unwrap(),
  )
  ignore(publisher.take_notices())
  publisher
}

///|
fn filter_subgroup_header(
  subgroup_id : UInt64,
  priority : Byte?,
  has_properties : Bool,
) -> @protocol.SubgroupHeader {
  {
    track_alias: 1,
    group_id: 0,
    subgroup_id_mode: Explicit(subgroup_id),
    publisher_priority: priority,
    end_of_group: true,
    first_object: true,
    has_properties,
  }
}

///|
fn open_filtered_stream(
  publisher : @session.Session,
  stream : Int64,
  header : @protocol.SubgroupHeader,
) -> Unit raise {
  let token = match
    publisher.open_object_stream(StreamId(40), header).unwrap() {
    [OpenStream(Unidirectional, Object(token))] => token
    _ => fail("expected object stream request")
  }
  ignore(
    publisher.receive(StreamOpened(Object(token), StreamId(stream))).unwrap(),
  )
  ignore(publisher.take_notices())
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
  let wrong_subgroup = publisher
    .open_object_stream(StreamId(40), filter_subgroup_header(6, None, false))
    .unwrap()
  let token = match wrong_subgroup {
    [OpenStream(Unidirectional, Object(token))] => token
    _ => fail("expected object stream request")
  }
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
test "object property filters match duplicate varints and reject malformed properties" {
  let publisher = filtered_publisher([
    range_filter(0x28, 2, Some(0x02), [filter_range(10, Some(20))]),
  ])
  open_filtered_stream(publisher, 50, filter_subgroup_header(0, Some(7), true))
  let duplicate_properties = @protocol.encode_vi64(0x02UL) +
    @protocol.encode_vi64(5UL) +
    @protocol.encode_vi64(0UL) +
    @protocol.encode_vi64(15UL)
  assert_true(
    publisher.send_object(StreamId(50), {
      object_id: 1,
      status: Normal,
      properties: duplicate_properties,
      payload: b"ok",
    })
    is Ok([SendChunk(StreamId(50), _)]),
  )
  let blob_properties = @protocol.encode_vi64(0x03UL) +
    @protocol.encode_vi64(1UL) +
    b"x"
  assert_eq(
    publisher.send_object(StreamId(50), {
      object_id: 2,
      status: Normal,
      properties: blob_properties,
      payload: b"blob",
    }),
    Err(SubscriptionNotAccepted),
  )
  assert_eq(
    publisher.send_object(StreamId(50), {
      object_id: 3,
      status: Normal,
      properties: b"\x02",
      payload: b"malformed",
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
        @protocol.encode_request_ok({ parameters: [], properties: b"", }).unwrap(),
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
        @session.InboundRequest::new(1, 40),
        { fields: [b"demo"], },
        [filter],
      ),
    ),
  ])

  ignore(
    publisher
    .accept_subscribe_tracks(@session.InboundRequest::new(1, 40))
    .unwrap(),
  )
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
test "publisher rejects invalid Range Filters with INVALID_FILTER" {
  let publisher = client_session_with_filter_budget(local_ranges=2UL)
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
        @protocol.encode_request_ok({ parameters: [], properties: b"", }).unwrap(),
      ),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  let duplicate = [
    range_filter(0x26, 1, None, [filter_range(1, Some(2))]),
    range_filter(0x26, 1, None, [filter_range(3, Some(4))]),
  ]
  ignore(
    publisher
    .receive(InboundStreamStarted(StreamId(40), Bidirectional))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  let actions = publisher
    .receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe({
          request_id: 1,
          track,
          parameters: duplicate,
        }).unwrap(),
      ),
    )
    .unwrap()
  assert_eq(actions.length(), 1)
  match actions[0] {
    SendFin(StreamId(_), bytes) =>
      match @protocol.decode_control(bytes) {
        Complete(RequestError(error), _) => assert_eq(error.code, 0x36UL)
        _ => fail("expected REQUEST_ERROR")
      }
    _ => fail("expected REQUEST_ERROR and FIN")
  }
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionRejectedNotice(@session.InboundRequest::new(1, 40)),
    ),
  ])
  let too_many = [
    range_filter(0x26, 1, None, [
      filter_range(1, Some(2)),
      filter_range(3, Some(4)),
      filter_range(5, Some(6)),
    ]),
  ]
  ignore(
    publisher
    .receive(InboundStreamStarted(StreamId(42), Bidirectional))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  let rejected = publisher
    .receive(
      StreamData(
        StreamId(42),
        @protocol.encode_subscribe({
          request_id: 3,
          track,
          parameters: too_many,
        }).unwrap(),
      ),
    )
    .unwrap()
  assert_eq(rejected.length(), 1)
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionRejectedNotice(@session.InboundRequest::new(3, 42)),
    ),
  ])
}

///|
test "local subscriptions reject filters the peer did not budget" {
  let client = client_session_with_filter_budget(peer_ranges=0UL)
  let filter = range_filter(0x26, 1, None, [filter_range(1, Some(2))])
  assert_eq(
    client.subscribe_track(client_track(b"video"), parameters=[filter]),
    Err(InvalidFilter),
  )
  let fetch = client.fetch_track(
    client_track(b"video"),
    { group: 0, object: 0, },
    { group: 1, object: 0, },
    [filter],
  )
  assert_eq(fetch, Err(InvalidFilter))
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
        @protocol.encode_request_ok({ parameters: [], properties: b"", }).unwrap(),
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
        @session.InboundRequest::new(1, 60),
        track,
        { group: 0, object: 0, },
        { group: 0xffffffffffffffffUL, object: 0, },
        [filter],
      ),
    ),
  ])

  ignore(
    publisher
    .accept_fetch(@session.InboundRequest::new(1, 60), {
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
      StreamData(StreamId(40), @protocol.encode_request_update(update).unwrap()),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionUpdateRequestedNotice(
        @session.InboundRequestUpdate::new(1, 3, 40),
        update.parameters,
        update.parameters,
      ),
    ),
  ])

  let ok = @protocol.RequestOkMessage::{ parameters: [], properties: b"", }
  ignore(
    publisher
    .accept_subscription_update(
      @session.InboundRequestUpdate::new(1, 3, 40),
      ok,
    )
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

///|
test "Range Filter SetIDs are OR'd" {
  let publisher = filtered_publisher([
    range_filter(0x26, 1, None, [filter_range(1, Some(1))]),
    range_filter(0x26, 2, None, [filter_range(3, Some(3))]),
  ])
  open_filtered_stream(publisher, 50, filter_subgroup_header(0, None, false))
  assert_eq(
    publisher.send_object(StreamId(50), client_object(1, b"a")),
    Ok([SendChunk(StreamId(50), b"\x01\x01a")]),
  )
  assert_eq(
    publisher.send_object(StreamId(50), client_object(2, b"b")),
    Err(SubscriptionNotAccepted),
  )
  assert_eq(
    publisher.send_object(StreamId(50), client_object(3, b"c")),
    Ok([SendChunk(StreamId(50), b"\x01\x01c")]),
  )
}

///|
fn relative_filter_datagram(
  group_id : UInt64,
  object_id : UInt64,
) -> @protocol.ObjectDatagram {
  {
    track_alias: 1,
    group_id,
    object_id,
    publisher_priority: None,
    end_of_group: false,
    properties: b"",
    status: Normal,
    payload: b"",
  }
}

///|
fn accept_peer_filter_subscription(
  publisher : @session.Session,
  request_id : UInt64,
  stream : Int64,
  parameters : Array[@protocol.MessageParameter],
) -> Array[@session.SessionAction] raise {
  ignore(
    publisher
    .receive(InboundStreamStarted(StreamId(stream), Bidirectional))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(stream),
        @protocol.encode_subscribe({
          request_id,
          track: publisher_track(),
          parameters,
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionRequestedNotice(
        @session.InboundRequest::new(request_id, stream),
        publisher_track(),
      ),
    ),
  ])
  let actions = publisher
    .accept_subscription(@session.InboundRequest::new(request_id, stream))
    .unwrap()
  ignore(publisher.take_notices())
  actions
}

///|
test "relative subscription filters handle UInt64 maximum without wrapping" {
  let publisher = publisher_started()
  assert_true(
    publisher.send_object_datagram(
      StreamId(40),
      relative_filter_datagram(0xffffffffffffffffUL, 0UL),
    )
    is Ok(_),
  )
  ignore(publisher.take_notices())

  let zero_actions = accept_peer_filter_subscription(publisher, 3UL, 42, [
    { kind: 0x21UL, value: LocationFilter(RelativeStart(0UL)), },
  ])
  assert_true(zero_actions is [SendChunk(StreamId(_), _)])
  assert_eq(
    publisher.send_object_datagram(
      StreamId(42),
      relative_filter_datagram(0xffffffffffffffffUL - 1UL, 0UL),
    ),
    Err(SubscriptionNotAccepted),
  )
  assert_true(
    publisher.send_object_datagram(
      StreamId(42),
      relative_filter_datagram(0xffffffffffffffffUL, 1UL),
    )
    is Ok(_),
  )

  let back_actions = accept_peer_filter_subscription(publisher, 5UL, 44, [
    { kind: 0x21UL, value: LocationFilter(RelativeStart(2UL)), },
  ])
  assert_true(back_actions is [SendChunk(StreamId(_), _)])
  assert_eq(
    publisher.send_object_datagram(
      StreamId(44),
      relative_filter_datagram(0xffffffffffffffffUL - 2UL, 0UL),
    ),
    Err(SubscriptionNotAccepted),
  )
  assert_true(
    publisher.send_object_datagram(
      StreamId(44),
      relative_filter_datagram(0xffffffffffffffffUL - 1UL, 0UL),
    )
    is Ok(_),
  )
}

///|
test "relative subscription filters below UInt64 maximum keep their window" {
  let publisher = publisher_started()
  assert_true(
    publisher.send_object_datagram(
      StreamId(40),
      relative_filter_datagram(5UL, 0UL),
    )
    is Ok(_),
  )
  ignore(publisher.take_notices())

  let back_actions = accept_peer_filter_subscription(publisher, 3UL, 42, [
    { kind: 0x21UL, value: LocationFilter(RelativeStart(2UL)), },
  ])
  assert_true(back_actions is [SendChunk(StreamId(_), _)])
  assert_eq(
    publisher.send_object_datagram(
      StreamId(42),
      relative_filter_datagram(3UL, 0UL),
    ),
    Err(SubscriptionNotAccepted),
  )
  assert_true(
    publisher.send_object_datagram(
      StreamId(42),
      relative_filter_datagram(4UL, 0UL),
    )
    is Ok(_),
  )

  let next_actions = accept_peer_filter_subscription(publisher, 5UL, 44, [
    { kind: 0x21UL, value: LocationFilter(RelativeStart(0UL)), },
  ])
  assert_true(next_actions is [SendChunk(StreamId(_), _)])
  assert_eq(
    publisher.send_object_datagram(
      StreamId(44),
      relative_filter_datagram(4UL, 0UL),
    ),
    Err(SubscriptionNotAccepted),
  )
  assert_eq(
    publisher.send_object_datagram(
      StreamId(44),
      relative_filter_datagram(5UL, 0UL),
    ),
    Err(SubscriptionNotAccepted),
  )
  assert_true(
    publisher.send_object_datagram(
      StreamId(44),
      relative_filter_datagram(6UL, 0UL),
    )
    is Ok(_),
  )

  let clamped_actions = accept_peer_filter_subscription(publisher, 7UL, 46, [
    { kind: 0x21UL, value: LocationFilter(RelativeStart(10UL)), },
  ])
  assert_true(clamped_actions is [SendChunk(StreamId(_), _)])
  assert_true(
    publisher.send_object_datagram(
      StreamId(46),
      relative_filter_datagram(0UL, 0UL),
    )
    is Ok(_),
  )
}
