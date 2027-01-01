///|
fn client_session_with_filter_budget(
  local_ranges~ : UInt64 = 64UL,
  peer_ranges~ : UInt64 = 64UL,
) -> Session raise {
  let session = Session::new(Client, Draft22, {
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
  let filter = @protocol.RangeFilter::{
    set_id: Some(set_id),
    property_type,
    ranges,
  }
  if kind == 0x25UL {
    SubgroupFilter(filter)
  } else if kind == 0x26UL {
    ObjectIdFilter(filter)
  } else if kind == 0x27UL {
    PriorityFilter(filter)
  } else if kind == 0x28UL {
    ObjectPropertyFilter(filter)
  } else {
    TrackPropertyFilter(filter)
  }
}

///|
fn filtered_publisher(
  parameters : Array[@protocol.MessageParameter],
) -> Session raise {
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
        @protocol.encode_request_ok(
          { parameters: [], properties: b"", },
          Publish,
        ).unwrap(),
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
        InboundRequest::new(1, 40),
        track,
        parameters,
      ),
    ),
  ])

  ignore(publisher.accept_subscription(InboundRequest::new(1, 40)).unwrap())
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
  publisher : Session,
  stream : Int64,
  header : @protocol.SubgroupHeader,
) -> Unit {
  let token = publisher.open_object_stream(StreamId(40), header).unwrap().0
  ignore(
    publisher.receive(StreamOpened(Object(token), StreamId(stream))).unwrap(),
  )
  ignore(publisher.take_notices())
}

///|
test "range filter removal form rejects property_type and ranges" {
  let removing_ok : Array[@protocol.MessageParameter] = [
    ObjectIdFilter({ set_id: None, property_type: None, ranges: [], }),
  ]
  assert_false(range_filters_invalid(removing_ok, 10UL))
  let removing_bad_property : Array[@protocol.MessageParameter] = [
    ObjectIdFilter({ set_id: None, property_type: Some(2UL), ranges: [], }),
  ]
  assert_true(range_filters_invalid(removing_bad_property, 10UL))
  let removing_bad_range : Array[@protocol.MessageParameter] = [
    ObjectIdFilter({
      set_id: None,
      property_type: None,
      ranges: [{ start: 1UL, end: Some(2UL), }],
    }),
  ]
  assert_true(range_filters_invalid(removing_bad_range, 10UL))
}

///|
fn filter_rules_property_values_match(
  properties : Bytes,
  property_type : UInt64,
  spans : FixedArray[@protocol.FilterSpan],
) -> Bool {
  @protocol.property_varint_values_match(properties, property_type, spans)
}

///|
test "property_values_match handles duplicate, blob-only, and malformed lists" {
  let spans = fixed_filter_spans([{ start: 10UL, end: Some(20UL), }])
  let duplicate = @protocol.encode_vi64(0x02UL) +
    @protocol.encode_vi64(5UL) +
    @protocol.encode_vi64(0UL) +
    @protocol.encode_vi64(15UL)
  assert_true(filter_rules_property_values_match(duplicate, 0x02UL, spans))
  assert_false(
    filter_rules_property_values_match(
      @protocol.encode_vi64(0x03UL) + @protocol.encode_vi64(1UL) + b"x",
      0x03UL,
      spans,
    ),
  )
  assert_false(filter_rules_property_values_match(b"\x02", 0x02UL, spans))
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
        @protocol.encode_request_ok(
          { parameters: [], properties: b"", },
          Publish,
        ).unwrap(),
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
        Complete(RequestError(error), _) =>
          assert_eq(error.code, @protocol.request_error_invalid_filter)
        _ => fail("expected REQUEST_ERROR")
      }
    _ => fail("expected REQUEST_ERROR and FIN")
  }
  assert_eq(publisher.take_notices(), [
    Subscribe(PeerSubscriptionRejectedNotice(InboundRequest::new(1, 40))),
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
    Subscribe(PeerSubscriptionRejectedNotice(InboundRequest::new(3, 42))),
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
