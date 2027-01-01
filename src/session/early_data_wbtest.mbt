///|
fn early_subscriber_pending(config : SessionConfig) -> Session raise {
  let subscriber = client_session_ready(config~)
  ignore(subscriber.subscribe_track(subscriber_track()).unwrap())
  ignore(subscriber.take_notices())
  ignore(subscriber.receive(StreamOpened(Request(0), StreamId(30))).unwrap())
  ignore(subscriber.take_notices())
  subscriber
}

///|
fn early_subscribe_ok(track_alias : UInt64) -> Bytes {
  @protocol.encode_subscribe_ok({
    track_alias,
    parameters: [],
    properties: b"",
  }).unwrap()
}

///|
fn early_datagram(
  track_alias : UInt64,
  object_id : UInt64,
  payload : Bytes,
) -> Bytes {
  @protocol.encode_object_datagram(
    update_datagram(track_alias, object_id, payload),
  ).unwrap()
}

///|
test "early datagrams for an unknown alias are delivered in arrival order after SUBSCRIBE_OK" {
  let subscriber = subscriber_pending()
  let datagrams = [
    update_datagram(7, 0, b"first"),
    update_datagram(7, 1, b"second"),
    update_datagram(7, 2, b"third"),
  ]
  for datagram in datagrams {
    assert_eq(
      subscriber.receive(
        DatagramReceived(@protocol.encode_object_datagram(datagram).unwrap()),
      ),
      Ok([]),
    )
  }
  assert_eq(subscriber.take_notices(), [])
  assert_eq(subscriber.objects.early.datagram_count, 3UL)
  assert_true(subscriber.buffer_counter.bytes > 0UL)

  assert_eq(
    subscriber.receive(StreamData(StreamId(30), early_subscribe_ok(7))),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(0, 7)),
    Datagram(ObjectDatagramReceivedNotice(0, subscriber_track(), datagrams[0])),
    Datagram(ObjectDatagramReceivedNotice(0, subscriber_track(), datagrams[1])),
    Datagram(ObjectDatagramReceivedNotice(0, subscriber_track(), datagrams[2])),
  ])
  assert_true(subscriber.objects.early.datagrams.is_empty())
  assert_eq(subscriber.objects.early.datagram_count, 0UL)
  assert_eq(
    subscriber.buffer_counter.bytes,
    subscriber.track_validation_entries() * session_retained_entry_cost,
  )
}

///|
test "early datagram count and byte limits drop excess datagrams" {
  let count_limited = early_subscriber_pending({
    ..SessionConfig::default(),
    max_early_datagram_count: 2UL,
  })
  let datagrams = [
    update_datagram(5, 0, b"one"),
    update_datagram(5, 1, b"two"),
    update_datagram(5, 2, b"three"),
  ]
  for datagram in datagrams {
    assert_eq(
      count_limited.receive(
        DatagramReceived(@protocol.encode_object_datagram(datagram).unwrap()),
      ),
      Ok([]),
    )
  }
  assert_eq(count_limited.objects.early.datagram_count, 2UL)
  assert_eq(
    count_limited.receive(StreamData(StreamId(30), early_subscribe_ok(5))),
    Ok([]),
  )
  assert_eq(count_limited.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(0, 5)),
    Datagram(ObjectDatagramReceivedNotice(0, subscriber_track(), datagrams[0])),
    Datagram(ObjectDatagramReceivedNotice(0, subscriber_track(), datagrams[1])),
  ])
  assert_eq(
    count_limited.buffer_counter.bytes,
    count_limited.track_validation_entries() * session_retained_entry_cost,
  )

  let first_wire = early_datagram(5, 0, b"1234")
  let second_wire = early_datagram(5, 1, b"5678")
  let byte_limited = early_subscriber_pending({
    ..SessionConfig::default(),
    max_early_datagram_bytes: first_wire.length().to_uint64(),
  })
  assert_eq(byte_limited.receive(DatagramReceived(first_wire)), Ok([]))
  assert_eq(byte_limited.receive(DatagramReceived(second_wire)), Ok([]))
  assert_eq(byte_limited.objects.early.datagram_count, 1UL)
  assert_eq(
    byte_limited.receive(StreamData(StreamId(30), early_subscribe_ok(5))),
    Ok([]),
  )
  assert_eq(byte_limited.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(0, 5)),
    Datagram(
      ObjectDatagramReceivedNotice(
        0,
        subscriber_track(),
        update_datagram(5, 0, b"1234"),
      ),
    ),
  ])
  assert_eq(
    byte_limited.buffer_counter.bytes,
    byte_limited.track_validation_entries() * session_retained_entry_cost,
  )
}

///|
test "zero early datagram limits disable buffering" {
  for
    config in [
      { ..SessionConfig::default(), max_early_datagram_count: 0UL, },
      { ..SessionConfig::default(), max_early_datagram_bytes: 0UL, },
    ] {
    let subscriber = early_subscriber_pending(config)
    let wire = early_datagram(5, 0, b"dropped")
    assert_eq(subscriber.receive(DatagramReceived(wire)), Ok([]))
    assert_true(subscriber.objects.early.datagrams.is_empty())
    assert_eq(subscriber.buffer_counter.bytes, 0UL)
    assert_eq(
      subscriber.receive(StreamData(StreamId(30), early_subscribe_ok(5))),
      Ok([]),
    )
    assert_eq(subscriber.take_notices(), [
      Subscribe(LocalSubscribeEstablishedNotice(0, 5)),
    ])
  }
}

///|
test "early data is cleared on pending subscription rejection and alias reuse" {
  let subscriber = subscriber_pending()
  assert_eq(
    subscriber.receive(DatagramReceived(early_datagram(9, 0, b"stale"))),
    Ok([]),
  )
  subscriber_start_stream(subscriber, 40)
  let header : @protocol.SubgroupHeader = {
    ..subscriber_header(9, false),
    track_alias: 9,
  }
  let frames = [subscriber_frame(0, b"stale")]
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subgroup_stream(header, frames).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.objects.early.datagram_count, 1UL)
  assert_eq(subscriber.objects.early.early_stream_count, 1UL)

  let error = @protocol.RequestErrorMessage::{
    code: 1UL,
    retry_interval: 0UL,
    reason: b"rejected",
    redirect: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(30), @protocol.encode_request_error(error).unwrap()),
    ),
    Ok([SendFin(StreamId(30), b""), StopReceiving(StreamId(40), 1UL)]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscribeRejectedNotice(0, error)),
  ])
  assert_true(subscriber.objects.early.datagrams.is_empty())
  assert_eq(subscriber.objects.early.datagram_count, 0UL)
  assert_eq(subscriber.objects.early.early_stream_count, 0UL)
  assert_true(subscriber.objects.incoming_object_streams.is_empty())
  assert_eq(subscriber.buffer_counter.bytes, 0UL)

  let (next_id, _) = subscriber.subscribe_track(subscriber_track()).unwrap()
  assert_eq(next_id, RequestId(2UL))
  ignore(
    subscriber.receive(StreamOpened(Request(next_id), StreamId(32))).unwrap(),
  )
  ignore(subscriber.take_notices())
  assert_eq(
    subscriber.receive(StreamData(StreamId(32), early_subscribe_ok(9))),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(next_id, 9)),
  ])
  assert_eq(subscriber.receive(StreamData(StreamId(40), b"late")), Ok([]))
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(40))), Ok([]))
  assert_eq(subscriber.take_notices(), [])
}

///|
test "early data is cleared on pending subscription cancellation and alias reuse" {
  let subscriber = subscriber_pending()
  assert_eq(
    subscriber.receive(DatagramReceived(early_datagram(9, 0, b"stale"))),
    Ok([]),
  )
  subscriber_start_stream(subscriber, 40)
  let header : @protocol.SubgroupHeader = {
    ..subscriber_header(9, false),
    track_alias: 9,
  }
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subgroup_header(header) + b"\x00\x01x",
      ),
    ),
    Ok([]),
  )
  assert_eq(
    subscriber.cancel_request(RequestId(0)),
    Ok([
      AbortSend(StreamId(30), 1UL),
      StopReceiving(StreamId(30), 1UL),
      StopReceiving(StreamId(40), 1UL),
    ]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(
      LocalSubscriptionEndedNotice(0, 30, {
        namespace_fields: [b"demo"],
        name: b"video",
      }),
    ),
  ])
  assert_true(subscriber.objects.early.datagrams.is_empty())
  assert_eq(subscriber.objects.early.early_stream_count, 0UL)
  assert_true(subscriber.objects.incoming_object_streams.is_empty())

  let (next_id, _) = subscriber.subscribe_track(subscriber_track()).unwrap()
  ignore(
    subscriber.receive(StreamOpened(Request(next_id), StreamId(32))).unwrap(),
  )
  ignore(subscriber.take_notices())
  assert_eq(
    subscriber.receive(StreamData(StreamId(32), early_subscribe_ok(9))),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(next_id, 9)),
  ])
  assert_eq(subscriber.receive(StreamData(StreamId(40), b"late")), Ok([]))
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(40))), Ok([]))
}

///|
test "early object streams are held and delivered in order after SUBSCRIBE_OK" {
  let subscriber = subscriber_pending()
  let header_a : @protocol.SubgroupHeader = {
    ..subscriber_header(7, true),
    track_alias: 7,
  }
  let frames_a = [subscriber_frame(0, b"a"), subscriber_frame(1, b"b")]
  subscriber_start_stream(subscriber, 40)
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subgroup_stream(header_a, frames_a).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [])
  let header_b : @protocol.SubgroupHeader = {
    ..subscriber_header(7, true),
    track_alias: 7,
  }
  let frames_b = [subscriber_frame(2, b"c")]
  subscriber_start_stream(subscriber, 41)
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(41),
        @protocol.encode_subgroup_stream(header_b, frames_b).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(41))), Ok([]))
  assert_eq(subscriber.take_notices(), [])
  assert_eq(subscriber.objects.early.early_stream_count, 2UL)

  assert_eq(
    subscriber.receive(StreamData(StreamId(30), early_subscribe_ok(7))),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(0, 7)),
    Object(ObjectReceivedNotice(0, 40, subscriber_track(), header_a, frames_a)),
    Object(ObjectReceivedNotice(0, 41, subscriber_track(), header_b, frames_b)),
    Object(GroupFinishedNotice(0, 7)),
    Object(ObjectStreamFinishedNotice(0, 41)),
  ])
  assert_eq(subscriber.objects.early.early_stream_count, 0UL)
  assert_true(subscriber.objects.incoming(StreamId(40)) is Some(_))
}

///|
test "early object stream holding is bounded and zero disables it" {
  let header : @protocol.SubgroupHeader = {
    ..subscriber_header(7, false),
    track_alias: 7,
  }
  let zero = early_subscriber_pending({
    ..SessionConfig::default(),
    max_early_object_streams: 0UL,
  })
  subscriber_start_stream(zero, 40)
  assert_eq(
    zero.receive(
      StreamData(StreamId(40), @protocol.encode_subgroup_header(header)),
    ),
    Ok([StopReceiving(StreamId(40), 3)]),
  )
  assert_eq(zero.receive(InboundStreamFinished(StreamId(40))), Ok([]))

  let limited = early_subscriber_pending({
    ..SessionConfig::default(),
    max_early_object_streams: 1UL,
  })
  let frames = [subscriber_frame(0, b"first")]
  subscriber_start_stream(limited, 40)
  assert_eq(
    limited.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subgroup_stream(header, frames).unwrap(),
      ),
    ),
    Ok([]),
  )
  subscriber_start_stream(limited, 41)
  assert_eq(
    limited.receive(
      StreamData(StreamId(41), @protocol.encode_subgroup_header(header)),
    ),
    Ok([StopReceiving(StreamId(41), 3)]),
  )
  assert_eq(limited.receive(InboundStreamFinished(StreamId(41))), Ok([]))
  assert_eq(
    limited.receive(StreamData(StreamId(30), early_subscribe_ok(7))),
    Ok([]),
  )
  assert_eq(limited.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(0, 7)),
    Object(ObjectReceivedNotice(0, 40, subscriber_track(), header, frames)),
  ])
}

///|
test "inbound PUBLISH pending acceptance holds early datagram and object stream" {
  let subscriber = client_session_with_filter_budget()
  let track = client_track(b"video")
  let publish = @protocol.PublishMessage::{
    request_id: 1,
    track,
    track_alias: 1,
    parameters: [],
    properties: b"",
  }
  ignore(
    subscriber
    .receive(InboundStreamStarted(StreamId(40), Bidirectional))
    .unwrap(),
  )
  ignore(subscriber.take_notices())
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(40), @protocol.encode_publish(publish).unwrap()),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Publish(
      PeerPublicationRequestedNotice(InboundRequest::new(1, 40), track, [], b""),
    ),
  ])

  let datagram = update_datagram(1, 0, b"early")
  assert_eq(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(datagram).unwrap()),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [])
  assert_eq(subscriber.objects.early.datagram_count, 1UL)
  let header = client_subgroup_header(1, 0)
  let frames = [client_object(0, b"early")]
  ignore(
    subscriber
    .receive(InboundStreamStarted(StreamId(50), Unidirectional))
    .unwrap(),
  )
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(50),
        @protocol.encode_subgroup_stream(header, frames).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [])
  assert_eq(subscriber.objects.early.early_stream_count, 1UL)

  let ok = @protocol.RequestOkMessage::{ parameters: [], properties: b"", }
  assert_eq(
    subscriber.accept_publication(InboundRequest::new(1, 40), response=ok),
    Ok([
      SendChunk(StreamId(40), @protocol.encode_request_ok(ok, Publish).unwrap()),
    ]),
  )
  assert_eq(subscriber.take_notices(), [
    Publish(PeerPublicationAcceptedNotice(InboundRequest::new(1, 40))),
    Datagram(ObjectDatagramReceivedNotice(1, track, datagram)),
    Object(ObjectReceivedNotice(1, 50, track, header, frames)),
  ])
  assert_true(subscriber.objects.early.datagrams.is_empty())
  assert_eq(subscriber.objects.early.early_stream_count, 0UL)
}

///|
test "accept_publication encode failure leaves request state and early data unchanged" {
  let subscriber = client_session_with_filter_budget()
  let track = client_track(b"video")
  let publish = @protocol.PublishMessage::{
    request_id: 1,
    track,
    track_alias: 1,
    parameters: [],
    properties: b"",
  }
  ignore(
    subscriber
    .receive(InboundStreamStarted(StreamId(40), Bidirectional))
    .unwrap(),
  )
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(40), @protocol.encode_publish(publish).unwrap()),
    ),
    Ok([]),
  )
  ignore(subscriber.take_notices())
  let datagram = update_datagram(1, 0, b"early")
  assert_eq(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(datagram).unwrap()),
    ),
    Ok([]),
  )
  let header = client_subgroup_header(1, 0)
  let frames = [client_object(0, b"early")]
  ignore(
    subscriber
    .receive(InboundStreamStarted(StreamId(50), Unidirectional))
    .unwrap(),
  )
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(50),
        @protocol.encode_subgroup_stream(header, frames).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.objects.early.datagram_count, 1UL)
  assert_eq(subscriber.objects.early.early_stream_count, 1UL)
  let bad = @protocol.RequestOkMessage::{ parameters: [], properties: b"\xff", }
  assert_true(
    subscriber.accept_publication(InboundRequest::new(1, 40), response=bad)
    is Err(_),
  )
  assert_eq(subscriber.objects.early.datagram_count, 1UL)
  assert_eq(subscriber.objects.early.early_stream_count, 1UL)
  assert_eq(subscriber.take_notices(), [])
  let request = subscriber.requests.track_request(RequestId(1)).unwrap()
  assert_false(request.is_accepted())
  assert_false(request.is_terminal())
  assert_false(subscriber.is_closed())
}

///|
test "rejecting a pending inbound PUBLISH clears its early data" {
  let subscriber = client_session_with_filter_budget()
  let track = client_track(b"video")
  ignore(
    subscriber
    .receive(InboundStreamStarted(StreamId(40), Bidirectional))
    .unwrap(),
  )
  ignore(subscriber.take_notices())
  ignore(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_publish({
          request_id: 1,
          track,
          track_alias: 1,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
  )
  ignore(subscriber.take_notices())
  assert_eq(
    subscriber.receive(DatagramReceived(early_datagram(1, 0, b"early"))),
    Ok([]),
  )
  let header = client_subgroup_header(1, 0)
  ignore(
    subscriber
    .receive(InboundStreamStarted(StreamId(50), Unidirectional))
    .unwrap(),
  )
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(50), @protocol.encode_subgroup_header(header)),
    ),
    Ok([]),
  )
  assert_eq(subscriber.objects.early.datagram_count, 1UL)
  assert_eq(subscriber.objects.early.early_stream_count, 1UL)

  let error = @protocol.RequestErrorMessage::{
    code: 0x20UL,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  assert_eq(
    subscriber.reject_publication(InboundRequest::new(1, 40), error),
    Ok([
      SendFin(StreamId(40), @protocol.encode_request_error(error).unwrap()),
      StopReceiving(StreamId(50), 1UL),
    ]),
  )
  assert_eq(subscriber.take_notices(), [
    Publish(PeerPublicationRejectedNotice(InboundRequest::new(1, 40), error)),
  ])
  assert_true(subscriber.objects.early.datagrams.is_empty())
  assert_eq(subscriber.objects.early.early_stream_count, 0UL)
  assert_true(subscriber.objects.incoming_object_streams.is_empty())
}

///|
test "closing a session clears early datagram and object stream buffers" {
  let subscriber = subscriber_pending()
  assert_eq(
    subscriber.receive(DatagramReceived(early_datagram(9, 0, b"early"))),
    Ok([]),
  )
  subscriber_start_stream(subscriber, 40)
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subgroup_header({
          ..subscriber_header(9, false),
          track_alias: 9,
        }),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.objects.early.datagram_count, 1UL)
  assert_eq(subscriber.objects.early.early_stream_count, 1UL)
  assert_eq(subscriber.receive(PeerClosed(0UL)), Ok([]))
  assert_true(subscriber.objects.early.datagrams.is_empty())
  assert_eq(subscriber.objects.early.datagram_count, 0UL)
  assert_eq(subscriber.objects.early.early_stream_count, 0UL)
  assert_true(subscriber.objects.incoming_object_streams.is_empty())
  assert_eq(subscriber.buffer_counter.bytes, 0UL)
}

///|
test "pending inbound PUBLISH request FIN clears early data and stops held streams" {
  let subscriber = client_session_with_filter_budget()
  let track = client_track(b"video")
  ignore(
    subscriber
    .receive(InboundStreamStarted(StreamId(40), Bidirectional))
    .unwrap(),
  )
  ignore(subscriber.take_notices())
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_publish({
          request_id: 1,
          track,
          track_alias: 1,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Publish(
      PeerPublicationRequestedNotice(InboundRequest::new(1, 40), track, [], b""),
    ),
  ])
  assert_eq(
    subscriber.receive(DatagramReceived(early_datagram(1, 0, b"early"))),
    Ok([]),
  )
  let header = client_subgroup_header(1, 0)
  ignore(
    subscriber
    .receive(InboundStreamStarted(StreamId(50), Unidirectional))
    .unwrap(),
  )
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(50),
        @protocol.encode_subgroup_stream(header, [client_object(0, b"early")]).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(
    subscriber
    .receive(InboundStreamStarted(StreamId(51), Unidirectional))
    .unwrap(),
  )
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(51),
        @protocol.encode_subgroup_stream(header, [client_object(0, b"done")]).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(51))), Ok([]))
  assert_eq(subscriber.take_notices(), [])
  assert_eq(subscriber.objects.early.datagram_count, 1UL)
  assert_eq(subscriber.objects.early.early_stream_count, 2UL)

  assert_eq(
    subscriber.receive(InboundStreamFinished(StreamId(40))),
    Ok([StopReceiving(StreamId(50), 1UL), SendFin(StreamId(40), b"")]),
  )
  assert_eq(subscriber.take_notices(), [
    Publish(PeerPublicationEndedNotice(InboundRequest::new(1, 40))),
  ])
  assert_true(subscriber.objects.early.datagrams.is_empty())
  assert_eq(subscriber.objects.early.datagram_count, 0UL)
  assert_eq(subscriber.objects.early.early_stream_count, 0UL)
  assert_true(subscriber.objects.incoming_object_streams.is_empty())
  assert_eq(subscriber.buffer_counter.bytes, 0UL)
  assert_eq(subscriber.receive(StreamData(StreamId(50), b"late")), Ok([]))
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(50))), Ok([]))
}

///|
test "rejecting one pending subscription preserves mapped early data for another request" {
  let subscriber = subscriber_pending()
  let track = subscriber_track()
  ignore(
    subscriber
    .receive(InboundStreamStarted(StreamId(40), Bidirectional))
    .unwrap(),
  )
  ignore(subscriber.take_notices())
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_publish({
          request_id: 1,
          track,
          track_alias: 5,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Publish(
      PeerPublicationRequestedNotice(InboundRequest::new(1, 40), track, [], b""),
    ),
  ])
  let mapped = update_datagram(5, 0, b"mapped")
  let unmapped = update_datagram(9, 0, b"unmapped")
  assert_eq(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(mapped).unwrap()),
    ),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(unmapped).unwrap()),
    ),
    Ok([]),
  )
  let header_mapped = client_subgroup_header(5, 0)
  let frames_mapped = [client_object(0, b"mapped")]
  let header_unmapped = client_subgroup_header(9, 0)
  let frames_unmapped = [client_object(0, b"unmapped")]
  ignore(
    subscriber
    .receive(InboundStreamStarted(StreamId(50), Unidirectional))
    .unwrap(),
  )
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(50),
        @protocol.encode_subgroup_stream(header_mapped, frames_mapped).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(
    subscriber
    .receive(InboundStreamStarted(StreamId(51), Unidirectional))
    .unwrap(),
  )
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(51),
        @protocol.encode_subgroup_stream(header_unmapped, frames_unmapped).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [])
  assert_eq(subscriber.objects.early.datagram_count, 2UL)
  assert_eq(subscriber.objects.early.early_stream_count, 2UL)

  let error = @protocol.RequestErrorMessage::{
    code: 1UL,
    retry_interval: 0UL,
    reason: b"rejected",
    redirect: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(30), @protocol.encode_request_error(error).unwrap()),
    ),
    Ok([SendFin(StreamId(30), b""), StopReceiving(StreamId(51), 1UL)]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscribeRejectedNotice(0, error)),
  ])
  assert_eq(subscriber.objects.early.datagram_count, 1UL)
  assert_eq(subscriber.objects.early.early_stream_count, 1UL)
  assert_true(subscriber.objects.incoming(StreamId(50)) is Some(_))
  assert_true(subscriber.objects.incoming(StreamId(51)) is None)

  let ok = @protocol.RequestOkMessage::{ parameters: [], properties: b"", }
  assert_eq(
    subscriber.accept_publication(InboundRequest::new(1, 40), response=ok),
    Ok([
      SendChunk(StreamId(40), @protocol.encode_request_ok(ok, Publish).unwrap()),
    ]),
  )
  assert_eq(subscriber.take_notices(), [
    Publish(PeerPublicationAcceptedNotice(InboundRequest::new(1, 40))),
    Datagram(ObjectDatagramReceivedNotice(1, track, mapped)),
    Object(ObjectReceivedNotice(1, 50, track, header_mapped, frames_mapped)),
  ])
  assert_true(subscriber.objects.early.datagrams.is_empty())
  assert_eq(subscriber.objects.early.early_stream_count, 0UL)
  assert_eq(
    subscriber.buffer_counter.bytes,
    subscriber.track_validation_entries() * session_retained_entry_cost,
  )

  let (next_id, _) = subscriber.subscribe_track(track).unwrap()
  ignore(
    subscriber.receive(StreamOpened(Request(next_id), StreamId(32))).unwrap(),
  )
  ignore(subscriber.take_notices())
  assert_eq(
    subscriber.receive(StreamData(StreamId(32), early_subscribe_ok(9))),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(next_id, 9)),
  ])
  assert_eq(subscriber.receive(StreamData(StreamId(51), b"late")), Ok([]))
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(51))), Ok([]))
}

///|
test "max_session_buffered_bytes budget drops excess early datagrams" {
  let wire = early_datagram(9, 0, b"budget")
  let ok = early_subscribe_ok(9)
  let held = 64UL + wire.length().to_uint64() + 64UL
  let limit = held + ok.length().to_uint64()
  let subscriber = budget_wbtest_ready(limit)
  let (request_id, _) = subscriber.subscribe_track(subscriber_track()).unwrap()
  ignore(
    subscriber.receive(StreamOpened(Request(request_id), StreamId(30))).unwrap(),
  )
  ignore(subscriber.take_notices())
  assert_eq(subscriber.session_buffered_bytes(), 64UL)
  assert_eq(subscriber.receive(DatagramReceived(wire)), Ok([]))
  assert_eq(subscriber.session_buffered_bytes(), held)
  assert_eq(subscriber.objects.early.datagram_count, 1UL)
  assert_eq(subscriber.receive(DatagramReceived(wire)), Ok([]))
  assert_eq(subscriber.objects.early.datagram_count, 1UL)
  assert_eq(subscriber.session_buffered_bytes(), held)
  assert_eq(subscriber.receive(StreamData(StreamId(30), ok)), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(request_id, 9)),
    Datagram(
      ObjectDatagramReceivedNotice(
        request_id,
        subscriber_track(),
        update_datagram(9, 0, b"budget"),
      ),
    ),
  ])
  assert_eq(
    subscriber.session_buffered_bytes(),
    64UL + subscriber.track_validation_entries() * session_retained_entry_cost,
  )
}

///|
test "inbound PUBLISH early stream FIN before acceptance is delivered after accept_publication" {
  let subscriber = client_session_with_filter_budget()
  let track = client_track(b"video")
  ignore(
    subscriber
    .receive(InboundStreamStarted(StreamId(40), Bidirectional))
    .unwrap(),
  )
  ignore(subscriber.take_notices())
  ignore(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_publish({
          request_id: 1,
          track,
          track_alias: 1,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
  )
  ignore(subscriber.take_notices())
  let header = client_subgroup_header(1, 0)
  let frames = [client_object(0, b"early")]
  ignore(
    subscriber
    .receive(InboundStreamStarted(StreamId(50), Unidirectional))
    .unwrap(),
  )
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(50),
        @protocol.encode_subgroup_stream(header, frames).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(50))), Ok([]))
  assert_eq(subscriber.take_notices(), [])
  assert_eq(subscriber.objects.early.early_stream_count, 1UL)
  let ok = @protocol.RequestOkMessage::{ parameters: [], properties: b"", }
  assert_eq(
    subscriber.accept_publication(InboundRequest::new(1, 40), response=ok),
    Ok([
      SendChunk(StreamId(40), @protocol.encode_request_ok(ok, Publish).unwrap()),
    ]),
  )
  assert_eq(subscriber.take_notices(), [
    Publish(PeerPublicationAcceptedNotice(InboundRequest::new(1, 40))),
    Object(ObjectReceivedNotice(1, 50, track, header, frames)),
    Object(GroupFinishedNotice(1, 0)),
    Object(ObjectStreamFinishedNotice(1, 50)),
  ])
  assert_eq(subscriber.objects.early.early_stream_count, 0UL)
  assert_true(subscriber.objects.incoming(StreamId(50)) is None)
}

///|
test "alias release and request removal clear early buffers for the alias" {
  let subscriber = subscriber_started()
  subscriber.hold_early_datagram(
    TrackAlias(1UL),
    early_datagram(1, 0, b"stale"),
  )
  assert_eq(subscriber.objects.early.datagram_count, 1UL)
  let done = @protocol.PublishDoneMessage::{
    code: 0UL,
    stream_count: 0UL,
    reason: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(30), @protocol.encode_publish_done(done).unwrap()),
    ),
    Ok([SendFin(StreamId(30), b"")]),
  )
  assert_true(subscriber.objects.early.datagrams.is_empty())
  assert_eq(subscriber.buffer_counter.bytes, 0UL)

  let other = subscriber_started()
  ignore(other.cancel_request(RequestId(0UL)))
  ignore(other.take_notices())
  other.hold_early_datagram(TrackAlias(1UL), early_datagram(1, 0, b"late"))
  assert_eq(other.objects.early.datagram_count, 1UL)
  other.remove_request_record(TrackRequestRecord(RequestId(0UL)))
  assert_true(other.objects.early.datagrams.is_empty())
  assert_eq(other.buffer_counter.bytes, 0UL)
}

///|
test "PUBLISH_DONE after an early object stream before SUBSCRIBE_OK" {
  let subscriber = subscriber_pending()
  let header : @protocol.SubgroupHeader = {
    ..subscriber_header(0UL, true),
    track_alias: 1,
  }
  let frames = [subscriber_frame(0UL, b"early")]
  subscriber_start_stream(subscriber, 40)
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subgroup_stream(header, frames).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(40))), Ok([]))
  assert_eq(
    subscriber.receive(StreamData(StreamId(30), early_subscribe_ok(1))),
    Ok([]),
  )
  let done = @protocol.PublishDoneMessage::{
    code: 2UL,
    stream_count: 1UL,
    reason: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(30), @protocol.encode_publish_done(done).unwrap()),
    ),
    Ok([SendFin(StreamId(30), b"")]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(0UL, 1UL)),
    Object(ObjectReceivedNotice(0UL, 40, subscriber_track(), header, frames)),
    Object(GroupFinishedNotice(0UL, 0UL)),
    Object(ObjectStreamFinishedNotice(0UL, 40)),
    Publish(PublishDoneNotice(0UL, done)),
  ])
}

///|
test "PUBLISH_DONE maximum Stream Count releases with no active streams" {
  let subscriber = subscriber_started()
  let done = @protocol.PublishDoneMessage::{
    code: 2UL,
    stream_count: 0xffffffffffffffffUL,
    reason: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(30), @protocol.encode_publish_done(done).unwrap()),
    ),
    Ok([SendFin(StreamId(30), b"")]),
  )
  assert_eq(subscriber.take_notices(), [Publish(PublishDoneNotice(0UL, done))])
}

///|
test "PUBLISH_DONE maximum Stream Count waits for active streams to close" {
  let subscriber = subscriber_started()
  subscriber_start_stream(subscriber, 40)
  let header = subscriber_header(0UL, true)
  let frames = [subscriber_frame(0UL, b"late")]
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subgroup_stream(header, frames).unwrap(),
      ),
    ),
    Ok([]),
  )
  let done = @protocol.PublishDoneMessage::{
    code: 2UL,
    stream_count: 0xffffffffffffffffUL,
    reason: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(30), @protocol.encode_publish_done(done).unwrap()),
    ),
    Ok([SendFin(StreamId(30), b"")]),
  )
  assert_eq(subscriber.take_notices(), [
    Object(ObjectReceivedNotice(0UL, 40, subscriber_track(), header, frames)),
  ])
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(40))), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Object(GroupFinishedNotice(0UL, 0UL)),
    Object(ObjectStreamFinishedNotice(0UL, 40)),
    Publish(PublishDoneNotice(0UL, done)),
  ])
}

///|
test "PUBLISH_DONE drain timer releases a mismatched Stream Count" {
  let subscriber = early_subscriber_pending({
    ..SessionConfig::default(),
    publish_done_drain_timeout_ms: 100UL,
  })
  ignore(subscriber.receive(Clock(0UL)))
  ignore(subscriber.receive(StreamData(StreamId(30), early_subscribe_ok(1))))
  ignore(subscriber.take_notices())
  let done = @protocol.PublishDoneMessage::{
    code: 2UL,
    stream_count: 2UL,
    reason: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(30), @protocol.encode_publish_done(done).unwrap()),
    ),
    Ok([SendFin(StreamId(30), b"")]),
  )
  assert_eq(subscriber.take_notices(), [])
  assert_eq(subscriber.next_deadline_ms(), Some(100UL))
  assert_eq(subscriber.receive(Clock(99UL)), Ok([]))
  assert_eq(subscriber.take_notices(), [])
  assert_eq(subscriber.receive(Clock(100UL)), Ok([]))
  assert_eq(subscriber.take_notices(), [Publish(PublishDoneNotice(0UL, done))])
  assert_eq(subscriber.next_deadline_ms(), None)
}

///|
test "PUBLISH_DONE drain timer uses subscription delivery timeouts over the fallback" {
  let subscriber = early_subscriber_pending({
    ..SessionConfig::default(),
    publish_done_drain_timeout_ms: 100UL,
  })
  ignore(subscriber.receive(Clock(0UL)))
  let response = @protocol.encode_subscribe_ok({
    track_alias: 1UL,
    parameters: [],
    properties: track_timeout_properties(0UL, 500UL),
  }).unwrap()
  ignore(subscriber.receive(StreamData(StreamId(30), response)))
  ignore(subscriber.take_notices())
  let done = @protocol.PublishDoneMessage::{
    code: 2UL,
    stream_count: 1UL,
    reason: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(30), @protocol.encode_publish_done(done).unwrap()),
    ),
    Ok([SendFin(StreamId(30), b"")]),
  )
  assert_eq(subscriber.next_deadline_ms(), Some(500UL))
  assert_eq(subscriber.receive(Clock(499UL)), Ok([]))
  assert_eq(subscriber.take_notices(), [])
  assert_eq(subscriber.receive(Clock(500UL)), Ok([]))
  assert_eq(subscriber.take_notices(), [Publish(PublishDoneNotice(0UL, done))])
}

///|
test "PUBLISH_DONE drain timer stops remaining streams after expiry" {
  let subscriber = early_subscriber_pending({
    ..SessionConfig::default(),
    publish_done_drain_timeout_ms: 100UL,
  })
  ignore(subscriber.receive(Clock(0UL)))
  ignore(subscriber.receive(StreamData(StreamId(30), early_subscribe_ok(1))))
  ignore(subscriber.take_notices())
  subscriber_start_stream(subscriber, 40)
  let header = subscriber_header(0UL, true)
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(40), @protocol.encode_subgroup_header(header)),
    ),
    Ok([]),
  )
  let done = @protocol.PublishDoneMessage::{
    code: 2UL,
    stream_count: 2UL,
    reason: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(30), @protocol.encode_publish_done(done).unwrap()),
    ),
    Ok([SendFin(StreamId(30), b"")]),
  )
  assert_eq(subscriber.take_notices(), [])
  assert_eq(
    subscriber.receive(Clock(100UL)),
    Ok([StopReceiving(StreamId(40), 2UL)]),
  )
  assert_eq(subscriber.take_notices(), [Publish(PublishDoneNotice(0UL, done))])
}

///|
test "zero PUBLISH_DONE drain timeout disables the fallback timer" {
  let subscriber = early_subscriber_pending({
    ..SessionConfig::default(),
    publish_done_drain_timeout_ms: 0UL,
  })
  ignore(subscriber.receive(Clock(0UL)))
  ignore(subscriber.receive(StreamData(StreamId(30), early_subscribe_ok(1))))
  ignore(subscriber.take_notices())
  let done = @protocol.PublishDoneMessage::{
    code: 2UL,
    stream_count: 1UL,
    reason: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(30), @protocol.encode_publish_done(done).unwrap()),
    ),
    Ok([SendFin(StreamId(30), b"")]),
  )
  assert_eq(subscriber.next_deadline_ms(), None)
  assert_eq(subscriber.receive(Clock(100000UL)), Ok([]))
  assert_eq(subscriber.take_notices(), [])
}

///|
test "PUBLISH_DONE drain timer arms on the first Clock event" {
  let subscriber = early_subscriber_pending({
    ..SessionConfig::default(),
    publish_done_drain_timeout_ms: 100UL,
  })
  ignore(subscriber.receive(StreamData(StreamId(30), early_subscribe_ok(1))))
  ignore(subscriber.take_notices())
  let done = @protocol.PublishDoneMessage::{
    code: 2UL,
    stream_count: 1UL,
    reason: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(30), @protocol.encode_publish_done(done).unwrap()),
    ),
    Ok([SendFin(StreamId(30), b"")]),
  )
  assert_eq(subscriber.next_deadline_ms(), None)
  assert_eq(subscriber.receive(Clock(40UL)), Ok([]))
  assert_eq(subscriber.next_deadline_ms(), Some(140UL))
  assert_eq(subscriber.receive(Clock(139UL)), Ok([]))
  assert_eq(subscriber.take_notices(), [])
  assert_eq(subscriber.receive(Clock(140UL)), Ok([]))
  assert_eq(subscriber.take_notices(), [Publish(PublishDoneNotice(0UL, done))])
}
