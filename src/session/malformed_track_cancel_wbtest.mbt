///|
test "malformed track: malformed datagram properties cancel only that track" {
  let client = client_session_ready()
  let video = client_track(b"video")
  let audio = client_track(b"audio")
  let video_id = mt_establish(client, video, 30, 1UL)
  let audio_id = mt_establish(client, audio, 32, 2UL)
  let actions = client
    .receive(
      DatagramReceived(
        mt_raw_datagram(1UL, 7UL, 0UL, mt_nested_immutable(), b"x"),
      ),
    )
    .unwrap()
  assert_true(actions.contains(AbortSend(StreamId(30), 18UL)))
  assert_true(actions.contains(StopReceiving(StreamId(30), 18UL)))
  assert_eq(client.state(), Active)
  let notices = client.take_notices()
  assert_true(
    notices.contains(
      Track(
        MalformedSubscriptionTrackNotice(
          video_id,
          video,
          InvalidImmutableProperties,
        ),
      ),
    ),
  )
  assert_true(
    notices.contains(
      Subscribe(LocalSubscriptionEndedNotice(video_id, 30, video)),
    ),
  )
  assert_false(mt_has_datagram_notice(notices))
  assert_false(
    client.requests.track_request(audio_id).unwrap().core.lifetime.cancelled,
  )
  let valid = mt_datagram(2UL, 7UL, 0UL, b"", b"ok")
  assert_eq(
    client.receive(
      DatagramReceived(@protocol.encode_object_datagram(valid).unwrap()),
    ),
    Ok([]),
  )
  let later = client.take_notices()
  assert_true(mt_has_datagram_notice(later))
}

///|
test "malformed track: malformed subgroup properties cancel the subscription" {
  let subscriber = subscriber_started()
  let header = mt_header(1UL, 7UL, Zero, None, false, true)
  ignore(subscriber.receive(InboundStreamStarted(StreamId(40), Unidirectional)))
  let actions = subscriber
    .receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subgroup_header(header) +
        mt_raw_subgroup_frame(0UL, mt_duplicate_immutable(), b"x"),
      ),
    )
    .unwrap()
  assert_true(actions.contains(AbortSend(StreamId(30), 18UL)))
  assert_true(actions.contains(StopReceiving(StreamId(40), 18UL)))
  assert_eq(subscriber.state(), Active)
  let notices = subscriber.take_notices()
  assert_true(
    notices.contains(
      Track(
        MalformedSubscriptionTrackNotice(
          0,
          subscriber_track(),
          InvalidImmutableProperties,
        ),
      ),
    ),
  )
  assert_false(mt_has_object_notice(notices))
}

///|
test "malformed track: malformed fetch object properties cancel the fetch and subscription" {
  let client = client_session_ready()
  let track = client_track(b"archive")
  let subscription_id = mt_establish(client, track, 30, 1UL)
  let start = @protocol.FetchLocation::{ group: 1UL, object: 0UL, }
  let end = @protocol.FetchLocation::{ group: 2UL, object: 0UL, }
  let (fetch_id, _) = client.fetch_track(track, start, end, []).unwrap()
  ignore(client.receive(StreamOpened(Request(fetch_id), StreamId(20))))
  ignore(client.take_notices())
  let fetch_ok = @protocol.FetchOkMessage::{
    end_of_track: 0,
    end_location: { group: 2UL, object: 0UL, },
    parameters: [],
    track_properties: b"",
  }
  ignore(
    client.receive(
      StreamData(StreamId(20), @protocol.encode_fetch_ok(fetch_ok).unwrap()),
    ),
  )
  ignore(client.take_notices())
  ignore(client.receive(InboundStreamStarted(StreamId(40), Unidirectional)))
  let actions = client
    .receive(
      StreamData(
        StreamId(40),
        @protocol.encode_fetch_header({ request_id: fetch_id.to_uint64(), }) +
        mt_raw_fetch_frame(1UL, 0UL, 128, mt_nested_immutable(), b"x"),
      ),
    )
    .unwrap()
  assert_true(actions.contains(StopReceiving(StreamId(40), 18UL)))
  assert_true(actions.contains(AbortSend(StreamId(30), 18UL)))
  assert_eq(client.state(), Active)
  let notices = client.take_notices()
  assert_true(
    notices.contains(
      Track(
        MalformedFetchTrackNotice(fetch_id, track, InvalidImmutableProperties),
      ),
    ),
  )
  assert_true(
    notices.contains(
      Subscribe(LocalSubscriptionEndedNotice(subscription_id, 30, track)),
    ),
  )
  assert_true(
    notices.contains(Fetch(LocalFetchCancelledNotice(fetch_id, 18UL))),
  )
}

///|
test "malformed track: late objects after cancellation are discarded" {
  let subscriber = subscriber_started()
  ignore(
    subscriber.receive(
      DatagramReceived(
        mt_raw_datagram(1UL, 7UL, 0UL, mt_nested_immutable(), b"x"),
      ),
    ),
  )
  ignore(subscriber.take_notices())
  assert_eq(
    subscriber.receive(
      DatagramReceived(
        @protocol.encode_object_datagram(
          mt_datagram(1UL, 7UL, 1UL, b"", b"later"),
        ).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [])
  assert_eq(subscriber.state(), Active)
}

///|
test "malformed track: early malformed datagram is handled on drain" {
  let subscriber = subscriber_pending()
  let malformed = mt_raw_datagram(7UL, 7UL, 0UL, mt_nested_immutable(), b"x")
  assert_eq(subscriber.receive(DatagramReceived(malformed)), Ok([]))
  assert_eq(subscriber.take_notices(), [])
  let actions = subscriber
    .receive(
      StreamData(
        StreamId(30),
        @protocol.encode_subscribe_ok({
          track_alias: 7UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    )
    .unwrap()
  assert_true(actions.contains(AbortSend(StreamId(30), 18UL)))
  assert_eq(subscriber.state(), Active)
  let notices = subscriber.take_notices()
  assert_true(
    notices.contains(
      Track(
        MalformedSubscriptionTrackNotice(
          0,
          subscriber_track(),
          InvalidImmutableProperties,
        ),
      ),
    ),
  )
}

///|
test "malformed track: malformed PUBLISH track properties cancel the publication stream" {
  let server = server_session_ready()
  ignore(server.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  ignore(server.take_notices())
  let actions = server
    .receive(
      StreamData(
        StreamId(40),
        mt_control_frame(
          0x1dUL,
          mt_publish_payload(
            2UL,
            client_track(b"video"),
            1UL,
            mt_nested_immutable(),
          ),
        ),
      ),
    )
    .unwrap()
  assert_true(actions.contains(AbortSend(StreamId(40), 18UL)))
  assert_true(actions.contains(StopReceiving(StreamId(40), 18UL)))
  assert_eq(server.state(), Active)
  let notices = server.take_notices()
  assert_true(
    notices.contains(
      Track(
        MalformedSubscriptionTrackNotice(
          2,
          client_track(b"video"),
          InvalidImmutableProperties,
        ),
      ),
    ),
  )
}

///|
test "malformed track: peer publication is ended with MALFORMED_TRACK" {
  let server = server_session_ready()
  ignore(server.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  ignore(server.take_notices())
  ignore(
    server.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_publish({
          request_id: 2UL,
          track: client_track(b"video"),
          track_alias: 1UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
  )
  ignore(server.take_notices())
  ignore(server.accept_publication(InboundRequest::new(2UL, 40)))
  ignore(server.take_notices())
  let actions = server
    .receive(
      DatagramReceived(
        mt_raw_datagram(1UL, 7UL, 0UL, mt_nested_immutable(), b"x"),
      ),
    )
    .unwrap()
  assert_true(actions.contains(StopReceiving(StreamId(40), 18UL)))
  assert_eq(server.state(), Active)
  let notices = server.take_notices()
  assert_true(
    notices.contains(
      Track(
        MalformedSubscriptionTrackNotice(
          2,
          client_track(b"video"),
          InvalidImmutableProperties,
        ),
      ),
    ),
  )
  assert_true(
    notices.contains(
      Publish(PeerPublicationEndedNotice(InboundRequest::new(2UL, 40))),
    ),
  )
}

///|
test "malformed track: mandatory track property as immutable object property is malformed" {
  let subscriber = subscriber_started()
  let properties = mt_immutable(mt_varint_property(0x4000UL, 1UL))
  ignore(
    subscriber.receive(
      DatagramReceived(mt_raw_datagram(1UL, 7UL, 0UL, properties, b"x")),
    ),
  )
  assert_eq(subscriber.state(), Active)
  let notices = subscriber.take_notices()
  assert_true(
    notices.contains(
      Track(
        MalformedSubscriptionTrackNotice(
          0,
          subscriber_track(),
          InvalidObjectProperties,
        ),
      ),
    ),
  )
  assert_false(mt_has_datagram_notice(notices))
}

///|
test "malformed track: validation entries are evicted past the configured bound" {
  let config = {
    ..SessionConfig::default(),
    max_track_validation_entries: 1UL,
  }
  let subscriber = client_session_ready(config~)
  ignore(subscriber.subscribe_track(subscriber_track()).unwrap())
  ignore(subscriber.take_notices())
  ignore(subscriber.receive(StreamOpened(Request(0), StreamId(30))))
  ignore(subscriber.take_notices())
  ignore(
    subscriber.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_subscribe_ok({
          track_alias: 1UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
  )
  ignore(subscriber.take_notices())
  let first = mt_datagram(1UL, 7UL, 0UL, b"", b"a")
  assert_eq(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(first).unwrap()),
    ),
    Ok([]),
  )
  assert_true(subscriber.track_validation_entries() <= 1UL)
  assert_eq(
    subscriber.buffer_counter.bytes,
    subscriber.track_validation_entries() * session_retained_entry_cost,
  )
  ignore(subscriber.take_notices())
  let second = mt_datagram(1UL, 7UL, 1UL, b"", b"b")
  assert_eq(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(second).unwrap()),
    ),
    Ok([]),
  )
  assert_true(subscriber.track_validation_entries() <= 1UL)
  let notices = subscriber.take_notices()
  assert_true(mt_has_datagram_notice(notices))
  let duplicate = mt_datagram(1UL, 7UL, 0UL, b"", b"c")
  assert_eq(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(duplicate).unwrap()),
    ),
    Ok([]),
  )
  assert_true(subscriber.track_validation_entries() <= 1UL)
  assert_eq(
    subscriber.buffer_counter.bytes,
    subscriber.track_validation_entries() * session_retained_entry_cost,
  )
  let notices = subscriber.take_notices()
  assert_true(mt_has_datagram_notice(notices))
  assert_eq(subscriber.state(), Active)
}

///|
test "non-property decode errors still close the session" {
  let subscriber = subscriber_started()
  assert_eq(
    subscriber.receive(DatagramReceived(b"\x0c\x01")),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_eq(subscriber.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(3UL, b""))),
  ])
}

///|
test "malformed track: early malformed datagram drain releases all held early bytes" {
  let subscriber = subscriber_pending()
  let malformed = mt_raw_datagram(7UL, 7UL, 0UL, mt_nested_immutable(), b"x")
  let held = @protocol.encode_object_datagram(
    mt_datagram(7UL, 7UL, 1UL, b"", b"ok"),
  ).unwrap()
  assert_eq(subscriber.receive(DatagramReceived(malformed)), Ok([]))
  assert_eq(subscriber.receive(DatagramReceived(held)), Ok([]))
  assert_eq(subscriber.objects.early.datagram_count, 2UL)
  assert_true(subscriber.buffer_counter.bytes > 0UL)
  let actions = subscriber
    .receive(StreamData(StreamId(30), early_subscribe_ok(7UL)))
    .unwrap()
  assert_true(actions.contains(AbortSend(StreamId(30), 18UL)))
  assert_eq(subscriber.state(), Active)
  assert_eq(subscriber.objects.early.datagram_count, 0UL)
  assert_true(subscriber.objects.early.datagrams.is_empty())
  assert_eq(subscriber.track_validation_entries(), 0UL)
  assert_eq(subscriber.buffer_counter.bytes, 0UL)
  let notices = subscriber.take_notices()
  assert_true(
    notices.contains(
      Track(
        MalformedSubscriptionTrackNotice(
          0,
          subscriber_track(),
          InvalidImmutableProperties,
        ),
      ),
    ),
  )
  assert_false(mt_has_datagram_notice(notices))
}

///|
test "malformed track: malformed SUBSCRIBE_OK track properties clear the response buffer" {
  let client = subscriber_pending()
  let payload = @protocol.encode_vi64(1UL) +
    @protocol.encode_vi64(0UL) +
    mt_nested_immutable()
  let actions = client
    .receive(StreamData(StreamId(30), mt_control_frame(0x04UL, payload)))
    .unwrap()
  assert_eq(actions, [
    AbortSend(StreamId(30), 18UL),
    StopReceiving(StreamId(30), 18UL),
  ])
  assert_eq(client.state(), Active)
  let request = client.requests.track_request(RequestId(0UL)).unwrap()
  assert_true(request.core.response_buffer.is_empty())
  assert_eq(client.track_validation_entries(), 0UL)
  assert_eq(client.buffer_counter.bytes, 0UL)
  let notices = client.take_notices()
  assert_true(
    notices.contains(
      Track(
        MalformedSubscriptionTrackNotice(
          0,
          subscriber_track(),
          InvalidImmutableProperties,
        ),
      ),
    ),
  )
}

///|
test "malformed track: malformed FETCH_OK track properties clear the response buffer" {
  let client = client_session_ready()
  let track = client_track(b"archive")
  let subscription_id = mt_establish(client, track, 30, 1UL)
  let start = @protocol.FetchLocation::{ group: 1UL, object: 0UL, }
  let end = @protocol.FetchLocation::{ group: 2UL, object: 0UL, }
  let (fetch_id, _) = client.fetch_track(track, start, end, []).unwrap()
  ignore(client.receive(StreamOpened(Request(fetch_id), StreamId(20))))
  ignore(client.take_notices())
  let payload = b"\x00" +
    @protocol.encode_vi64(2UL) +
    @protocol.encode_vi64(0UL) +
    @protocol.encode_vi64(0UL) +
    mt_nested_immutable()
  let actions = client
    .receive(StreamData(StreamId(20), mt_control_frame(0x18UL, payload)))
    .unwrap()
  assert_true(actions.contains(AbortSend(StreamId(20), 18UL)))
  assert_true(actions.contains(StopReceiving(StreamId(20), 18UL)))
  assert_true(actions.contains(AbortSend(StreamId(30), 18UL)))
  assert_eq(client.state(), Active)
  let fetch = client.requests.fetch_record(fetch_id).unwrap()
  assert_true(fetch.core.response_buffer.is_empty())
  assert_eq(client.track_validation_entries(), 0UL)
  assert_eq(client.buffer_counter.bytes, 0UL)
  let notices = client.take_notices()
  assert_true(
    notices.contains(
      Track(
        MalformedFetchTrackNotice(fetch_id, track, InvalidImmutableProperties),
      ),
    ),
  )
  assert_true(
    notices.contains(Fetch(LocalFetchCancelledNotice(fetch_id, 18UL))),
  )
  assert_true(
    notices.contains(
      Subscribe(LocalSubscriptionEndedNotice(subscription_id, 30, track)),
    ),
  )
}

///|
test "malformed track: malformed early datagram for a pending inbound PUBLISH is held" {
  let server = server_session_ready()
  let track = client_track(b"video")
  ignore(server.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  ignore(server.take_notices())
  ignore(
    server.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_publish({
          request_id: 2UL,
          track,
          track_alias: 1UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
  )
  ignore(server.take_notices())
  let malformed = mt_raw_datagram(1UL, 7UL, 0UL, mt_nested_immutable(), b"x")
  assert_eq(server.receive(DatagramReceived(malformed)), Ok([]))
  assert_eq(server.state(), Active)
  assert_eq(server.objects.early.datagram_count, 1UL)
  assert_eq(server.take_notices(), [])
  let ok = @protocol.RequestOkMessage::{ parameters: [], properties: b"", }
  let actions = server
    .accept_publication(InboundRequest::new(2UL, 40), response=ok)
    .unwrap()
  assert_true(actions.contains(StopReceiving(StreamId(40), 18UL)))
  assert_eq(server.state(), Active)
  assert_eq(server.objects.early.datagram_count, 0UL)
  let notices = server.take_notices()
  assert_true(
    notices.contains(
      Publish(PeerPublicationAcceptedNotice(InboundRequest::new(2UL, 40))),
    ),
  )
  assert_true(
    notices.contains(
      Track(
        MalformedSubscriptionTrackNotice(2, track, InvalidImmutableProperties),
      ),
    ),
  )
}

///|
test "malformed track: malformed PUBLISH on an owned peer stream closes the session" {
  let server = server_session_ready()
  let track = client_track(b"video")
  let (publisher, _) = server.register_published_track(track).unwrap()
  let stream = StreamId(40)
  ignore(server.receive(InboundStreamStarted(stream, Bidirectional)))
  ignore(
    server.receive(
      StreamData(
        stream,
        @protocol.encode_subscribe({ request_id: 2UL, track, parameters: [], }).unwrap(),
      ),
    ),
  )
  ignore(server.take_notices())
  ignore(
    server
    .accept_subscription(
      InboundRequest::new(2UL, stream),
      publisher=Some(publisher),
    )
    .unwrap(),
  )
  ignore(server.take_notices())
  let actions = server
    .receive(
      StreamData(
        stream,
        mt_control_frame(
          0x1dUL,
          mt_publish_payload(4UL, track, 9UL, mt_nested_immutable()),
        ),
      ),
    )
    .unwrap()
  assert_true(actions.contains(CloseConnection(3UL, b"")))
  assert_eq(server.state(), Closed)
  let notices = server.take_notices()
  let mut track_notice = false
  for notice in notices {
    if notice is Track(_) {
      track_notice = true
    }
  }
  assert_false(track_notice)
}
