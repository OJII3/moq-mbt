///|
test "prior group gap: valid gap is accepted and delivered" {
  let subscriber = subscriber_started()
  let datagram = mt_datagram(
    1UL,
    3UL,
    0UL,
    mt_varint_property(0x3cUL, 1UL),
    b"a",
  )
  assert_eq(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(datagram).unwrap()),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Datagram(ObjectDatagramReceivedNotice(0, subscriber_track(), datagram)),
  ])
}

///|
test "prior group gap: gap larger than the group ID is malformed" {
  let subscriber = subscriber_started()
  let header = mt_header(1UL, 1UL, Zero, None, false, true)
  ignore(subscriber.receive(InboundStreamStarted(StreamId(40), Unidirectional)))
  ignore(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subgroup_header(header) +
        mt_raw_subgroup_frame(0UL, mt_varint_property(0x3cUL, 2UL), b"x"),
      ),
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
          InvalidPriorGroupIdGap,
        ),
      ),
    ),
  )
  assert_false(mt_has_object_notice(notices))
}

///|
test "prior group gap: different gap values in one group are malformed" {
  let subscriber = subscriber_started()
  let first = mt_datagram(1UL, 5UL, 0UL, mt_varint_property(0x3cUL, 1UL), b"a")
  assert_eq(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(first).unwrap()),
    ),
    Ok([]),
  )
  ignore(subscriber.take_notices())
  let second = mt_datagram(1UL, 5UL, 1UL, mt_varint_property(0x3cUL, 2UL), b"b")
  ignore(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(second).unwrap()),
    ),
  )
  let notices = subscriber.take_notices()
  assert_true(
    notices.contains(
      Track(
        MalformedSubscriptionTrackNotice(
          0,
          subscriber_track(),
          InvalidPriorGroupIdGap,
        ),
      ),
    ),
  )
  assert_false(mt_has_datagram_notice(notices))
}

///|
test "prior group gap: same gap value in one group is allowed" {
  let subscriber = subscriber_started()
  let first = mt_datagram(1UL, 5UL, 0UL, mt_varint_property(0x3cUL, 1UL), b"a")
  let second = mt_datagram(1UL, 5UL, 1UL, mt_varint_property(0x3cUL, 1UL), b"b")
  assert_eq(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(first).unwrap()),
    ),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(second).unwrap()),
    ),
    Ok([]),
  )
  let notices = subscriber.take_notices()
  assert_eq(notices.length(), 2)
  assert_true(mt_has_datagram_notice(notices))
}

///|
test "prior group gap: gap covering a previously received group is malformed" {
  let subscriber = subscriber_started()
  let earlier = mt_datagram(1UL, 2UL, 0UL, b"", b"a")
  assert_eq(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(earlier).unwrap()),
    ),
    Ok([]),
  )
  ignore(subscriber.take_notices())
  let later = mt_datagram(1UL, 4UL, 0UL, mt_varint_property(0x3cUL, 2UL), b"b")
  ignore(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(later).unwrap()),
    ),
  )
  let notices = subscriber.take_notices()
  assert_true(
    notices.contains(
      Track(
        MalformedSubscriptionTrackNotice(
          0,
          subscriber_track(),
          InvalidPriorGroupIdGap,
        ),
      ),
    ),
  )
}

///|
test "prior group gap: group ID within a previously communicated gap is malformed" {
  let subscriber = subscriber_started()
  let earlier = mt_datagram(
    1UL,
    4UL,
    0UL,
    mt_varint_property(0x3cUL, 2UL),
    b"a",
  )
  assert_eq(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(earlier).unwrap()),
    ),
    Ok([]),
  )
  ignore(subscriber.take_notices())
  let later = mt_datagram(1UL, 2UL, 0UL, b"", b"b")
  ignore(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(later).unwrap()),
    ),
  )
  let notices = subscriber.take_notices()
  assert_true(
    notices.contains(
      Track(
        MalformedSubscriptionTrackNotice(
          0,
          subscriber_track(),
          InvalidPriorGroupIdGap,
        ),
      ),
    ),
  )
}

///|
test "prior object gap: gap larger than the object ID is malformed" {
  let subscriber = subscriber_started()
  let header = mt_header(1UL, 2UL, Zero, None, false, true)
  ignore(subscriber.receive(InboundStreamStarted(StreamId(40), Unidirectional)))
  ignore(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subgroup_header(header) +
        mt_raw_subgroup_frame(1UL, mt_varint_property(0x3eUL, 2UL), b"x"),
      ),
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
          InvalidPriorObjectIdGap,
        ),
      ),
    ),
  )
}

///|
test "prior object gap: gap covering a previously received object is malformed" {
  let subscriber = subscriber_started()
  let earlier = mt_datagram(1UL, 2UL, 0UL, b"", b"a")
  assert_eq(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(earlier).unwrap()),
    ),
    Ok([]),
  )
  ignore(subscriber.take_notices())
  let later = mt_datagram(1UL, 2UL, 2UL, mt_varint_property(0x3eUL, 2UL), b"b")
  ignore(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(later).unwrap()),
    ),
  )
  let notices = subscriber.take_notices()
  assert_true(
    notices.contains(
      Track(
        MalformedSubscriptionTrackNotice(
          0,
          subscriber_track(),
          InvalidPriorObjectIdGap,
        ),
      ),
    ),
  )
}

///|
test "prior object gap: object within a previously communicated gap is malformed" {
  let subscriber = subscriber_started()
  let earlier = mt_datagram(
    1UL,
    2UL,
    4UL,
    mt_varint_property(0x3eUL, 2UL),
    b"a",
  )
  assert_eq(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(earlier).unwrap()),
    ),
    Ok([]),
  )
  ignore(subscriber.take_notices())
  let later = mt_datagram(1UL, 2UL, 2UL, b"", b"b")
  ignore(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(later).unwrap()),
    ),
  )
  let notices = subscriber.take_notices()
  assert_true(
    notices.contains(
      Track(
        MalformedSubscriptionTrackNotice(
          0,
          subscriber_track(),
          InvalidPriorObjectIdGap,
        ),
      ),
    ),
  )
}

///|
test "prior gap inside immutable properties is validated identically" {
  let subscriber = subscriber_started()
  let earlier = mt_datagram(
    1UL,
    4UL,
    0UL,
    mt_immutable(mt_varint_property(0x3cUL, 2UL)),
    b"a",
  )
  assert_eq(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(earlier).unwrap()),
    ),
    Ok([]),
  )
  ignore(subscriber.take_notices())
  let later = mt_datagram(1UL, 2UL, 0UL, b"", b"b")
  ignore(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(later).unwrap()),
    ),
  )
  let notices = subscriber.take_notices()
  assert_true(
    notices.contains(
      Track(
        MalformedSubscriptionTrackNotice(
          0,
          subscriber_track(),
          InvalidPriorGroupIdGap,
        ),
      ),
    ),
  )
}

///|
test "prior gap in Track Properties cancels the subscription" {
  let client = subscriber_pending()
  let payload = @protocol.encode_vi64(1UL) +
    @protocol.encode_vi64(0UL) +
    mt_varint_property(0x3cUL, 1UL)
  let actions = client
    .receive(StreamData(StreamId(30), mt_control_frame(0x04UL, payload)))
    .unwrap()
  assert_eq(actions, [
    AbortSend(StreamId(30), 18UL),
    StopReceiving(StreamId(30), 18UL),
  ])
  assert_eq(client.state(), Active)
  let notices = client.take_notices()
  assert_true(
    notices.contains(
      Track(
        MalformedSubscriptionTrackNotice(
          0,
          subscriber_track(),
          InvalidPriorGroupIdGap,
        ),
      ),
    ),
  )
}

///|
test "prior gap: FETCH range end does not make a later object malformed" {
  let client = client_session_ready()
  let track = client_track(b"video")
  let subscription_id = mt_establish(client, track, 30, 1UL)
  let start = @protocol.FetchLocation::{ group: 1UL, object: 0UL, }
  let end = @protocol.FetchLocation::{ group: 2UL, object: 0UL, }
  let (fetch_id, _) = client.fetch_track(track, start, end, []).unwrap()
  ignore(client.receive(StreamOpened(Request(fetch_id), StreamId(20))))
  ignore(client.take_notices())
  let fetch_ok = @protocol.FetchOkMessage::{
    end_of_track: 0,
    end_location: { group: 1UL, object: 9UL, },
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
  ignore(
    client.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_fetch_header({ request_id: fetch_id.to_uint64(), }) +
        encode_fetch_range_end(1UL, 5UL, EndOfNonExistentRange),
      ),
    ),
  )
  ignore(client.take_notices())
  let datagram = mt_datagram(1UL, 1UL, 5UL, b"", b"x")
  assert_eq(
    client.receive(
      DatagramReceived(@protocol.encode_object_datagram(datagram).unwrap()),
    ),
    Ok([]),
  )
  let notices = client.take_notices()
  assert_true(
    notices.contains(
      Datagram(ObjectDatagramReceivedNotice(subscription_id, track, datagram)),
    ),
  )
  assert_eq(client.state(), Active)
}

///|
test "prior gap: malformed gap in FETCH object cancels fetch and subscription" {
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
        mt_raw_fetch_frame(1UL, 1UL, 128, mt_varint_property(0x3eUL, 2UL), b"x"),
      ),
    )
    .unwrap()
  assert_true(actions.contains(StopReceiving(StreamId(40), 18UL)))
  assert_true(actions.contains(AbortSend(StreamId(30), 18UL)))
  assert_eq(client.state(), Active)
  let notices = client.take_notices()
  assert_true(
    notices.contains(
      Track(MalformedFetchTrackNotice(fetch_id, track, InvalidPriorObjectIdGap)),
    ),
  )
  assert_true(
    notices.contains(
      Subscribe(LocalSubscriptionEndedNotice(subscription_id, 30, track)),
    ),
  )
}
