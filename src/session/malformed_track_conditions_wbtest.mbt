///|
test "malformed track: subgroup priority mismatch cancels only that track" {
  let subscriber = subscriber_started()
  let header_a = mt_header(1UL, 7UL, Zero, Some(1), false, false)
  ignore(subscriber.receive(InboundStreamStarted(StreamId(40), Unidirectional)))
  ignore(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subgroup_stream(header_a, [subscriber_frame(0, b"a")]).unwrap(),
      ),
    ),
  )
  ignore(subscriber.take_notices())
  let header_b = mt_header(1UL, 7UL, Zero, Some(2), false, false)
  ignore(subscriber.receive(InboundStreamStarted(StreamId(41), Unidirectional)))
  let actions = subscriber
    .receive(
      StreamData(
        StreamId(41),
        @protocol.encode_subgroup_stream(header_b, [subscriber_frame(1, b"b")]).unwrap(),
      ),
    )
    .unwrap()
  assert_true(actions.contains(AbortSend(StreamId(30), 18UL)))
  assert_true(actions.contains(StopReceiving(StreamId(30), 18UL)))
  assert_true(actions.contains(StopReceiving(StreamId(41), 18UL)))
  assert_eq(subscriber.state(), Active)
  let notices = subscriber.take_notices()
  assert_true(
    notices.contains(
      Track(
        MalformedSubscriptionTrackNotice(
          0,
          subscriber_track(),
          SubgroupPriorityMismatch(7UL, 0UL),
        ),
      ),
    ),
  )
  assert_true(
    notices.contains(
      Subscribe(LocalSubscriptionEndedNotice(0, 30, subscriber_track())),
    ),
  )
  assert_false(mt_has_object_notice(notices))
}

///|
test "malformed track: object past subgroup final cancels the subscription" {
  let subscriber = subscriber_started()
  let header = mt_header(1UL, 7UL, Zero, None, false, false)
  ignore(subscriber.receive(InboundStreamStarted(StreamId(40), Unidirectional)))
  ignore(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subgroup_stream(header, [
          subscriber_frame(0, b"a"),
          subscriber_frame(1, b"b"),
        ]).unwrap(),
      ),
    ),
  )
  ignore(subscriber.receive(InboundStreamFinished(StreamId(40))))
  ignore(subscriber.take_notices())
  ignore(subscriber.receive(InboundStreamStarted(StreamId(41), Unidirectional)))
  let actions = subscriber
    .receive(
      StreamData(
        StreamId(41),
        @protocol.encode_subgroup_stream(header, [subscriber_frame(2, b"c")]).unwrap(),
      ),
    )
    .unwrap()
  assert_true(actions.contains(StopReceiving(StreamId(41), 18UL)))
  assert_eq(subscriber.state(), Active)
  let notices = subscriber.take_notices()
  assert_true(
    notices.contains(
      Track(
        MalformedSubscriptionTrackNotice(
          0,
          subscriber_track(),
          ObjectIdPastSubgroupFinal(7UL, 0UL, 2UL),
        ),
      ),
    ),
  )
  assert_false(mt_has_object_notice(notices))
}

///|
test "malformed track: subgroup final mismatch is detected at FIN" {
  let subscriber = subscriber_started()
  let header = mt_header(1UL, 7UL, Zero, None, false, false)
  ignore(subscriber.receive(InboundStreamStarted(StreamId(40), Unidirectional)))
  ignore(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subgroup_stream(header, [
          subscriber_frame(0, b"a"),
          subscriber_frame(1, b"b"),
          subscriber_frame(2, b"c"),
        ]).unwrap(),
      ),
    ),
  )
  ignore(subscriber.receive(InboundStreamFinished(StreamId(40))))
  ignore(subscriber.take_notices())
  ignore(subscriber.receive(InboundStreamStarted(StreamId(41), Unidirectional)))
  ignore(
    subscriber.receive(
      StreamData(
        StreamId(41),
        @protocol.encode_subgroup_stream(header, [subscriber_frame(0, b"a")]).unwrap(),
      ),
    ),
  )
  let actions = subscriber.receive(InboundStreamFinished(StreamId(41))).unwrap()
  assert_true(actions.contains(StopReceiving(StreamId(30), 18UL)))
  assert_eq(subscriber.state(), Active)
  let notices = subscriber.take_notices()
  assert_true(
    notices.contains(
      Track(
        MalformedSubscriptionTrackNotice(
          0,
          subscriber_track(),
          SubgroupFinalMismatch(7UL, 0UL, 2UL, 0UL),
        ),
      ),
    ),
  )
}

///|
test "malformed track: object past group final is rejected" {
  let subscriber = subscriber_started()
  let header = mt_header(1UL, 7UL, Zero, None, false, false)
  ignore(subscriber.receive(InboundStreamStarted(StreamId(40), Unidirectional)))
  ignore(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subgroup_stream(header, [
          { object_id: 0UL, status: EndOfGroup, properties: b"", payload: b"", },
        ]).unwrap(),
      ),
    ),
  )
  ignore(subscriber.receive(InboundStreamFinished(StreamId(40))))
  ignore(subscriber.take_notices())
  let header_other = mt_header(1UL, 7UL, Explicit(1UL), None, false, false)
  ignore(subscriber.receive(InboundStreamStarted(StreamId(41), Unidirectional)))
  let actions = subscriber
    .receive(
      StreamData(
        StreamId(41),
        @protocol.encode_subgroup_stream(header_other, [
          subscriber_frame(1, b"x"),
        ]).unwrap(),
      ),
    )
    .unwrap()
  assert_true(actions.contains(StopReceiving(StreamId(41), 18UL)))
  assert_eq(subscriber.state(), Active)
  let notices = subscriber.take_notices()
  assert_true(
    notices.contains(
      Track(
        MalformedSubscriptionTrackNotice(
          0,
          subscriber_track(),
          ObjectIdPastGroupFinal(7UL, 1UL),
        ),
      ),
    ),
  )
}

///|
test "malformed track: object past track final is rejected" {
  let subscriber = subscriber_started()
  let header = mt_header(1UL, 2UL, Zero, None, false, false)
  ignore(subscriber.receive(InboundStreamStarted(StreamId(40), Unidirectional)))
  ignore(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subgroup_stream(header, [
          { object_id: 5UL, status: EndOfTrack, properties: b"", payload: b"", },
        ]).unwrap(),
      ),
    ),
  )
  ignore(subscriber.receive(InboundStreamFinished(StreamId(40))))
  ignore(subscriber.take_notices())
  let header_other = mt_header(1UL, 2UL, Explicit(1UL), None, false, false)
  ignore(subscriber.receive(InboundStreamStarted(StreamId(41), Unidirectional)))
  let actions = subscriber
    .receive(
      StreamData(
        StreamId(41),
        @protocol.encode_subgroup_stream(header_other, [
          subscriber_frame(6, b"x"),
        ]).unwrap(),
      ),
    )
    .unwrap()
  assert_true(actions.contains(StopReceiving(StreamId(41), 18UL)))
  let notices = subscriber.take_notices()
  assert_true(
    notices.contains(
      Track(
        MalformedSubscriptionTrackNotice(
          0,
          subscriber_track(),
          ObjectIdPastTrackFinal(2UL, 6UL),
        ),
      ),
    ),
  )
}

///|
test "malformed track: duplicate object with different payload is rejected" {
  let subscriber = subscriber_started()
  let first = mt_datagram(1UL, 7UL, 0UL, b"", b"a")
  assert_eq(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(first).unwrap()),
    ),
    Ok([]),
  )
  ignore(subscriber.take_notices())
  let second = mt_datagram(1UL, 7UL, 0UL, b"", b"b")
  let actions = subscriber
    .receive(
      DatagramReceived(@protocol.encode_object_datagram(second).unwrap()),
    )
    .unwrap()
  assert_true(actions.contains(StopReceiving(StreamId(30), 18UL)))
  let notices = subscriber.take_notices()
  assert_true(
    notices.contains(
      Track(
        MalformedSubscriptionTrackNotice(
          0,
          subscriber_track(),
          DuplicateObjectDiffers(7UL, 0UL),
        ),
      ),
    ),
  )
  assert_false(mt_has_datagram_notice(notices))
}

///|
test "malformed track: identical duplicate object is allowed" {
  let subscriber = subscriber_started()
  let datagram = mt_datagram(1UL, 7UL, 0UL, b"", b"a")
  let wire = @protocol.encode_object_datagram(datagram).unwrap()
  assert_eq(subscriber.receive(DatagramReceived(wire)), Ok([]))
  assert_eq(subscriber.receive(DatagramReceived(wire)), Ok([]))
  let notices = subscriber.take_notices()
  assert_eq(notices.length(), 2)
  assert_true(mt_has_datagram_notice(notices))
  assert_eq(subscriber.state(), Active)
}

///|
test "malformed track: delivery mode change is rejected" {
  let subscriber = subscriber_started()
  let datagram = mt_datagram(1UL, 7UL, 0UL, b"", b"a")
  assert_eq(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(datagram).unwrap()),
    ),
    Ok([]),
  )
  ignore(subscriber.take_notices())
  let header = mt_header(1UL, 7UL, Zero, None, false, false)
  ignore(subscriber.receive(InboundStreamStarted(StreamId(40), Unidirectional)))
  ignore(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subgroup_stream(header, [subscriber_frame(0, b"a")]).unwrap(),
      ),
    ),
  )
  let notices = subscriber.take_notices()
  assert_true(
    notices.contains(
      Track(
        MalformedSubscriptionTrackNotice(
          0,
          subscriber_track(),
          DeliveryModeChanged(7UL, 0UL, Datagram, Subgroup),
        ),
      ),
    ),
  )
  assert_false(mt_has_object_notice(notices))
}

///|
test "malformed track: multiple frames in one chunk emit only frames before the trigger" {
  let subscriber = subscriber_started()
  let header = mt_header(1UL, 7UL, Zero, None, false, false)
  ignore(subscriber.receive(InboundStreamStarted(StreamId(40), Unidirectional)))
  let first = @protocol.SubgroupFrame::{
    object_id: 0UL,
    status: EndOfGroup,
    properties: b"",
    payload: b"",
  }
  let second = subscriber_frame(1, b"x")
  let actions = subscriber
    .receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subgroup_stream(header, [first, second]).unwrap(),
      ),
    )
    .unwrap()
  assert_true(actions.contains(StopReceiving(StreamId(40), 18UL)))
  let notices = subscriber.take_notices()
  assert_true(
    notices.contains(
      Object(ObjectReceivedNotice(0, 40, subscriber_track(), header, [first])),
    ),
  )
  assert_true(
    notices.contains(
      Track(
        MalformedSubscriptionTrackNotice(
          0,
          subscriber_track(),
          ObjectIdPastGroupFinal(7UL, 1UL),
        ),
      ),
    ),
  )
  assert_false(
    notices.contains(
      Object(
        ObjectReceivedNotice(0, 40, subscriber_track(), header, [first, second]),
      ),
    ),
  )
}
