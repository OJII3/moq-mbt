///|
test "track validation: entries respect max_track_validation_entries and buffer accounting" {
  let config = {
    ..SessionConfig::default(),
    max_track_validation_entries: 4UL,
  }
  let subscriber = client_session_ready(config~)
  ignore(mt_establish(subscriber, subscriber_track(), 30, 1UL))
  for i in 0..<20 {
    let datagram = mt_datagram(
      1UL,
      (i / 3).to_uint64(),
      (i % 3).to_uint64(),
      b"",
      b"payload",
    )
    assert_eq(
      subscriber.receive(
        DatagramReceived(@protocol.encode_object_datagram(datagram).unwrap()),
      ),
      Ok([]),
    )
    assert_true(subscriber.track_validation_entries() <= 4UL)
    assert_eq(
      subscriber.buffer_counter.bytes,
      subscriber.track_validation_entries() * session_retained_entry_cost,
    )
    ignore(subscriber.take_notices())
  }
  assert_eq(subscriber.state(), Active)
}

///|
test "track validation: duplicate objects and repeated prior gaps keep exact accounting" {
  let subscriber = subscriber_started()
  let gap = mt_varint_property(0x3cUL, 1UL)
  let first = mt_datagram(1UL, 5UL, 0UL, gap, b"a")
  assert_eq(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(first).unwrap()),
    ),
    Ok([]),
  )
  assert_eq(subscriber.track_validation_entries(), 5UL)
  assert_eq(subscriber.buffer_counter.bytes, 5UL * session_retained_entry_cost)
  ignore(subscriber.take_notices())
  assert_eq(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(first).unwrap()),
    ),
    Ok([]),
  )
  assert_eq(subscriber.track_validation_entries(), 5UL)
  assert_eq(subscriber.buffer_counter.bytes, 5UL * session_retained_entry_cost)
  ignore(subscriber.take_notices())
  let second = mt_datagram(1UL, 5UL, 1UL, gap, b"b")
  assert_eq(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(second).unwrap()),
    ),
    Ok([]),
  )
  assert_eq(subscriber.track_validation_entries(), 6UL)
  assert_eq(subscriber.buffer_counter.bytes, 6UL * session_retained_entry_cost)
}

///|
test "malformed track: duplicate object with a different Subgroup ID is rejected" {
  let subscriber = subscriber_started()
  let first_header = mt_header(1UL, 7UL, Explicit(1UL), None, false, false)
  subscriber_start_stream(subscriber, 40)
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subgroup_stream(first_header, [
          subscriber_frame(0, b"a"),
        ]).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(subscriber.take_notices())
  let second_header = mt_header(1UL, 7UL, Explicit(2UL), None, false, false)
  subscriber_start_stream(subscriber, 41)
  let actions = subscriber
    .receive(
      StreamData(
        StreamId(41),
        @protocol.encode_subgroup_stream(second_header, [
          subscriber_frame(0, b"a"),
        ]).unwrap(),
      ),
    )
    .unwrap()
  assert_true(actions.contains(AbortSend(StreamId(30), 18UL)))
  assert_true(actions.contains(StopReceiving(StreamId(41), 18UL)))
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
  assert_false(mt_has_object_notice(notices))
}

///|
test "malformed track: duplicate object with a different Priority is rejected" {
  let subscriber = subscriber_started()
  let first : @protocol.ObjectDatagram = {
    ..mt_datagram(1UL, 7UL, 0UL, b"", b"a"),
    publisher_priority: Some(5),
  }
  assert_eq(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(first).unwrap()),
    ),
    Ok([]),
  )
  ignore(subscriber.take_notices())
  let second : @protocol.ObjectDatagram = {
    ..mt_datagram(1UL, 7UL, 0UL, b"", b"a"),
    publisher_priority: Some(6),
  }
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
test "malformed track: malformed validation state cancels later objects without another notice" {
  let subscriber = subscriber_started()
  let state = subscriber.track_validation_state(subscriber_track())
  state.malformed = true
  let datagram = mt_datagram(1UL, 7UL, 0UL, b"", b"a")
  let actions = subscriber
    .receive(
      DatagramReceived(@protocol.encode_object_datagram(datagram).unwrap()),
    )
    .unwrap()
  assert_true(actions.contains(AbortSend(StreamId(30), 18UL)))
  assert_true(actions.contains(StopReceiving(StreamId(30), 18UL)))
  assert_eq(subscriber.state(), Active)
  let notices = subscriber.take_notices()
  assert_false(mt_has_datagram_notice(notices))
  let mut track_notice = false
  for notice in notices {
    if notice is Track(_) {
      track_notice = true
    }
  }
  assert_false(track_notice)
  assert_eq(subscriber.track_validation_entries(), 0UL)
  assert_eq(subscriber.buffer_counter.bytes, 0UL)
}

///|
test "malformed track: validation state prunes with a coexisting Publishing request and peer fill fetch" {
  let session = client_session_ready()
  let track = subscriber_track()
  let (publish_id, _) = session.publish_track(track, TrackAlias(1UL)).unwrap()
  ignore(session.take_notices())
  ignore(
    session.receive(StreamOpened(Request(publish_id), StreamId(20))).unwrap(),
  )
  ignore(session.take_notices())
  session.register_fill_fetch(
    RequestId(90UL),
    RequestId(91UL),
    track,
    { group: 0UL, object: 0UL, },
    { group: 1UL, object: 0UL, },
    false,
    [],
  )
  ignore(mt_establish(session, track, 30, 2UL))
  let actions = session
    .receive(
      DatagramReceived(
        mt_raw_datagram(2UL, 7UL, 0UL, mt_nested_immutable(), b"x"),
      ),
    )
    .unwrap()
  assert_true(actions.contains(AbortSend(StreamId(30), 18UL)))
  assert_true(actions.contains(StopReceiving(StreamId(30), 18UL)))
  assert_eq(session.state(), Active)
  assert_eq(session.track_validation_entries(), 0UL)
  assert_eq(session.buffer_counter.bytes, 0UL)
  assert_false(session.track_validation_in_use(track))
  assert_true(
    session.track_validations.get(track_validation_key(track)) is None,
  )
  assert_true(session.requests.fetch_record(RequestId(91UL)) is Some(_))
  assert_true(session.requests.track_request(RequestId(0UL)) is Some(_))
  let (next_id, _) = session.subscribe_track(track).unwrap()
  ignore(session.take_notices())
  ignore(session.receive(StreamOpened(Request(next_id), StreamId(32))).unwrap())
  ignore(session.take_notices())
  ignore(
    session
    .receive(
      StreamData(
        StreamId(32),
        @protocol.encode_subscribe_ok({
          track_alias: 3UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    )
    .unwrap(),
  )
  ignore(session.take_notices())
  let datagram = mt_datagram(3UL, 7UL, 0UL, b"", b"ok")
  assert_eq(
    session.receive(
      DatagramReceived(@protocol.encode_object_datagram(datagram).unwrap()),
    ),
    Ok([]),
  )
  let notices = session.take_notices()
  assert_true(mt_has_datagram_notice(notices))
  assert_eq(session.state(), Active)
}

///|
test "track validation FIFO releases budget even when a map entry is already gone" {
  let session = client_session_ready(config={
    ..SessionConfig::default(),
    max_track_validation_entries: 1UL,
  })
  let track = subscriber_track()
  let key = track_validation_key(track)
  let state = session.track_validation_state(track)
  let entry1 = ValidationSeenObject(1UL, 2UL)
  let entry2 = ValidationSeenObject(1UL, 3UL)
  state.seen_objects.get_or_init(1UL, fn() { new_u64_seen_map() })[2UL] = {
    payload_len: 0,
    payload_hash: (0UL, 0UL),
    immutable_properties: b"",
    subgroup_id: None,
    publisher_priority: 0,
    status: Normal,
    delivery_mode: object_delivery_mode_datagram(),
  }
  session.charge_track_validation_entry(state, key, entry1)
  assert_eq(session.track_validation_entries(), 1UL)
  ignore(state.remove_entry(entry1))
  session.charge_track_validation_entry(state, key, entry2)
  assert_eq(session.track_validation_entries(), 1UL)
  assert_eq(session.buffer_counter.bytes, session_retained_entry_cost)
}
