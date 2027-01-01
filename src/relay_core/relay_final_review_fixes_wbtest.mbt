///|
fn final_review_frame(
  object_id : UInt64,
  status : @protocol.ObjectStatus,
  properties : Bytes,
  payload : Bytes,
) -> @protocol.SubgroupFrame {
  { object_id, status, properties, payload, }
}

///|
fn final_review_feed_frames(
  peer : RelayPeer,
  stream : Int64,
  header : @protocol.SubgroupHeader,
  frames : Array[@protocol.SubgroupFrame],
) -> Unit {
  ignore(
    peer.driver.receive(InboundStreamStarted(StreamId(stream), Unidirectional)),
  )
  ignore(
    peer.driver.receive(
      StreamData(
        StreamId(stream),
        @protocol.encode_subgroup_stream(header, frames).unwrap(),
      ),
    ),
  )
}

///|
fn final_review_feed_object_with_properties(
  peer : RelayPeer,
  stream : Int64,
  group_id : UInt64,
  object_id : UInt64,
  properties : Bytes,
  payload : Bytes,
) -> Unit {
  let header = {
    ..test_object_header(1UL, group_id),
    has_properties: !properties.is_empty(),
  }
  final_review_feed_frames(peer, stream, header, [
    final_review_frame(object_id, Normal, properties, payload),
  ])
}

///|
fn final_review_mutable_properties(value : UInt64) -> Bytes {
  @protocol.encode_vi64(0x08UL) + @protocol.encode_vi64(value)
}

///|
fn final_review_immutable_properties(nested_value : UInt64) -> Bytes {
  let nested = @protocol.encode_vi64(0x02UL) +
    @protocol.encode_vi64(nested_value)
  @protocol.encode_vi64(0x0bUL) +
  @protocol.encode_vi64(nested.length().to_uint64()) +
  nested
}

///|
fn final_review_decode_fetch_sends(
  calls : Array[@test_support.TransportCall],
  stream : Int64,
  order : @protocol.FetchGroupOrder,
) -> Array[@protocol.FetchDataFrame] {
  let frames : Array[@protocol.FetchDataFrame] = []
  let decoder = @protocol.FetchDataDecoder::new(order)
  let mut pending = b""
  let mut header_done = false
  for call in calls {
    match call {
      Send(StreamId(id), bytes, _) =>
        if id == stream && !bytes.is_empty() {
          if !header_done {
            let buffer = pending + bytes
            match @protocol.decode_fetch_header(buffer) {
              Complete(_, offset) => {
                header_done = true
                pending = buffer[offset:].to_owned()
              }
              Incomplete(_) => pending = buffer
              Invalid(_) => {
                header_done = true
                pending = b""
              }
            }
          } else {
            pending = pending + bytes
          }
          if header_done {
            while !pending.is_empty() {
              match decoder.decode_next(pending) {
                Complete(frame, offset) => {
                  frames.push(frame)
                  pending = pending[offset:].to_owned()
                }
                Incomplete(_) => break
                Invalid(_) => pending = b""
              }
            }
          }
        }
      _ => ()
    }
  }
  frames
}

///|
test "relay cache updates mutable object properties on cross-publisher duplicate" {
  let core = RelayCore::new(RelayConfig::default())
  let first = RelayPeer::new(core)
  let second = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  first.connect()
  second.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  first.publish(41, 0UL, track)
  second.publish(41, 0UL, track)
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  ignore(first.transport.take_calls())
  ignore(second.transport.take_calls())
  ignore(sub.transport.take_calls())
  let props_one = final_review_mutable_properties(1UL)
  let props_two = final_review_mutable_properties(2UL)
  final_review_feed_object_with_properties(
    first, 60, 0UL, 0UL, props_one, b"same",
  )
  core.cycle(0UL)
  let hub = core.tracks[track_key(track)]
  assert_eq(hub.cache.objects.length(), 1)
  assert_eq(hub.cache.objects[cache_object_key(0UL, 0UL)].properties, props_one)
  final_review_feed_object_with_properties(
    second, 60, 0UL, 0UL, props_two, b"same",
  )
  core.cycle(0UL)
  assert_eq(hub.cache.objects.length(), 1)
  assert_eq(hub.cache.objects[cache_object_key(0UL, 0UL)].properties, props_two)
  assert_eq(hub.links.length(), 1)
  assert_eq(hub.publishers.length(), 2)
  assert_eq(transport_publish_done_code(sub.transport.take_calls(), 42), None)
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "relay cache rejects cross-publisher duplicate with different immutable properties" {
  let core = RelayCore::new(RelayConfig::default())
  let first = RelayPeer::new(core)
  let second = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  first.connect()
  second.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  first.publish(41, 0UL, track)
  second.publish(41, 0UL, track)
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  ignore(first.transport.take_calls())
  ignore(second.transport.take_calls())
  ignore(sub.transport.take_calls())
  final_review_feed_object_with_properties(
    first,
    60,
    0UL,
    0UL,
    final_review_immutable_properties(1UL),
    b"same",
  )
  core.cycle(0UL)
  assert_true(sub.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  ignore(sub.transport.take_calls())
  final_review_feed_object_with_properties(
    second,
    60,
    0UL,
    0UL,
    final_review_immutable_properties(2UL),
    b"same",
  )
  core.cycle(0UL)
  let hub = core.tracks.get(track_key(track))
  match hub {
    Some(value) => {
      assert_true(value.links.is_empty())
      assert_eq(value.publishers.length(), 1)
    }
    None => ()
  }
  let second_conn = core.connections.get(second.id).unwrap()
  assert_true(second_conn.publishers.is_empty())
  let second_calls = second.transport.take_calls()
  assert_true(
    transport_has_abort_on(second_calls, 41) ||
    transport_fin_count(second_calls, 41) > 0,
  )
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "cached object immutable content compares payload, immutable properties, delivery mode" {
  let base = CachedObject::{
    group_id: 0UL,
    subgroup_id: Some(0UL),
    object_id: 0UL,
    publisher_priority: 128,
    properties: final_review_mutable_properties(1UL),
    payload: b"p",
    expires_at_ms: None,
    datagram: false,
  }
  let mutable_other = {
    ..base,
    properties: final_review_mutable_properties(2UL),
  }
  assert_true(base.same_immutable_content(mutable_other))
  let different_payload = { ..base, payload: b"q", }
  assert_false(base.same_immutable_content(different_payload))
  let immutable_base = {
    ..base,
    properties: final_review_immutable_properties(1UL),
  }
  let immutable_other = {
    ..base,
    properties: final_review_immutable_properties(2UL),
  }
  assert_false(immutable_base.same_immutable_content(immutable_other))
  let different_subgroup = { ..base, subgroup_id: Some(1UL), }
  assert_false(base.same_immutable_content(different_subgroup))
  let datagram = { ..base, subgroup_id: None, datagram: true, }
  assert_false(base.same_immutable_content(datagram))
  let different_priority = { ..base, publisher_priority: 64, }
  assert_false(base.same_immutable_content(different_priority))
}

///|
test "relayed FETCH preserves datagram delivery mode and subgroup id in cache and responses" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  sub.fetch_with_parameters(50, 2UL, track, [
    LocationFilter(AbsoluteRange(0UL, 0UL, 0UL, 1UL)),
  ])
  core.cycle(0UL)
  assert_true(publisher.transport.complete_open(Opened(StreamId(60))))
  core.cycle(0UL)
  let sub_conn = core.connections.get(sub.id).unwrap()
  let publisher_conn = core.connections.get(publisher.id).unwrap()
  let job_id = sub_conn.downstream_fetch_jobs.get(RequestId(2UL)).unwrap()
  let job = core.upstream_fetches.get(job_id).unwrap()
  core.handle_upstream_fetch_response(publisher_conn, job.upstream_request_id, {
    end_of_track: 0,
    end_location: { group: 0UL, object: 1UL, },
    parameters: [],
    track_properties: b"",
  })
  core.cycle(0UL)
  assert_true(sub.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  core.handle_upstream_fetch_object(publisher_conn, job.upstream_request_id, {
    group_id: 0UL,
    subgroup_id: None,
    object_id: 0UL,
    publisher_priority: 0,
    datagram_forwarding: true,
    properties: b"",
    payload: b"datagram",
  })
  core.cycle(0UL)
  let hub = core.tracks[track_key(track)]
  let cached = hub.cache.objects.get(cache_object_key(0UL, 0UL)).unwrap()
  assert_true(cached.datagram)
  assert_eq(cached.subgroup_id, None)
  ignore(sub.transport.take_calls())
  sub.fetch_with_parameters(52, 4UL, track, [
    FillTimeout(0UL),
    LocationFilter(AbsoluteRange(0UL, 0UL, 0UL, 1UL)),
  ])
  core.cycle(0UL)
  assert_true(sub.transport.complete_open(Opened(StreamId(72))))
  core.cycle(0UL)
  let data_calls = sub.transport.take_calls()
  let frames = decode_fetch_data_frames(transport_stream_bytes(data_calls, 72))
  assert_eq(frames.length(), 1)
  match frames[0] {
    FetchDataObject(object) => {
      assert_true(object.datagram_forwarding)
      assert_eq(object.subgroup_id, None)
      assert_eq(object.payload, b"datagram")
    }
    _ => fail("expected cached datagram fetch object")
  }
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "relayed FETCH failure maps PUBLISH_DONE codes to REQUEST_ERROR codes" {
  for
    entry in [
      (@protocol.publish_done_going_away, @protocol.request_error_going_away),
      (
        @protocol.publish_done_track_ended, @protocol.request_error_does_not_exist,
      ),
      (
        @protocol.publish_done_expired, @protocol.request_error_expired_auth_token,
      ),
    ] {
    let publish_code = entry.0
    let expected = entry.1
    let core = RelayCore::new(RelayConfig::default())
    let publisher = RelayPeer::new(core)
    let sub = RelayPeer::new(core)
    publisher.connect()
    sub.connect()
    let track = @protocol.TrackName::from_utf8_field("demo", "video")
    publisher.publish(41, 0UL, track)
    core.cycle(0UL)
    ignore(publisher.transport.take_calls())
    ignore(sub.transport.take_calls())
    sub.fetch(50, 2UL, track, { group: 0UL, object: 0UL, }, {
      group: 0UL,
      object: 4UL,
    })
    core.cycle(0UL)
    assert_true(publisher.transport.complete_open(Opened(StreamId(60))))
    core.cycle(0UL)
    ignore(sub.transport.take_calls())
    ignore(
      publisher.driver.receive(
        StreamData(
          StreamId(41),
          @protocol.encode_publish_done({
            code: publish_code,
            stream_count: 0UL,
            reason: b"",
          }).unwrap(),
        ),
      ),
    )
    core.cycle(0UL)
    let sub_calls = sub.transport.take_calls()
    assert_true(transport_has_request_error(sub_calls, 50, expected))
    assert_eq(core.stats().unexpected_session_errors, 0UL)
  }
}

///|
test "pausing a subscription drops queued objects for its targets" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  final_review_feed_frames(publisher, 60, test_object_header(1UL, 0UL), [
    test_object_frame(0UL, b"a"),
    test_object_frame(1UL, b"b"),
    test_object_frame(2UL, b"c"),
  ])
  core.cycle(0UL)
  let hub = core.tracks[track_key(track)]
  let link = only_track_link(hub)
  let sub_conn = core.connections.get(sub.id).unwrap()
  let target_id = sorted_int64_keys(link.active_targets)[0]
  let target = sub_conn.targets.get(target_id).unwrap()
  assert_true(target.stream is None)
  assert_true(target.buffered_bytes > 0UL)
  assert_true(link.scheduler.has_items_for_target(target.id))
  ignore(sub.transport.take_calls())
  sub.request_update(42, 4UL, [Forward(false)])
  core.cycle(0UL)
  assert_false(link.forward)
  assert_eq(target.buffered_bytes, 0UL)
  assert_false(link.scheduler.has_items_for_target(target.id))
  assert_eq(core.stats().buffered_bytes, 0UL)
  assert_true(sub.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  let calls = sub.transport.take_calls()
  assert_true(transport_stream_bytes(calls, 70).is_empty())
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "pausing a subscription drops queued object datagrams" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = relay_peer_with_driver_config(core, {
    ..@driver.SessionDriverConfig::default(),
    max_pending_actions: 1,
  })
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  let other = @protocol.TrackName::from_utf8_field("demo", "audio")
  publisher.publish(41, 0UL, track)
  publisher.publish(43, 2UL, other, track_alias=2UL)
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  sub.transport.set_send_acceptance(Retry)
  sub.subscribe(45, 6UL, other)
  core.cycle(0UL)
  sub.subscribe(47, 8UL, other)
  core.cycle(0UL)
  assert_true(sub.driver.backpressured())
  let datagram = @protocol.ObjectDatagram::{
    track_alias: 1UL,
    group_id: 0UL,
    object_id: 0UL,
    publisher_priority: None,
    end_of_group: false,
    properties: b"",
    status: Normal,
    payload: b"datagram",
  }
  ignore(
    publisher.driver.receive(
      DatagramReceived(@protocol.encode_object_datagram(datagram).unwrap()),
    ),
  )
  core.cycle(0UL)
  let sub_conn = core.connections.get(sub.id).unwrap()
  let link = sub_conn.links_by_stream.get(StreamId(42)).unwrap()
  assert_true(link.queued_datagram_bytes > 0UL)
  ignore(sub.transport.take_calls())
  sub.request_update(42, 4UL, [Forward(false)])
  core.cycle(0UL)
  assert_false(link.forward)
  assert_eq(link.queued_datagram_bytes, 0UL)
  assert_eq(core.stats().buffered_bytes, 0UL)
  sub.transport.set_send_acceptance(Accepted)
  sub.driver.pump()
  core.cycle(0UL)
  let calls = sub.transport.take_calls()
  let mut datagrams = 0
  for call in calls {
    match call {
      SendDatagram(_) => datagrams = datagrams + 1
      _ => ()
    }
  }
  assert_eq(datagrams, 0)
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "status objects on subgroup streams advance largest object" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  final_review_feed_frames(publisher, 60, test_object_header(1UL, 5UL), [
    final_review_frame(3UL, EndOfGroup, b"", b""),
  ])
  core.cycle(0UL)
  let hub = core.tracks[track_key(track)]
  assert_eq(hub.largest_object, Some((5UL, 3UL)))
  final_review_feed_frames(publisher, 61, test_object_header(1UL, 6UL), [
    final_review_frame(0UL, EndOfTrack, b"", b""),
  ])
  core.cycle(0UL)
  assert_eq(hub.largest_object, Some((6UL, 0UL)))
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "relayed FETCH uses per-source MAX_CACHE_DURATION after publisher change" {
  let core = RelayCore::new(RelayConfig::default())
  let first = RelayPeer::new(core)
  let second = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  first.connect()
  second.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  first.publish(
    41,
    0UL,
    track,
    properties=track_properties_varint(0x04UL, 100UL),
  )
  second.publish(41, 0UL, track)
  core.cycle(0UL)
  core.transport_closed(first.id)
  core.cycle(0UL)
  ignore(second.transport.take_calls())
  ignore(sub.transport.take_calls())
  sub.fetch(50, 2UL, track, { group: 0UL, object: 0UL, }, {
    group: 0UL,
    object: 4UL,
  })
  core.cycle(0UL)
  assert_true(second.transport.complete_open(Opened(StreamId(60))))
  core.cycle(0UL)
  let sub_conn = core.connections.get(sub.id).unwrap()
  let job_id = sub_conn.downstream_fetch_jobs.get(RequestId(2UL)).unwrap()
  let job = core.upstream_fetches.get(job_id).unwrap()
  assert_eq(job.cache_duration_ms, None)
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "fill fetch with non-zero FILL_TIMEOUT reports timed-out gaps" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track, parameters=[LargestObject(0UL, 2UL)])
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  sub.subscribe(42, 2UL, track, parameters=[
    FillParameters([
      FillTimeout(1000UL),
      LocationFilter(AbsoluteRange(0UL, 0UL, 0UL, 2UL)),
    ]),
  ])
  core.cycle(0UL)
  let calls = sub.transport.take_calls()
  assert_true(transport_subscribe_ok(calls, 42) is Some(_))
  assert_true(sub.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  let data_calls = sub.transport.take_calls()
  let frames = decode_fetch_data_frames(transport_stream_bytes(data_calls, 70))
  assert_eq(frames.length(), 1)
  match frames[0] {
    FetchDataRangeEnd(range_end) => {
      assert_eq(range_end.group_id, 0UL)
      assert_eq(range_end.object_id, 2UL)
      assert_eq(range_end.kind, EndOfTimedOutRange)
    }
    _ => fail("expected timed-out fill range marker")
  }
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "upstream FETCH failure before acceptance uses timed-out gaps for FILL_TIMEOUT" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track, parameters=[LargestObject(0UL, 4UL)])
  core.cycle(0UL)
  final_review_feed_frames(publisher, 55, test_object_header(1UL, 0UL), [
    test_object_frame(2UL, b"cached"),
  ])
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  sub.fetch_with_parameters(50, 2UL, track, [
    FillTimeout(1000UL),
    LocationFilter(AbsoluteRange(0UL, 0UL, 0UL, 4UL)),
  ])
  core.cycle(0UL)
  assert_true(publisher.transport.complete_open(Opened(StreamId(60))))
  core.cycle(0UL)
  publisher.request_error(60, @protocol.request_error_does_not_exist)
  core.cycle(0UL)
  let calls = sub.transport.take_calls()
  assert_true(transport_fetch_ok(calls, 50) is Some(_))
  assert_true(sub.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  let data_calls = sub.transport.take_calls()
  let frames = final_review_decode_fetch_sends(data_calls, 70, Ascending)
  let mut saw_object = false
  let mut timed_out = 0
  for frame in frames {
    match frame {
      FetchDataObject(object) =>
        if object.object_id == 2UL {
          saw_object = true
        }
      FetchDataRangeEnd(range_end) => {
        assert_eq(range_end.kind, EndOfTimedOutRange)
        timed_out = timed_out + 1
      }
      @protocol.FetchDataFrame::.. => ()
    }
  }
  assert_true(saw_object)
  assert_true(timed_out > 0)
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "REQUEST_UPDATE fill fetch honors GROUP_ORDER inside FILL_PARAMETERS" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track, parameters=[LargestObject(1UL, 0UL)])
  core.cycle(0UL)
  final_review_feed_frames(publisher, 60, test_object_header(1UL, 0UL), [
    test_object_frame(0UL, b"zero"),
  ])
  final_review_feed_frames(publisher, 61, test_object_header(1UL, 1UL), [
    test_object_frame(0UL, b"one"),
  ])
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  assert_true(transport_subscribe_ok(sub.transport.take_calls(), 42) is Some(_))
  sub.request_update(42, 4UL, [
    FillParameters([
      LocationFilter(AbsoluteRange(0UL, 0UL, 2UL, 0UL)),
      GroupOrder(Descending),
    ]),
  ])
  core.cycle(0UL)
  assert_true(sub.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  let data_calls = sub.transport.take_calls()
  let frames = final_review_decode_fetch_sends(data_calls, 70, Descending)
  let groups : Array[UInt64] = []
  for frame in frames {
    match frame {
      FetchDataObject(object) => groups.push(object.group_id)
      _ => ()
    }
  }
  assert_eq(groups, [1UL, 0UL])
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "empty fill fetch without FILL_TIMEOUT reports an unknown range marker" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track, parameters=[LargestObject(0UL, 2UL)])
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  sub.subscribe(42, 2UL, track, parameters=[
    FillParameters([LocationFilter(AbsoluteRange(0UL, 0UL, 0UL, 2UL))]),
  ])
  core.cycle(0UL)
  let calls = sub.transport.take_calls()
  assert_true(transport_subscribe_ok(calls, 42) is Some(_))
  assert_true(sub.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  let data_calls = sub.transport.take_calls()
  let frames = decode_fetch_data_frames(transport_stream_bytes(data_calls, 70))
  assert_eq(frames.length(), 1)
  match frames[0] {
    FetchDataRangeEnd(range_end) => {
      assert_eq(range_end.group_id, 0UL)
      assert_eq(range_end.object_id, 2UL)
      assert_eq(range_end.kind, EndOfUnknownRange)
    }
    _ => fail("expected unknown fill range marker")
  }
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "pending NEW_GROUP_REQUEST is suppressed after largest group advances" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(
    41,
    0UL,
    track,
    properties=track_properties_varint(0x30UL, 1UL),
  )
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  sub.request_update(42, 4UL, [NewGroupRequest(0UL)])
  core.cycle(0UL)
  assert_eq(
    transport_request_updates(publisher.transport.take_calls(), 41).length(),
    1,
  )
  sub.request_update(42, 6UL, [NewGroupRequest(1UL)])
  core.cycle(0UL)
  assert_true(
    transport_request_updates(publisher.transport.take_calls(), 41).is_empty(),
  )
  publisher.publish_state_notify(41, [LargestObject(2UL, 0UL)])
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  publisher.request_ok(41)
  core.cycle(0UL)
  assert_true(
    transport_request_updates(publisher.transport.take_calls(), 41).is_empty(),
  )
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "upstream SUBSCRIBE rejection with INTERNAL_ERROR propagates code zero" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish_namespace(40, 0UL, prefix)
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  open_relay_request_stream(publisher, 60)
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  publisher.request_error(60, 0UL)
  core.cycle(0UL)
  let calls = sub.transport.take_calls()
  assert_true(
    transport_has_request_error(
      calls, 42, @protocol.request_error_internal_error,
    ),
  )
  assert_true(core.tracks.get(track_key(track)) is None)
  assert_eq(core.pending_subscriptions.length(), 0)
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "namespace-routed establishment clears pending_done on draining links" {
  let core = RelayCore::new(RelayConfig::default())
  let first = RelayPeer::new(core)
  let second = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  first.connect()
  second.connect()
  sub.connect()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  first.publish_namespace(40, 0UL, prefix)
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  ignore(first.transport.take_calls())
  open_relay_request_stream(first, 60)
  core.cycle(0UL)
  first.subscribe_ok(60, 1UL)
  core.cycle(0UL)
  ignore(first.transport.take_calls())
  ignore(sub.transport.take_calls())
  feed_test_object(first, 61, 0UL, 0UL, b"a")
  core.cycle(0UL)
  let hub = core.tracks[track_key(track)]
  let link = only_track_link(hub)
  assert_true(!link.active_targets.is_empty())
  ignore(
    first.driver.receive(
      StreamData(
        StreamId(60),
        @protocol.encode_publish_done({
          code: @protocol.publish_done_track_ended,
          stream_count: 0UL,
          reason: b"",
        }).unwrap(),
      ),
    ),
  )
  core.cycle(0UL)
  assert_true(link.pending_done is Some(_))
  assert_true(link.active)
  ignore(first.transport.take_calls())
  ignore(sub.transport.take_calls())
  second.publish_namespace(40, 0UL, prefix)
  core.cycle(0UL)
  open_relay_request_stream(second, 60)
  core.cycle(0UL)
  second.subscribe_ok(60, 1UL)
  core.cycle(0UL)
  assert_true(link.pending_done is None)
  assert_true(link.active)
  assert_eq(transport_publish_done_code(sub.transport.take_calls(), 42), None)
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "upstream SUBSCRIBE parameters come from the lowest-id active link" {
  let core = RelayCore::new(RelayConfig::default())
  let inbound = RelayPeer::new(core)
  let namespace_publisher = RelayPeer::new(core)
  let first = RelayPeer::new(core)
  let second = RelayPeer::new(core)
  inbound.connect()
  namespace_publisher.connect()
  first.connect()
  second.connect()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  inbound.publish(41, 0UL, track)
  core.cycle(0UL)
  first.subscribe(42, 2UL, track, parameters=[NewGroupRequest(2UL)])
  second.subscribe(44, 4UL, track, parameters=[NewGroupRequest(5UL)])
  core.cycle(0UL)
  ignore(namespace_publisher.transport.take_calls())
  namespace_publisher.publish_namespace(40, 0UL, prefix)
  core.cycle(0UL)
  assert_true(
    transport_open_count(namespace_publisher.transport.take_calls()) >= 1,
  )
  open_relay_request_stream(namespace_publisher, 60)
  core.cycle(0UL)
  let calls = namespace_publisher.transport.take_calls()
  match transport_subscribe_request(calls, 60) {
    Some(message) => {
      assert_true(message.parameters.contains(NewGroupRequest(2UL)))
      assert_false(message.parameters.contains(NewGroupRequest(5UL)))
    }
    None => fail("expected upstream SUBSCRIBE")
  }
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}
