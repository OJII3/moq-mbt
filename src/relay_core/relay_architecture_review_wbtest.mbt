///|
test "rejected upstream source update drops the source" {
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
  open_relay_request_stream(publisher, 60)
  core.cycle(0UL)
  publisher.subscribe_ok(60, 1UL)
  core.cycle(0UL)
  let hub = core.tracks.get(track_key(track)).unwrap()
  let conn = core.connections.get(publisher.id).unwrap()
  assert_eq(conn.upstream_subscriptions.length(), 1)
  let request_id = sorted_request_id_keys(conn.upstream_subscriptions)[0]
  let subscription = conn.upstream_subscriptions.get(request_id).unwrap()
  subscription.source.forward = false
  ignore(core.stamp(conn).cancel_request(request_id))
  core.maybe_resume_upstream_subscriptions(hub)
  assert_true(conn.upstream_subscriptions.is_empty())
  assert_true(hub.publishers.is_empty())
  assert_true(core.stats().unexpected_session_errors == 0UL)
}

///|
test "rejected inbound publisher source update keeps the publication" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track, parameters=[Forward(false)])
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  let hub = core.tracks.get(track_key(track)).unwrap()
  let conn = core.connections.get(publisher.id).unwrap()
  let publisher_ref = conn.publishers.get(RequestId(0UL)).unwrap()
  publisher_ref.source.forward = false
  ignore(core.stamp(conn).cancel_request(RequestId(0UL)))
  core.maybe_resume_upstream_subscriptions(hub)
  assert_true(conn.publishers.contains(RequestId(0UL)))
  assert_true(!hub.publishers.is_empty())
  assert_true(publisher_ref.source.pending_forward is None)
  assert_true(publisher_ref.source.rollback is None)
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
fn relay_datagram_send_order(reverse_maps : Bool) -> Array[Bytes] raise {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track)
  sub.subscribe(44, 4UL, track)
  core.cycle(0UL)
  let hub = core.tracks.get(track_key(track)).unwrap()
  assert_eq(hub.links.length(), 2)
  if reverse_maps {
    let link_ids = sorted_int64_keys(hub.links)
    let links : Array[(Int64, SubscriberLink)] = []
    for id in link_ids {
      links.push((id, hub.links.get(id).unwrap()))
    }
    hub.links.clear()
    let mut i = links.length() - 1
    while i >= 0 {
      hub.links[links[i].0] = links[i].1
      i = i - 1
    }
    let sub_conn = core.connections.get(sub.id).unwrap()
    let by_id : Array[(Int64, SubscriberLink)] = []
    for id in sorted_int64_keys(sub_conn.links_by_id) {
      by_id.push((id, sub_conn.links_by_id.get(id).unwrap()))
    }
    sub_conn.links_by_id.clear()
    let mut j = by_id.length() - 1
    while j >= 0 {
      sub_conn.links_by_id[by_id[j].0] = by_id[j].1
      j = j - 1
    }
    let connection_ids = sorted_int64_keys(core.connections)
    let connections : Array[(Int64, RelayConnection)] = []
    for id in connection_ids {
      connections.push((id, core.connections.get(id).unwrap()))
    }
    core.connections.clear()
    let mut k = connections.length() - 1
    while k >= 0 {
      core.connections[connections[k].0] = connections[k].1
      k = k - 1
    }
  }
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  let datagram = @protocol.ObjectDatagram::{
    track_alias: 1UL,
    group_id: 0UL,
    object_id: 0UL,
    publisher_priority: Some(128),
    end_of_group: false,
    properties: b"",
    status: Normal,
    payload: b"x",
  }
  ignore(
    publisher.driver.receive(
      DatagramReceived(@protocol.encode_object_datagram(datagram).unwrap()),
    ),
  )
  core.cycle(0UL)
  let calls = sub.transport.take_calls()
  let sent : Array[Bytes] = []
  for call in calls {
    match call {
      SendDatagram(bytes) => sent.push(bytes)
      _ => ()
    }
  }
  sent
}

///|
test "datagram fan-out action order is independent of map insertion order" {
  let forward = relay_datagram_send_order(false)
  let reversed = relay_datagram_send_order(true)
  assert_eq(forward.length(), 2)
  assert_eq(forward, reversed)
}

///|
test "advance_time stamps the driver clock before drain and next_deadline_ms" {
  let harness = RelayHarness::new()
  harness.connect()
  ignore(harness.core.advance_time(500UL))
  harness.set_times.val.clear()
  ignore(harness.core.next_deadline_ms())
  assert_false(harness.set_times.val.is_empty())
  for value in harness.set_times.val {
    assert_eq(value, 500UL)
  }
  harness.set_times.val.clear()
  harness.core.drain()
  assert_false(harness.set_times.val.is_empty())
  for value in harness.set_times.val {
    assert_eq(value, 500UL)
  }
}

///|
test "buffer and cache accounting returns to zero after cleanup" {
  let harness = RelayHarness::new()
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  harness.peer_subscribe(41, 2UL, track)
  harness.core.cycle(0UL)
  feed_object_stream(harness, 50, [
    test_object_frame(0UL, Bytes::make(20, b'a')),
  ])
  harness.core.cycle(0UL)
  let before = harness.core.stats()
  assert_true(before.buffered_bytes > 0UL || before.cache_bytes > 0UL)
  harness.core.close()
  let after = harness.core.stats()
  assert_eq(after.buffered_bytes, 0UL)
  assert_eq(after.cache_bytes, 0UL)
  assert_eq(after.retained_bytes, 0UL)
  assert_eq(harness.core.buffers.buffered_bytes(), 0UL)
  assert_eq(harness.core.buffers.cache_bytes(), 0UL)
  for (_, bytes) in harness.core.buffers.connections {
    assert_eq(bytes, 0UL)
  }
}

///|
fn zero_buffer_overflow_stats(config : RelayConfig) -> (UInt64, UInt64) raise {
  let harness = RelayHarness::new(config~)
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  harness.peer_subscribe(41, 2UL, track)
  harness.core.cycle(0UL)
  feed_object_stream(harness, 50, [test_object_frame(0UL, b"a")])
  harness.core.cycle(0UL)
  let stats = harness.core.stats()
  (stats.link_overflows, stats.buffered_bytes)
}

///|
test "RelayConfig zero count and byte limits are zero capacity" {
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  let zero_connections = RelayCore::new({
    ..RelayConfig::default(),
    max_connections: 0UL,
  })
  let transport = @test_support.ScriptedTransport::new()
  let session = relay_session().unwrap()
  let driver = @driver.SessionDriver::new(
    transport,
    session,
    @driver.SessionDriverConfig::default(),
  )
  let port = RelayConnectionPort::from_driver(driver~)
  assert_true(zero_connections.add_connection(port) is None)

  let max_tracks = RelayHarness::new(config={
    ..RelayConfig::default(),
    max_tracks: 0UL,
  })
  max_tracks.connect()
  max_tracks.peer_publish(40, 0UL, track)
  max_tracks.core.cycle(0UL)
  assert_true(
    transport_has_request_error(
      max_tracks.transport.take_calls(),
      40,
      @protocol.request_error_excessive_load,
    ),
  )

  let max_namespaces = RelayHarness::new(config={
    ..RelayConfig::default(),
    max_namespaces: 0UL,
  })
  max_namespaces.connect()
  max_namespaces.peer_publish_namespace(40, 0UL, { fields: [b"demo"], })
  max_namespaces.core.cycle(0UL)
  assert_true(
    transport_has_request_error(
      max_namespaces.transport.take_calls(),
      40,
      @protocol.request_error_excessive_load,
    ),
  )

  let max_pending = RelayHarness::new(config={
    ..RelayConfig::default(),
    max_pending_subscriptions: 0UL,
  })
  max_pending.connect()
  max_pending.peer_subscribe(41, 2UL, track, parameters=[
    RendezvousTimeout(100UL),
  ])
  max_pending.core.cycle(0UL)
  assert_true(
    transport_has_request_error(
      max_pending.transport.take_calls(),
      41,
      @protocol.request_error_excessive_load,
    ),
  )

  let max_upstream_fetch = RelayHarness::new(config={
    ..RelayConfig::default(),
    max_upstream_fetch_jobs: 0UL,
  })
  max_upstream_fetch.connect()
  max_upstream_fetch.peer_publish(40, 0UL, track)
  max_upstream_fetch.core.cycle(0UL)
  max_upstream_fetch.peer_fetch(42, 4UL, track)
  max_upstream_fetch.core.cycle(0UL)
  assert_true(
    transport_has_request_error(
      max_upstream_fetch.transport.take_calls(),
      42,
      @protocol.request_error_excessive_load,
    ),
  )

  let zero_cache = RelayHarness::new(config={
    ..RelayConfig::default(),
    max_cache_bytes_total: 0UL,
  })
  zero_cache.connect()
  zero_cache.peer_publish(40, 0UL, track)
  zero_cache.core.cycle(0UL)
  feed_object_stream(zero_cache, 50, [test_object_frame(0UL, b"abc")])
  zero_cache.core.cycle(0UL)
  assert_eq(zero_cache.core.stats().cache_bytes, 0UL)
  assert_true(zero_cache.core.stats().cache_rejected_objects > 0UL)

  let zero_objects = RelayHarness::new(config={
    ..RelayConfig::default(),
    max_cached_objects_per_track: 0UL,
  })
  zero_objects.connect()
  zero_objects.peer_publish(40, 0UL, track)
  zero_objects.core.cycle(0UL)
  feed_object_stream(zero_objects, 50, [test_object_frame(0UL, b"abc")])
  zero_objects.core.cycle(0UL)
  let zero_hub = zero_objects.core.tracks.get(track_key(track)).unwrap()
  assert_true(zero_hub.cache.objects.is_empty())
  assert_eq(zero_objects.core.stats().cache_bytes, 0UL)

  let zero_track_cache = RelayHarness::new(config={
    ..RelayConfig::default(),
    max_cache_bytes_per_track: 0UL,
  })
  zero_track_cache.connect()
  zero_track_cache.peer_publish(40, 0UL, track)
  zero_track_cache.core.cycle(0UL)
  feed_object_stream(zero_track_cache, 50, [test_object_frame(0UL, b"abc")])
  zero_track_cache.core.cycle(0UL)
  assert_eq(zero_track_cache.core.stats().cache_bytes, 0UL)
  let zero_track_hub = zero_track_cache.core.tracks
    .get(track_key(track))
    .unwrap()
  assert_true(zero_track_hub.cache.objects.is_empty())

  assert_eq(
    zero_buffer_overflow_stats({
      ..RelayConfig::default(),
      max_buffered_bytes_per_destination: 0UL,
    }),
    (1UL, 0UL),
  )
  assert_eq(
    zero_buffer_overflow_stats({
      ..RelayConfig::default(),
      max_buffered_bytes_per_connection: 0UL,
    }),
    (1UL, 0UL),
  )
  assert_eq(
    zero_buffer_overflow_stats({
      ..RelayConfig::default(),
      max_buffered_bytes_total: 0UL,
    }),
    (1UL, 0UL),
  )

  let zero_fetch_response = RelayHarness::new(config={
    ..RelayConfig::default(),
    max_fetch_response_bytes: 0UL,
  })
  zero_fetch_response.connect()
  zero_fetch_response.peer_publish(40, 0UL, track)
  zero_fetch_response.core.cycle(0UL)
  feed_object_stream(zero_fetch_response, 50, [test_object_frame(0UL, b"abc")])
  zero_fetch_response.core.cycle(0UL)
  ignore(
    zero_fetch_response.driver.receive(
      InboundStreamStarted(StreamId(52), Bidirectional),
    ),
  )
  ignore(
    zero_fetch_response.driver.receive(
      StreamData(
        StreamId(52),
        @protocol.encode_fetch({
          request_id: 6UL,
          track,
          parameters: [
            FillTimeout(0UL),
            LocationFilter(AbsoluteGroupRange(0UL, 0UL, 0UL)),
          ],
        }).unwrap(),
      ),
    ),
  )
  zero_fetch_response.core.cycle(0UL)
  assert_true(
    transport_has_request_error(
      zero_fetch_response.transport.take_calls(),
      52,
      @protocol.request_error_excessive_load,
    ),
  )

  let zero_link_queue = RelayHarness::new(config={
    ..RelayConfig::default(),
    max_link_queued_bytes: 0UL,
  })
  zero_link_queue.connect()
  zero_link_queue.peer_publish(40, 0UL, track)
  zero_link_queue.core.cycle(0UL)
  zero_link_queue.peer_subscribe(41, 2UL, track)
  zero_link_queue.core.cycle(0UL)
  ignore(zero_link_queue.transport.take_calls())
  let datagram = @protocol.ObjectDatagram::{
    track_alias: 1UL,
    group_id: 0UL,
    object_id: 0UL,
    publisher_priority: Some(128),
    end_of_group: false,
    properties: b"",
    status: Normal,
    payload: b"x",
  }
  ignore(
    zero_link_queue.driver.receive(
      DatagramReceived(@protocol.encode_object_datagram(datagram).unwrap()),
    ),
  )
  zero_link_queue.core.cycle(0UL)
  let link_stats = zero_link_queue.core.stats()
  assert_eq(link_stats.dropped_datagrams, 1UL)
  assert_eq(link_stats.link_overflows, 1UL)

  let zero_failures = RelayCore::new({
    ..RelayConfig::default(),
    max_failures: 0UL,
  })
  zero_failures.push_failure(DriverFailed(1L, None))
  assert_eq(zero_failures.take_failures(), [])
  assert_eq(zero_failures.stats().failure_overflows, 1UL)

  let zero_wait = RelayCore::new({
    ..RelayConfig::default(),
    max_request_wait_ms: 0UL,
    max_rendezvous_timeout_ms: 0UL,
  })
  assert_eq(zero_wait.request_wait_deadline(), None)
  assert_eq(
    zero_wait.upstream_pending_deadline([RendezvousTimeout(500UL)]),
    0UL,
  )

  let zero_setup = relay_setup({
    ..RelayConfig::default(),
    max_filter_ranges: 0UL,
  })
  assert_eq(zero_setup.options[1].value, Integer(0UL))

  let zero_retry = RelayHarness::new(config={
    ..RelayConfig::default(),
    publish_done_retry_ms: 0UL,
    publish_done_retry_max_ms: 0UL,
  })
  zero_retry.connect()
  zero_retry.peer_publish(40, 0UL, track)
  zero_retry.core.cycle(0UL)
  zero_retry.peer_subscribe(41, 2UL, track)
  zero_retry.core.cycle(0UL)
  let retry_link = only_track_link(zero_retry.core.tracks[track_key(track)])
  retry_link.pending_done = Some({ code: 2UL, reason: b"", })
  retry_link.active_targets[999L] = true
  ignore(zero_retry.core.advance_time(10UL))
  zero_retry.core.schedule_publish_done_retry(zero_retry.id, retry_link)
  assert_eq(retry_link.retry_due_ms, 11UL)
}

///|
fn replay_fetch_result(
  track : @protocol.TrackName,
  objects : Array[@protocol.FetchObject],
  parameters : Array[@protocol.MessageParameter],
) -> (@protocol.FetchOkMessage, Array[@protocol.FetchDataFrame]) raise {
  let transport = @test_support.ScriptedTransport::new()
  let session = @test_support.server_session(setup={
    options: [
      { kind: @protocol.setup_option_max_filter_ranges, value: Integer(64UL), },
    ],
  })
  session.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  let driver = @driver.SessionDriver::new(
    transport,
    session,
    @driver.SessionDriverConfig::default(),
  )
  let ops = driver.operations()
  ignore(
    driver.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
  )
  assert_true(ops.start() is Ok(_))
  assert_true(transport.complete_open(Opened(StreamId(10))))
  assert_true(transport.complete_send(StreamId(10), Written))
  ignore(driver.receive(InboundStreamStarted(StreamId(11), Unidirectional)))
  ignore(
    driver.receive(
      StreamData(
        StreamId(11),
        @protocol.encode_setup({ options: [], }).unwrap(),
      ),
    ),
  )
  ignore(driver.take_notices())
  ignore(transport.take_calls())
  let (publisher, _) = ops.register_published_track(track).unwrap()
  let history = @replay.TrackHistory::new()
  let mut latest = (0UL, 0UL)
  for object in objects {
    assert_true(history.append(track, object))
    if object.group_id > latest.0 ||
      (object.group_id == latest.0 && object.object_id > latest.1) {
      latest = (object.group_id, object.object_id)
    }
  }
  ignore(ops.set_largest_published_location(publisher, latest.0, latest.1))
  let responder = @replay.ReplayResponder::new(history)
  ignore(driver.receive(InboundStreamStarted(StreamId(30), Bidirectional)))
  ignore(
    driver.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_fetch({ request_id: 4UL, track, parameters, }).unwrap(),
      ),
    ),
  )
  let mut handled = false
  for notice in driver.take_notices() {
    if responder.handle_notice(notice, ops) {
      handled = true
    }
  }
  assert_true(handled)
  driver.pump()
  assert_true(transport.complete_open(Opened(StreamId(70))))
  assert_true(transport.complete_send(StreamId(30), Written))
  driver.pump()
  responder.poll(ops)
  driver.pump()
  while transport.complete_send(StreamId(70), Written) {
    driver.pump()
  }
  let calls = transport.take_calls()
  let ok = match transport_fetch_ok(calls, 30) {
    Some(response) => response
    None => fail("expected replay FETCH_OK")
  }
  let frames = decode_fetch_data_frames(transport_stream_bytes(calls, 70))
  (ok, frames)
}

///|
fn relay_fetch_result(
  track : @protocol.TrackName,
  payloads : Array[Bytes],
  parameters : Array[@protocol.MessageParameter],
) -> (@protocol.FetchOkMessage, Array[@protocol.FetchDataFrame]) raise {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  let mut group_id = 0UL
  let mut object_id = 0UL
  let mut stream = 60L
  for payload in payloads {
    feed_test_object(publisher, stream, group_id, object_id, payload)
    stream = stream + 1L
    core.cycle(0UL)
    object_id = object_id + 1UL
    if object_id == 2UL {
      object_id = 0UL
      group_id = group_id + 1UL
    }
  }
  ignore(sub.transport.take_calls())
  sub.fetch_with_parameters(50, 4UL, track, parameters)
  core.cycle(0UL)
  let calls = sub.transport.take_calls()
  let ok = match transport_fetch_ok(calls, 50) {
    Some(response) => response
    None => fail("expected relay FETCH_OK")
  }
  assert_true(sub.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  let data_calls = sub.transport.take_calls()
  let frames = decode_fetch_data_frames(transport_stream_bytes(data_calls, 70))
  (ok, frames)
}

///|
fn fetch_object_locations(
  frames : Array[@protocol.FetchDataFrame],
) -> Array[(UInt64, UInt64, Bytes)] {
  let result : Array[(UInt64, UInt64, Bytes)] = []
  for frame in frames {
    match frame {
      FetchDataObject(object) =>
        result.push((object.group_id, object.object_id, object.payload))
      _ => ()
    }
  }
  result
}

///|
test "relay and replay return the same response for a relative FETCH" {
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  let parameters : Array[@protocol.MessageParameter] = [
    LocationFilter(RelativeStart(1UL)),
    ObjectIdFilter({
      set_id: Some(1),
      property_type: None,
      ranges: [{ start: 1UL, end: Some(1UL), }],
    }),
  ]
  let payloads = [b"a", b"bb", b"ccc"]
  let history_objects : Array[@protocol.FetchObject] = [
    {
      group_id: 0UL,
      subgroup_id: Some(0UL),
      object_id: 0UL,
      publisher_priority: 128,
      datagram_forwarding: false,
      properties: b"",
      payload: b"a",
    },
    {
      group_id: 0UL,
      subgroup_id: Some(0UL),
      object_id: 1UL,
      publisher_priority: 128,
      datagram_forwarding: false,
      properties: b"",
      payload: b"bb",
    },
    {
      group_id: 1UL,
      subgroup_id: Some(0UL),
      object_id: 0UL,
      publisher_priority: 128,
      datagram_forwarding: false,
      properties: b"",
      payload: b"ccc",
    },
  ]
  let (relay_ok, relay_frames) = relay_fetch_result(track, payloads, parameters)
  let (replay_ok, replay_frames) = replay_fetch_result(
    track, history_objects, parameters,
  )
  assert_eq(relay_ok.end_location, replay_ok.end_location)
  assert_eq(relay_ok.end_of_track, replay_ok.end_of_track)
  assert_eq(relay_ok.parameters, replay_ok.parameters)
  assert_eq(
    fetch_object_locations(relay_frames),
    fetch_object_locations(replay_frames),
  )
}
