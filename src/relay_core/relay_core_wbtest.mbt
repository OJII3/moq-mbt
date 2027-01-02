///|
priv struct RelayHarness {
  core : RelayCore
  transport : @test_support.ScriptedTransport
  driver : @driver.SessionDriver[@test_support.ScriptedTransport]
  set_times : Ref[Array[UInt64]]
  id : Int64
  closed : Ref[Bool]
}

///|
priv struct RelayHarnessDriver {
  driver : @driver.SessionDriver[@test_support.ScriptedTransport]
  set_times : Ref[Array[UInt64]]
  closed : Ref[Bool]
}

///|
impl RelayConnectionDriver for RelayHarnessDriver with fn operations(self) {
  @driver.SessionDriver::operations(self.driver)
}

///|
impl RelayConnectionDriver for RelayHarnessDriver with fn failed(self) {
  @driver.SessionDriver::failed(self.driver)
}

///|
impl RelayConnectionDriver for RelayHarnessDriver with fn failure_reason(self) {
  @driver.SessionDriver::failure(self.driver)
}

///|
impl RelayConnectionDriver for RelayHarnessDriver with fn receive(self, event) {
  ignore(@driver.SessionDriver::receive(self.driver, event))
}

///|
impl RelayConnectionDriver for RelayHarnessDriver with fn set_time(self, now_ms) {
  self.set_times.val.push(now_ms)
  @driver.SessionDriver::set_now_ms(self.driver, now_ms)
}

///|
impl RelayConnectionDriver for RelayHarnessDriver with fn tick(self) {
  @driver.SessionDriver::tick(self.driver)
}

///|
impl RelayConnectionDriver for RelayHarnessDriver with fn next_deadline_ms(self) {
  @driver.SessionDriver::next_deadline_ms(self.driver)
}

///|
impl RelayConnectionDriver for RelayHarnessDriver with fn take_notices(self) {
  @driver.SessionDriver::take_notices(self.driver)
}

///|
impl RelayConnectionDriver for RelayHarnessDriver with fn take_opened_streams(
  self,
) {
  @driver.SessionDriver::take_opened_streams(self.driver)
}

///|
impl RelayConnectionDriver for RelayHarnessDriver with fn close(self) {
  self.closed.val = true
}

///|
fn relay_test_port(
  driver : @driver.SessionDriver[@test_support.ScriptedTransport],
  set_times : Ref[Array[UInt64]],
  closed : Ref[Bool],
) -> RelayConnectionPort {
  RelayConnectionPort::from_driver(driver=RelayHarnessDriver::{
    driver,
    set_times,
    closed,
  })
}

///|
fn RelayHarness::new(
  config~ : RelayConfig = RelayConfig::default(),
) -> RelayHarness {
  let closed : Ref[Bool] = Ref(false)
  let set_times : Ref[Array[UInt64]] = Ref([])
  let transport = @test_support.ScriptedTransport::new()
  let session = relay_session().unwrap()
  session.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  let driver = @driver.SessionDriver::new(
    transport,
    session,
    config.driver_config,
  )
  let port = relay_test_port(driver, set_times, closed)
  let core = RelayCore::new(config)
  let id = core.add_connection(port).unwrap()
  { core, transport, driver, set_times, id, closed, }
}

///|
fn RelayHarness::complete_control_open(self : RelayHarness) -> Unit raise {
  assert_true(self.transport.complete_open(Opened(StreamId(10))))
  ignore(self.transport.complete_send(StreamId(10), Written))
}

///|
fn RelayHarness::connect(self : RelayHarness) -> Unit raise {
  self.core.connected(self.id, Some({ enabled: true, max_length: 65535, }))
  self.complete_control_open()
  ignore(
    self.driver.receive(InboundStreamStarted(StreamId(11), Unidirectional)),
  )
  ignore(
    self.driver.receive(
      StreamData(
        StreamId(11),
        @protocol.encode_setup({ options: [], }).unwrap(),
      ),
    ),
  )
  self.core.cycle(0UL)
  ignore(self.transport.take_calls())
}

///|
fn RelayHarness::peer_publish(
  self : RelayHarness,
  stream : Int64,
  request_id : UInt64,
  track : @protocol.TrackName,
  track_alias~ : UInt64 = 1UL,
) -> Unit {
  ignore(
    self.driver.receive(InboundStreamStarted(StreamId(stream), Bidirectional)),
  )
  ignore(
    self.driver.receive(
      StreamData(
        StreamId(stream),
        @protocol.encode_publish({
          request_id,
          track,
          track_alias,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
  )
}

///|
fn RelayHarness::peer_subscribe(
  self : RelayHarness,
  stream : Int64,
  request_id : UInt64,
  track : @protocol.TrackName,
  parameters~ : Array[@protocol.MessageParameter] = [],
) -> Unit {
  ignore(
    self.driver.receive(InboundStreamStarted(StreamId(stream), Bidirectional)),
  )
  ignore(
    self.driver.receive(
      StreamData(
        StreamId(stream),
        @protocol.encode_subscribe({ request_id, track, parameters, }).unwrap(),
      ),
    ),
  )
}

///|
fn RelayHarness::peer_publish_namespace(
  self : RelayHarness,
  stream : Int64,
  request_id : UInt64,
  track_namespace : @protocol.TrackNamespace,
) -> Unit {
  ignore(
    self.driver.receive(InboundStreamStarted(StreamId(stream), Bidirectional)),
  )
  ignore(
    self.driver.receive(
      StreamData(
        StreamId(stream),
        @protocol.encode_publish_namespace({
          request_id,
          track_namespace,
          parameters: [],
        }).unwrap(),
      ),
    ),
  )
}

///|
fn RelayHarness::peer_subscribe_tracks(
  self : RelayHarness,
  stream : Int64,
  request_id : UInt64,
  prefix : @protocol.TrackNamespace,
) -> Unit {
  ignore(
    self.driver.receive(InboundStreamStarted(StreamId(stream), Bidirectional)),
  )
  ignore(
    self.driver.receive(
      StreamData(
        StreamId(stream),
        @protocol.encode_subscribe_tracks({
          request_id,
          track_namespace: prefix,
          parameters: [],
        }).unwrap(),
      ),
    ),
  )
}

///|
fn RelayHarness::saw_send_on(self : RelayHarness, stream : Int64) -> Bool {
  let calls = self.transport.take_calls()
  for call in calls {
    match call {
      Send(StreamId(id), _, _) => if id == stream { return true }
      _ => ()
    }
  }
  false
}

///|
fn RelayHarness::start_test_upstream_fetch(
  self : RelayHarness,
  track : @protocol.TrackName,
  token : @session.InboundRequest,
) -> (RelayConnection, UpstreamFetchJob) raise {
  let conn = self.core.connections.get(self.id).unwrap()
  let hub = self.core.tracks.get(track_key(track)).unwrap()
  assert_true(
    self.core.start_upstream_fetch(
      conn,
      token,
      hub,
      track_key(track),
      { group: 0UL, object: 0UL, },
      { group: 0UL, object: 4UL, },
      [],
      None,
    ),
  )
  assert_true(self.transport.complete_open(Opened(StreamId(60))))
  self.core.cycle(0UL)
  let job_id = conn.downstream_fetch_jobs.get(token.request_id()).unwrap()
  (conn, self.core.upstream_fetches.get(job_id).unwrap())
}

///|
test "scripted relay accepts PUBLISH and SUBSCRIBE without network I/O" {
  let harness = RelayHarness::new()
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  assert_true(harness.core.tracks.contains(track_key(track)))
  assert_eq(harness.core.tracks[track_key(track)].publishers.length(), 1)
  harness.peer_subscribe(41, 2UL, track)
  harness.core.cycle(0UL)
  assert_eq(harness.core.tracks[track_key(track)].links.length(), 1)
  assert_true(harness.saw_send_on(41))
}

///|
test "drain_driver_outputs drains chained driver output to stability" {
  let harness = RelayHarness::new()
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.drain_driver_outputs()
  assert_true(harness.core.tracks.contains(track_key(track)))
  assert_true(harness.driver.take_notices().is_empty())
}

///|
test "scripted relay expires rendezvous subscription at injected deadline" {
  let harness = RelayHarness::new()
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_subscribe(40, 0UL, track, parameters=[RendezvousTimeout(100UL)])
  harness.core.cycle(1000UL)
  assert_eq(harness.core.pending_subscriptions.length(), 1)
  assert_eq(harness.core.next_deadline_ms(), Some(1100UL))
  harness.core.cycle(1099UL)
  assert_eq(harness.core.pending_subscriptions.length(), 1)
  harness.core.cycle(1100UL)
  assert_eq(harness.core.pending_subscriptions.length(), 0)
  assert_true(harness.saw_send_on(40))
}

///|
test "scripted relay forwards core time to driver ticks" {
  let harness = RelayHarness::new()
  harness.connect()
  harness.set_times.val.clear()
  harness.core.cycle(1000UL)
  assert_false(harness.set_times.val.is_empty())
  for value in harness.set_times.val {
    assert_eq(value, 1000UL)
  }
  harness.set_times.val.clear()
  harness.core.cycle(400UL)
  assert_false(harness.set_times.val.is_empty())
  for value in harness.set_times.val {
    assert_eq(value, 1000UL)
  }
}

///|
test "relay core owns the clamped monotonic time" {
  let harness = RelayHarness::new()
  harness.connect()
  assert_eq(harness.core.current_time_ms(), 0UL)
  assert_eq(harness.core.advance_time(100UL), 100UL)
  assert_eq(harness.core.current_time_ms(), 100UL)
  assert_eq(harness.core.advance_time(40UL), 100UL)
  assert_eq(harness.core.current_time_ms(), 100UL)
  harness.core.cycle(90UL)
  assert_eq(harness.core.current_time_ms(), 100UL)
  harness.core.close()
  assert_eq(harness.core.advance_time(500UL), 100UL)
  assert_eq(harness.core.current_time_ms(), 100UL)
}

///|
test "connected ignores a closing connection and a failed driver" {
  let closing = RelayHarness::new()
  closing.core.transport_closed(closing.id)
  closing.core.connected(
    closing.id,
    Some({ enabled: true, max_length: 65535, }),
  )
  let closing_conn = closing.core.connections.get(closing.id).unwrap()
  assert_false(closing_conn.started)
  assert_true(closing.transport.take_calls().is_empty())

  let failed = RelayHarness::new()
  ignore(failed.driver.receive(TransportFailed(Unavailable)))
  assert_true(failed.driver.failed())
  ignore(failed.transport.take_calls())
  failed.core.connected(failed.id, Some({ enabled: true, max_length: 65535, }))
  let failed_conn = failed.core.connections.get(failed.id).unwrap()
  assert_false(failed_conn.started)
  assert_true(failed.transport.take_calls().is_empty())
}

///|
test "rendezvous deadline expires after queued PUBLISH is delivered" {
  let harness = RelayHarness::new()
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_subscribe(40, 0UL, track, parameters=[RendezvousTimeout(100UL)])
  harness.core.cycle(1000UL)
  assert_eq(harness.core.pending_subscriptions.length(), 1)
  harness.peer_publish(41, 2UL, track)
  harness.core.cycle(1100UL)
  assert_eq(harness.core.pending_subscriptions.length(), 0)
  assert_true(harness.core.tracks.contains(track_key(track)))
  assert_eq(harness.core.tracks[track_key(track)].links.length(), 1)
}

///|
test "outgoing target retires when its pending-open buffer exceeds the cap" {
  let config = {
    ..RelayConfig::default(),
    max_buffered_bytes_per_destination: 32UL,
  }
  let harness = RelayHarness::new(config~)
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  harness.peer_subscribe(41, 2UL, track)
  harness.core.cycle(0UL)
  let header = test_object_header(1UL, 0UL)
  ignore(
    harness.driver.receive(InboundStreamStarted(StreamId(50), Unidirectional)),
  )
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(50),
        @protocol.encode_subgroup_stream(header, [
          test_object_frame(0UL, b"1234"),
        ]).unwrap(),
      ),
    ),
  )
  harness.core.cycle(0UL)
  let conn = harness.core.connections.get(harness.id).unwrap()
  assert_eq(conn.targets.length(), 1)
  let target = conn.targets.get(1L).unwrap()
  assert_true(target.stream is None)
  assert_eq(target.buffered_bytes, 20UL)
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(50),
        @protocol.encode_subgroup_frame(
          header,
          Some(0UL),
          test_object_frame(1UL, b"12345678"),
        ).unwrap(),
      ),
    ),
  )
  harness.core.cycle(0UL)
  assert_eq(conn.targets.length(), 0)
  assert_eq(conn.targets_by_token.length(), 0)
  let link = only_track_link(harness.core.tracks[track_key(track)])
  assert_true(link.active_targets.is_empty())
}

///|
test "relay buffer accounting charges a fixed per-frame overhead" {
  assert_eq(subgroup_frame_bytes(test_object_frame(0UL, b"")), 16UL)
  assert_eq(subgroup_frame_bytes(test_object_frame(0UL, b"x")), 17UL)
  let range_end = UpstreamFetchRangeEnd({
    group_id: 0UL,
    object_id: 0UL,
    kind: EndOfUnknownRange,
  })
  assert_eq(upstream_fetch_frame_bytes(range_end), 16UL)
  let object = @protocol.FetchObject::{
    group_id: 0UL,
    subgroup_id: Some(0UL),
    object_id: 0UL,
    publisher_priority: 0,
    datagram_forwarding: false,
    properties: b"",
    payload: b"",
  }
  assert_eq(upstream_fetch_frame_bytes(UpstreamFetchObject(object, None)), 16UL)
}

///|
test "zero-byte frames still count against a zero buffer cap" {
  let config = {
    ..RelayConfig::default(),
    max_buffered_bytes_per_destination: 0UL,
  }
  let harness = RelayHarness::new(config~)
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  harness.peer_subscribe(41, 2UL, track)
  harness.core.cycle(0UL)
  let header = test_object_header(1UL, 0UL)
  ignore(
    harness.driver.receive(InboundStreamStarted(StreamId(50), Unidirectional)),
  )
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(50),
        @protocol.encode_subgroup_stream(header, [test_object_frame(0UL, b"")]).unwrap(),
      ),
    ),
  )
  harness.core.cycle(0UL)
  let conn = harness.core.connections.get(harness.id).unwrap()
  assert_eq(conn.targets.length(), 0)
  assert_eq(conn.targets_by_token.length(), 0)
  let link = only_track_link(harness.core.tracks[track_key(track)])
  assert_true(link.active_targets.is_empty())
}

///|
test "relayed upstream FETCH job retires and cancels upstream at its buffer cap" {
  let config = {
    ..RelayConfig::default(),
    max_buffered_bytes_per_destination: 32UL,
  }
  let harness = RelayHarness::new(config~)
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  let conn = harness.core.connections.get(harness.id).unwrap()
  let hub = harness.core.tracks.get(track_key(track)).unwrap()
  let token = @session.InboundRequest::new(8UL, 50)
  assert_true(
    harness.core.start_upstream_fetch(
      conn,
      token,
      hub,
      track_key(track),
      { group: 0UL, object: 0UL, },
      { group: 0UL, object: 4UL, },
      [],
      None,
    ),
  )
  assert_true(harness.transport.complete_open(Opened(StreamId(60))))
  harness.core.cycle(0UL)
  let job_id = conn.downstream_fetch_jobs.get(RequestId(8UL)).unwrap()
  let job = harness.core.upstream_fetches.get(job_id).unwrap()
  let upstream_request = job.upstream_request_id
  job.downstream_accepted = true
  assert_false(job.downstream_stream_open)
  ignore(harness.transport.take_calls())
  let small = @protocol.FetchObject::{
    group_id: 0UL,
    subgroup_id: Some(0UL),
    object_id: 0UL,
    publisher_priority: 0,
    datagram_forwarding: false,
    properties: b"",
    payload: b"1234",
  }
  harness.core.handle_upstream_fetch_object(conn, upstream_request, small)
  assert_eq(harness.core.upstream_fetches.length(), 1)
  assert_eq(job.buffered_bytes, 20UL)
  let big = @protocol.FetchObject::{
    ..small,
    object_id: 1UL,
    payload: b"12345678",
  }
  harness.core.handle_upstream_fetch_object(conn, upstream_request, big)
  assert_eq(harness.core.upstream_fetches.length(), 0)
  assert_true(job.closed)
  assert_eq(conn.downstream_fetch_jobs.length(), 0)
  assert_eq(conn.upstream_fetch_jobs.length(), 0)
  let calls = harness.transport.take_calls()
  assert_true(transport_has_abort_on(calls, 60))
}

///|
test "relayed upstream FETCH job aborts when residual buffered frames exceed the cap" {
  let config = {
    ..RelayConfig::default(),
    max_buffered_bytes_per_destination: 32UL,
  }
  let harness = RelayHarness::new(config~)
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  let token = @session.InboundRequest::new(8UL, 50)
  let (conn, job) = harness.start_test_upstream_fetch(track, token)
  let upstream_request = job.upstream_request_id
  job.downstream_accepted = true
  job.downstream_stream_open = true
  harness.core.transport_closed(harness.id)
  ignore(harness.transport.take_calls())
  let big = @protocol.FetchObject::{
    group_id: 0UL,
    subgroup_id: Some(0UL),
    object_id: 0UL,
    publisher_priority: 0,
    datagram_forwarding: false,
    properties: b"",
    payload: b"12345678901234567890",
  }
  harness.core.handle_upstream_fetch_object(conn, upstream_request, big)
  assert_eq(harness.core.upstream_fetches.length(), 0)
  assert_true(job.closed)
  assert_eq(job.buffered_bytes, 0UL)
  assert_true(job.buffered.is_empty())
  assert_eq(conn.downstream_fetch_jobs.length(), 0)
  assert_eq(conn.upstream_fetch_jobs.length(), 0)
}

///|
test "relayed upstream FETCH range end counts toward the residual buffer cap" {
  let config = {
    ..RelayConfig::default(),
    max_buffered_bytes_per_destination: 8UL,
  }
  let harness = RelayHarness::new(config~)
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  let token = @session.InboundRequest::new(8UL, 50)
  let (conn, job) = harness.start_test_upstream_fetch(track, token)
  let upstream_request = job.upstream_request_id
  job.downstream_accepted = true
  job.downstream_stream_open = true
  harness.core.transport_closed(harness.id)
  ignore(harness.transport.take_calls())
  harness.core.handle_upstream_fetch_range_end(conn, upstream_request, {
    group_id: 0UL,
    object_id: 0UL,
    kind: EndOfUnknownRange,
  })
  assert_eq(harness.core.upstream_fetches.length(), 0)
  assert_true(job.closed)
  assert_eq(job.buffered_bytes, 0UL)
  assert_true(job.buffered.is_empty())
}

///|
test "retained track cache is reclaimed for a new track at max_tracks" {
  let config = { ..RelayConfig::default(), max_tracks: 1UL, }
  let harness = RelayHarness::new(config~)
  harness.connect()
  let track_a = @protocol.TrackName::from_utf8_field("demo", "a")
  let key_a = track_key(track_a)
  harness.peer_publish(40, 0UL, track_a)
  harness.core.cycle(0UL)
  ignore(
    harness.driver.receive(InboundStreamStarted(StreamId(50), Unidirectional)),
  )
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(50),
        @protocol.encode_subgroup_stream(test_object_header(1UL, 0UL), [
          test_object_frame(0UL, b"cached"),
        ]).unwrap(),
      ),
    ),
  )
  harness.core.cycle(0UL)
  let hub_a = harness.core.tracks.get(key_a).unwrap()
  assert_true(hub_a.cache.objects.contains(cache_object_key(0UL, 0UL)))
  ignore(harness.driver.receive(InboundStreamFinished(StreamId(50))))
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_publish_done({
          code: 0UL,
          stream_count: 1UL,
          reason: b"",
        }).unwrap(),
      ),
    ),
  )
  harness.core.cycle(0UL)
  assert_true(harness.core.tracks.contains(key_a))
  assert_true(harness.core.tracks[key_a].publishers.is_empty())

  let track_b = @protocol.TrackName::from_utf8_field("demo", "b")
  let key_b = track_key(track_b)
  harness.peer_publish(42, 2UL, track_b, track_alias=2UL)
  harness.core.cycle(0UL)
  assert_false(harness.core.tracks.contains(key_a))
  assert_true(harness.core.tracks.contains(key_b))
  assert_true(hub_a.cache.objects.is_empty())
  assert_eq(hub_a.cache.tail, None)
  assert_true(harness.core.tracks[key_b].cache.objects.is_empty())
}

///|
test "retained track is untouched when replacement publication is not accepted" {
  let config = { ..RelayConfig::default(), max_tracks: 1UL, }
  let harness = RelayHarness::new(config~)
  harness.connect()
  let track_a = @protocol.TrackName::from_utf8_field("demo", "a")
  let key_a = track_key(track_a)
  harness.peer_publish(40, 0UL, track_a)
  harness.core.cycle(0UL)
  let hub_a = harness.core.tracks.get(key_a).unwrap()
  hub_a.cache.put(cached_test_object(0UL, 0UL, b"cached"))
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_publish_done({
          code: 0UL,
          stream_count: 0UL,
          reason: b"",
        }).unwrap(),
      ),
    ),
  )
  harness.core.cycle(0UL)
  assert_true(
    harness.core.tracks.get(key_a).unwrap().cache.objects.contains(
      cache_object_key(0UL, 0UL),
    ),
  )
  let conn = harness.core.connections.get(harness.id).unwrap()
  let track_b = @protocol.TrackName::from_utf8_field("demo", "b")
  let key_b = track_key(track_b)
  harness.core.handle_publication(
    conn,
    @session.InboundRequest::new(2UL, 42),
    track_b,
    [],
    b"",
  )
  assert_true(harness.core.tracks.contains(key_a))
  assert_false(harness.core.tracks.contains(key_b))
  assert_true(
    harness.core.tracks.get(key_a).unwrap().cache.objects.contains(
      cache_object_key(0UL, 0UL),
    ),
  )
  assert_eq(harness.core.tracks.length(), 1)
}

///|
test "retained track reclamation picks the oldest creation sequence" {
  let config = { ..RelayConfig::default(), max_tracks: 2UL, }
  let harness = RelayHarness::new(config~)
  harness.connect()
  let track_a = @protocol.TrackName::from_utf8_field("demo", "a")
  let track_b = @protocol.TrackName::from_utf8_field("demo", "b")
  let key_a = track_key(track_a)
  let key_b = track_key(track_b)
  harness.peer_publish(40, 0UL, track_a)
  harness.core.cycle(0UL)
  harness.peer_publish(42, 2UL, track_b, track_alias=2UL)
  harness.core.cycle(0UL)
  assert_eq(harness.core.tracks.length(), 2)
  let hub_a = harness.core.tracks.get(key_a).unwrap()
  let hub_b = harness.core.tracks.get(key_b).unwrap()
  hub_a.cache.put(cached_test_object(0UL, 0UL, b"a"))
  hub_b.cache.put(cached_test_object(0UL, 0UL, b"b"))
  let done_a = @protocol.encode_publish_done({
    code: 0UL,
    stream_count: 0UL,
    reason: b"",
  }).unwrap()
  let done_b = @protocol.encode_publish_done({
    code: 0UL,
    stream_count: 0UL,
    reason: b"",
  }).unwrap()
  ignore(harness.driver.receive(StreamData(StreamId(40), done_a)))
  ignore(harness.driver.receive(StreamData(StreamId(42), done_b)))
  harness.core.cycle(0UL)
  assert_true(harness.core.tracks.contains(key_a))
  assert_true(harness.core.tracks.contains(key_b))
  let track_c = @protocol.TrackName::from_utf8_field("demo", "c")
  let key_c = track_key(track_c)
  harness.peer_publish(44, 4UL, track_c, track_alias=3UL)
  harness.core.cycle(0UL)
  assert_false(harness.core.tracks.contains(key_a))
  assert_true(harness.core.tracks.contains(key_b))
  assert_true(harness.core.tracks.contains(key_c))
  assert_true(hub_a.cache.objects.is_empty())
  assert_true(hub_b.cache.objects.contains(cache_object_key(0UL, 0UL)))
}

///|
test "new track is rejected when no retained track can be reclaimed" {
  let config = { ..RelayConfig::default(), max_tracks: 1UL, }
  let harness = RelayHarness::new(config~)
  harness.connect()
  let track_a = @protocol.TrackName::from_utf8_field("demo", "a")
  let key_a = track_key(track_a)
  harness.peer_publish(40, 0UL, track_a)
  harness.core.cycle(0UL)
  assert_eq(harness.core.tracks.length(), 1)
  ignore(harness.transport.take_calls())
  let track_b = @protocol.TrackName::from_utf8_field("demo", "b")
  let key_b = track_key(track_b)
  harness.peer_publish(42, 2UL, track_b, track_alias=2UL)
  harness.core.cycle(0UL)
  assert_true(harness.core.connection_exists(harness.id))
  assert_false(harness.core.tracks.contains(key_b))
  assert_eq(harness.core.tracks.length(), 1)
  assert_eq(harness.core.tracks[key_a].publishers.length(), 1)
  let calls = harness.transport.take_calls()
  assert_true(transport_has_request_error(calls, 42, 0x9UL))
}

///|
test "scripted relay closes the connection port during cleanup" {
  let harness = RelayHarness::new()
  harness.connect()
  harness.core.transport_closed(harness.id)
  harness.core.cycle(0UL)
  assert_false(harness.core.connection_exists(harness.id))
  assert_true(harness.closed.val)
}

///|
test "retry deadline saturates instead of wrapping near max time" {
  let harness = RelayHarness::new()
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  harness.peer_subscribe(41, 2UL, track)
  harness.core.cycle(0UL)
  let link = only_track_link(harness.core.tracks[track_key(track)])
  link.pending_done = Some({ code: 2UL, reason: b"", })
  link.active_targets[999L] = true
  let now = 0xfffffffffffffff6UL
  assert_eq(harness.core.advance_time(now), now)
  harness.core.schedule_publish_done_retry(harness.id, link)
  harness.core.retry_pending_done()
  assert_eq(harness.core.next_deadline_ms(), Some(0xffffffffffffffffUL))
  assert_true(harness.core.next_deadline_ms().unwrap() >= now)
}

///|
test "scripted relay cleans up a connection without datagram capability" {
  let harness = RelayHarness::new()
  harness.core.connected(harness.id, None)
  harness.core.cycle(0UL)
  assert_false(harness.core.connection_exists(harness.id))
  assert_true(harness.closed.val)
}

///|
test "scripted relay close is idempotent and releases deadlines" {
  let harness = RelayHarness::new()
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_subscribe(40, 0UL, track, parameters=[RendezvousTimeout(100UL)])
  harness.core.cycle(1000UL)
  assert_eq(harness.core.next_deadline_ms(), Some(1100UL))
  harness.core.close()
  harness.core.close()
  assert_true(harness.core.closed())
  assert_true(harness.closed.val)
  assert_false(harness.core.connection_exists(harness.id))
  assert_eq(harness.core.next_deadline_ms(), None)
}

///|
test "next deadline wakes immediately for queued cleanup and closing connections" {
  let closed = RelayHarness::new()
  closed.core.transport_closed(closed.id)
  assert_eq(closed.core.next_deadline_ms(), Some(closed.core.current_time_ms()))
  closed.core.cycle(0UL)
  assert_eq(closed.core.next_deadline_ms(), None)

  let refused = RelayHarness::new()
  refused.core.connected(refused.id, None)
  assert_eq(
    refused.core.next_deadline_ms(),
    Some(refused.core.current_time_ms()),
  )
  refused.core.cycle(0UL)
  assert_eq(refused.core.next_deadline_ms(), None)
}

///|
test "max_connections rejects an extra connection and closes its port" {
  let config = { ..RelayConfig::default(), max_connections: 1UL, }
  let harness = RelayHarness::new(config~)
  let closed : Ref[Bool] = Ref(false)
  let transport = @test_support.ScriptedTransport::new()
  let session = relay_session().unwrap()
  let driver = @driver.SessionDriver::new(
    transport,
    session,
    config.driver_config,
  )
  let port = relay_test_port(driver, Ref([]), closed)
  assert_eq(harness.core.add_connection(port), None)
  assert_true(closed.val)
  assert_eq(harness.core.connection_ids(), [harness.id])
}

///|
test "max_namespaces rejects a new namespace publication with EXCESSIVE_LOAD" {
  let config = { ..RelayConfig::default(), max_namespaces: 1UL, }
  let harness = RelayHarness::new(config~)
  harness.connect()
  let namespace_a = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let namespace_b = @protocol.TrackNamespace::{ fields: [b"other"], }
  harness.peer_publish_namespace(40, 0UL, namespace_a)
  harness.core.cycle(0UL)
  assert_true(harness.core.namespaces.contains(namespace_key(namespace_a)))
  assert_eq(harness.core.namespaces.length(), 1)
  ignore(harness.transport.take_calls())
  harness.peer_publish_namespace(42, 2UL, namespace_b)
  harness.core.cycle(0UL)
  assert_false(harness.core.namespaces.contains(namespace_key(namespace_b)))
  assert_eq(harness.core.namespaces.length(), 1)
  let calls = harness.transport.take_calls()
  assert_true(transport_has_request_error(calls, 42, 0x9UL))
  harness.peer_publish_namespace(44, 4UL, namespace_a)
  harness.core.cycle(0UL)
  assert_eq(harness.core.namespaces.length(), 1)
  assert_eq(
    harness.core.namespaces[namespace_key(namespace_a)].publishers.length(),
    2,
  )
}

///|
test "port set_time receives the clamped core time before connected" {
  let harness = RelayHarness::new()
  assert_eq(harness.core.advance_time(700UL), 700UL)
  harness.set_times.val.clear()
  harness.core.connected(
    harness.id,
    Some({ enabled: true, max_length: 65535, }),
  )
  assert_false(harness.set_times.val.is_empty())
  for value in harness.set_times.val {
    assert_eq(value, 700UL)
  }
}

///|
test "relayed upstream FETCH deadline is reported and refreshed on progress" {
  let harness = RelayHarness::new()
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  let token = @session.InboundRequest::new(8UL, 50)
  let (conn, job) = harness.start_test_upstream_fetch(track, token)
  assert_eq(job.deadline_ms, Some(60000UL))
  assert_eq(harness.core.next_deadline_ms(), Some(60000UL))
  let upstream_request = job.upstream_request_id
  ignore(harness.core.advance_time(30000UL))
  harness.core.handle_upstream_fetch_object(conn, upstream_request, {
    group_id: 0UL,
    subgroup_id: Some(0UL),
    object_id: 0UL,
    publisher_priority: 0,
    datagram_forwarding: false,
    properties: b"",
    payload: b"",
  })
  assert_eq(job.deadline_ms, Some(90000UL))
  assert_eq(harness.core.next_deadline_ms(), Some(90000UL))
  ignore(harness.core.advance_time(40000UL))
  harness.core.handle_upstream_fetch_range_end(conn, upstream_request, {
    group_id: 0UL,
    object_id: 0UL,
    kind: EndOfUnknownRange,
  })
  assert_eq(job.deadline_ms, Some(100000UL))
  ignore(harness.core.advance_time(50000UL))
  harness.core.handle_upstream_fetch_finished(conn, upstream_request)
  assert_eq(job.deadline_ms, Some(110000UL))
}

///|
test "upstream fetch job limit rejects new jobs and zero wait disables deadlines" {
  let config = {
    ..RelayConfig::default(),
    max_upstream_fetch_jobs: 1UL,
    max_request_wait_ms: 0UL,
  }
  let harness = RelayHarness::new(config~)
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  let conn = harness.core.connections.get(harness.id).unwrap()
  let hub = harness.core.tracks.get(track_key(track)).unwrap()
  let token = @session.InboundRequest::new(8UL, 50)
  assert_true(
    harness.core.start_upstream_fetch(
      conn,
      token,
      hub,
      track_key(track),
      { group: 0UL, object: 0UL, },
      { group: 0UL, object: 4UL, },
      [],
      None,
    ),
  )
  assert_true(harness.transport.complete_open(Opened(StreamId(60))))
  harness.core.cycle(0UL)
  let job_id = conn.downstream_fetch_jobs.get(RequestId(8UL)).unwrap()
  let job = harness.core.upstream_fetches.get(job_id).unwrap()
  assert_eq(job.deadline_ms, None)
  assert_true(harness.core.next_deadline_ms() is None)
  harness.core.cycle(1000000UL)
  assert_eq(harness.core.upstream_fetches.length(), 1)
  assert_false(job.closed)
  let second = @session.InboundRequest::new(10UL, 52)
  assert_false(
    harness.core.start_upstream_fetch(
      conn,
      second,
      hub,
      track_key(track),
      { group: 0UL, object: 0UL, },
      { group: 0UL, object: 4UL, },
      [],
      None,
    ),
  )
  assert_eq(harness.core.upstream_fetches.length(), 1)
}

///|
test "FETCH_UPDATE with unsupported parameters releases the relayed upstream job" {
  let harness = RelayHarness::new()
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  let token = @session.InboundRequest::new(8UL, 50)
  let (conn, job) = harness.start_test_upstream_fetch(track, token)
  ignore(harness.transport.take_calls())
  let update = @session.InboundRequestUpdate::new(8UL, 10UL, 50)
  harness.core.handle_fetch_update(conn, update, [GroupOrder(Descending)])
  assert_eq(harness.core.upstream_fetches.length(), 0)
  assert_true(job.closed)
  assert_eq(conn.downstream_fetch_jobs.length(), 0)
  assert_eq(conn.upstream_fetch_jobs.length(), 0)
  let calls = harness.transport.take_calls()
  assert_true(transport_has_abort_on(calls, 60))
}

///|
test "peer FETCH_UPDATE rejection notice releases the relayed upstream job" {
  let harness = RelayHarness::new()
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  let token = @session.InboundRequest::new(8UL, 50)
  let (conn, job) = harness.start_test_upstream_fetch(track, token)
  ignore(harness.transport.take_calls())
  let update = @session.InboundRequestUpdate::new(8UL, 10UL, 50)
  let error = @protocol.RequestErrorMessage::{
    code: 0x0UL,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  harness.core.handle_fetch_notice(
    conn,
    PeerFetchUpdateRejectedNotice(update, error),
  )
  assert_eq(harness.core.upstream_fetches.length(), 0)
  assert_true(job.closed)
  assert_eq(conn.downstream_fetch_jobs.length(), 0)
  assert_eq(conn.upstream_fetch_jobs.length(), 0)
  let calls = harness.transport.take_calls()
  assert_true(transport_has_abort_on(calls, 60))
}

///|
test "retry deadline is not pushed forward by unrelated cycles" {
  let harness = RelayHarness::new()
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  harness.peer_subscribe(41, 2UL, track)
  harness.core.cycle(0UL)
  let link = only_track_link(harness.core.tracks[track_key(track)])
  link.pending_done = Some({ code: 2UL, reason: b"", })
  link.active_targets[999L] = true
  harness.core.schedule_publish_done_retry(harness.id, link)
  harness.core.cycle(0UL)
  assert_eq(harness.core.retry_deadline_ms, Some(10UL))
  harness.core.cycle(5UL)
  assert_eq(harness.core.retry_deadline_ms, Some(10UL))
  harness.core.cycle(10UL)
  assert_eq(harness.core.retry_deadline_ms, Some(30UL))
}

///|
test "retry timer is scheduled when publish done becomes retryable outside retry pass" {
  let harness = RelayHarness::new()
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  harness.peer_subscribe(41, 2UL, track)
  harness.core.cycle(0UL)
  let header = test_object_header(1UL, 0UL)
  ignore(
    harness.driver.receive(InboundStreamStarted(StreamId(50), Unidirectional)),
  )
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(50),
        @protocol.encode_subgroup_stream(header, [test_object_frame(0UL, b"x")]).unwrap(),
      ),
    ),
  )
  harness.core.cycle(0UL)
  let link = only_track_link(harness.core.tracks[track_key(track)])
  link.active_targets.clear()
  link.pending_done = Some({ code: 2UL, reason: b"", })
  ignore(harness.core.advance_time(500UL))
  harness.core.try_complete_link(link)
  assert_true(link.retry_on_timer)
  assert_eq(harness.core.retry_deadline_ms, Some(510UL))
  assert_eq(harness.core.next_deadline_ms(), Some(510UL))
}

///|
test "permanent publish done error retires the link" {
  let harness = RelayHarness::new()
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  harness.peer_subscribe(41, 2UL, track)
  harness.core.cycle(0UL)
  ignore(harness.transport.take_calls())
  let link = only_track_link(harness.core.tracks[track_key(track)])
  link.pending_done = Some({ code: 2UL, reason: Bytes::make(1025, b'x'), })
  harness.core.try_complete_link(link)
  assert_eq(harness.core.tracks[track_key(track)].links.length(), 0)
  assert_true(link.done_sent)
  assert_false(link.active)
  assert_true(link.pending_done is None)
  assert_false(link.retry_on_timer)
  assert_eq(harness.core.retry_deadline_ms, None)
  let conn = harness.core.connections.get(harness.id).unwrap()
  assert_true(conn.links_by_id.is_empty())
  assert_true(conn.links_by_stream.is_empty())
  assert_true(conn.registrations.is_empty())
  let calls = harness.transport.take_calls()
  assert_true(transport_has_publish_done(calls, 41))
}

///|
test "republish refreshes retained track creation sequence for reclamation" {
  let config = { ..RelayConfig::default(), max_tracks: 2UL, }
  let harness = RelayHarness::new(config~)
  harness.connect()
  let track_a = @protocol.TrackName::from_utf8_field("demo", "a")
  let track_b = @protocol.TrackName::from_utf8_field("demo", "b")
  let key_a = track_key(track_a)
  let key_b = track_key(track_b)
  harness.peer_publish(40, 0UL, track_a)
  harness.core.cycle(0UL)
  harness.peer_publish(42, 2UL, track_b, track_alias=2UL)
  harness.core.cycle(0UL)
  let hub_a = harness.core.tracks.get(key_a).unwrap()
  let hub_b = harness.core.tracks.get(key_b).unwrap()
  hub_a.cache.put(cached_test_object(0UL, 0UL, b"a"))
  hub_b.cache.put(cached_test_object(0UL, 0UL, b"b"))
  let done_a = @protocol.encode_publish_done({
    code: 0UL,
    stream_count: 0UL,
    reason: b"",
  }).unwrap()
  let done_b = @protocol.encode_publish_done({
    code: 0UL,
    stream_count: 0UL,
    reason: b"",
  }).unwrap()
  ignore(harness.driver.receive(StreamData(StreamId(40), done_a)))
  ignore(harness.driver.receive(StreamData(StreamId(42), done_b)))
  harness.core.cycle(0UL)
  harness.peer_publish(44, 4UL, track_a, track_alias=3UL)
  harness.core.cycle(0UL)
  assert_eq(hub_a.publishers.length(), 1)
  assert_true(hub_a.cache.objects.is_empty())
  hub_a.cache.put(cached_test_object(0UL, 0UL, b"a2"))
  let done_republished = @protocol.encode_publish_done({
    code: 0UL,
    stream_count: 0UL,
    reason: b"",
  }).unwrap()
  ignore(harness.driver.receive(StreamData(StreamId(44), done_republished)))
  harness.core.cycle(0UL)
  let track_c = @protocol.TrackName::from_utf8_field("demo", "c")
  let key_c = track_key(track_c)
  harness.peer_publish(46, 6UL, track_c, track_alias=4UL)
  harness.core.cycle(0UL)
  assert_true(harness.core.tracks.contains(key_a))
  assert_false(harness.core.tracks.contains(key_b))
  assert_true(harness.core.tracks.contains(key_c))
  assert_true(hub_a.cache.objects.contains(cache_object_key(0UL, 0UL)))
  assert_true(hub_b.cache.objects.is_empty())
}

///|
test "retained track referenced by a pending subscription is not reclaimed" {
  let config = { ..RelayConfig::default(), max_tracks: 1UL, }
  let harness = RelayHarness::new(config~)
  harness.connect()
  let track_a = @protocol.TrackName::from_utf8_field("demo", "a")
  let key_a = track_key(track_a)
  harness.peer_publish(40, 0UL, track_a)
  harness.core.cycle(0UL)
  let hub_a = harness.core.tracks.get(key_a).unwrap()
  hub_a.cache.put(cached_test_object(0UL, 0UL, b"a"))
  let done_a = @protocol.encode_publish_done({
    code: 0UL,
    stream_count: 0UL,
    reason: b"",
  }).unwrap()
  ignore(harness.driver.receive(StreamData(StreamId(40), done_a)))
  harness.core.cycle(0UL)
  harness.peer_subscribe(50, 2UL, track_a, parameters=[
    RendezvousTimeout(100000UL),
  ])
  harness.core.cycle(0UL)
  assert_eq(harness.core.pending_subscriptions.length(), 1)
  ignore(harness.transport.take_calls())
  let track_b = @protocol.TrackName::from_utf8_field("demo", "b")
  let key_b = track_key(track_b)
  harness.peer_publish(42, 4UL, track_b, track_alias=2UL)
  harness.core.cycle(0UL)
  assert_true(harness.core.tracks.contains(key_a))
  assert_false(harness.core.tracks.contains(key_b))
  assert_eq(harness.core.tracks.length(), 1)
  let calls = harness.transport.take_calls()
  assert_true(transport_has_request_error(calls, 42, 0x9UL))
  harness.core.cycle(60000UL)
  assert_eq(harness.core.pending_subscriptions.length(), 0)
  let track_c = @protocol.TrackName::from_utf8_field("demo", "c")
  let key_c = track_key(track_c)
  harness.peer_publish(44, 6UL, track_c, track_alias=3UL)
  harness.core.cycle(60000UL)
  assert_false(harness.core.tracks.contains(key_a))
  assert_true(harness.core.tracks.contains(key_c))
}

///|
test "skipped entries are pruned when tracks disappear" {
  let config = { ..RelayConfig::default(), max_tracks: 1UL, }
  let harness = RelayHarness::new(config~)
  harness.connect()
  let track_a = @protocol.TrackName::from_utf8_field("demo", "a")
  let key_a = track_key(track_a)
  harness.peer_publish(40, 0UL, track_a)
  harness.core.cycle(0UL)
  let hub_a = harness.core.tracks.get(key_a).unwrap()
  hub_a.cache.put(cached_test_object(0UL, 0UL, b"a"))
  let done_a = @protocol.encode_publish_done({
    code: 0UL,
    stream_count: 0UL,
    reason: b"",
  }).unwrap()
  ignore(harness.driver.receive(StreamData(StreamId(40), done_a)))
  harness.core.cycle(0UL)
  assert_true(harness.core.tracks.contains(key_a))
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  harness.peer_subscribe_tracks(42, 2UL, prefix)
  harness.core.cycle(0UL)
  let conn = harness.core.connections.get(harness.id).unwrap()
  let registration = conn.subscribe_tracks.get(RequestId(2UL)).unwrap()
  registration.skipped[key_a] = true
  assert_true(registration.skipped.contains(key_a))
  let track_b = @protocol.TrackName::from_utf8_field("demo", "b")
  let key_b = track_key(track_b)
  harness.peer_publish(44, 4UL, track_b, track_alias=2UL)
  harness.core.cycle(0UL)
  assert_false(harness.core.tracks.contains(key_a))
  assert_true(harness.core.tracks.contains(key_b))
  assert_false(registration.skipped.contains(key_a))
  registration.skipped[key_b] = true
  let done_b = @protocol.encode_publish_done({
    code: 0UL,
    stream_count: 0UL,
    reason: b"",
  }).unwrap()
  ignore(harness.driver.receive(StreamData(StreamId(44), done_b)))
  harness.core.cycle(0UL)
  assert_false(harness.core.tracks.contains(key_b))
  assert_false(registration.skipped.contains(key_b))
}
