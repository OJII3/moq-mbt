///|
priv struct RelayPeer {
  core : RelayCore
  transport : @test_support.ScriptedTransport
  driver : @driver.SessionDriver[@test_support.ScriptedTransport]
  id : Int64
}

///|
fn RelayPeer::new(core : RelayCore) -> RelayPeer {
  let closed : Ref[Bool] = Ref(false)
  let transport = @test_support.ScriptedTransport::new()
  let session = relay_session().unwrap()
  session.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  let driver = @driver.SessionDriver::new(
    transport,
    session,
    @driver.SessionDriverConfig::default(),
  )
  let operations = driver.operations()
  let port = RelayConnectionPort::new(
    operations~,
    failed=fn() { driver.failed() },
    receive=fn(event) { driver.receive(event) },
    tick=fn(now_ms) {
      driver.set_now_ms(now_ms)
      driver.tick()
    },
    next_deadline_ms=fn() { driver.next_deadline_ms() },
    take_notices=fn() { driver.take_notices() },
    take_opened_streams=fn() { driver.take_opened_streams() },
    close=fn() { closed.val = true },
  )
  let id = core.add_connection(port).unwrap()
  { core, transport, driver, id, }
}

///|
fn RelayPeer::connect(self : RelayPeer) -> Unit raise {
  self.core.connected(self.id, Some((true, 65535)))
  assert_true(self.transport.complete_open(Opened(StreamId(10))))
  ignore(self.transport.complete_send(StreamId(10), Written))
  self.driver.receive(InboundStreamStarted(StreamId(11), Unidirectional))
  self.driver.receive(
    StreamData(StreamId(11), @protocol.encode_setup({ options: [], }).unwrap()),
  )
  self.core.cycle(0UL)
  ignore(self.transport.take_calls())
}

///|
fn RelayPeer::publish(
  self : RelayPeer,
  stream : Int64,
  request_id : UInt64,
  track : @protocol.TrackName,
) -> Unit {
  self.driver.receive(InboundStreamStarted(StreamId(stream), Bidirectional))
  self.driver.receive(
    StreamData(
      StreamId(stream),
      @protocol.encode_publish({
        request_id,
        track,
        track_alias: 1UL,
        parameters: [],
        properties: b"",
      }).unwrap(),
    ),
  )
}

///|
fn RelayPeer::subscribe(
  self : RelayPeer,
  stream : Int64,
  request_id : UInt64,
  track : @protocol.TrackName,
) -> Unit {
  self.driver.receive(InboundStreamStarted(StreamId(stream), Bidirectional))
  self.driver.receive(
    StreamData(
      StreamId(stream),
      @protocol.encode_subscribe({ request_id, track, parameters: [], }).unwrap(),
    ),
  )
}

///|
fn RelayPeer::subscribe_tracks(
  self : RelayPeer,
  stream : Int64,
  request_id : UInt64,
  prefix : @protocol.TrackNamespace,
) -> Unit {
  self.driver.receive(InboundStreamStarted(StreamId(stream), Bidirectional))
  self.driver.receive(
    StreamData(
      StreamId(stream),
      @protocol.encode_subscribe_tracks({
        request_id,
        track_namespace: prefix,
        parameters: [],
      }).unwrap(),
    ),
  )
}

///|
fn RelayPeer::subscribe_tracks_update(
  self : RelayPeer,
  stream : Int64,
  update_id : UInt64,
  prefix : @protocol.TrackNamespace,
) -> Unit {
  self.driver.receive(
    StreamData(
      StreamId(stream),
      @protocol.encode_request_update({
        request_id: update_id,
        parameters: [{ kind: 0x34UL, value: NamespacePrefix(prefix), }],
      }).unwrap(),
    ),
  )
}

///|
fn peer_accept_local_publish(peer : RelayPeer, stream : Int64) -> Unit {
  peer.driver.receive(
    StreamData(
      StreamId(stream),
      @protocol.encode_request_ok({ parameters: [], properties: b"", }).unwrap(),
    ),
  )
}

///|
fn test_object_header(
  track_alias : UInt64,
  group_id : UInt64,
) -> @protocol.SubgroupHeader {
  {
    track_alias,
    group_id,
    subgroup_id_mode: Zero,
    publisher_priority: Some(128),
    end_of_group: false,
    first_object: true,
    has_properties: false,
  }
}

///|
fn test_object_frame(
  object_id : UInt64,
  payload : Bytes,
) -> @protocol.SubgroupFrame {
  { object_id, status: Normal, properties: b"", payload, }
}

///|
fn transport_open_count(calls : Array[@test_support.TransportCall]) -> Int32 {
  let mut count = 0
  for call in calls {
    match call {
      OpenStream(_, _) => count = count + 1
      _ => ()
    }
  }
  count
}

///|
fn transport_has_abort_on(
  calls : Array[@test_support.TransportCall],
  stream : Int64,
) -> Bool {
  for call in calls {
    match call {
      AbortSend(StreamId(id), _) | StopReceiving(StreamId(id), _) =>
        if id == stream {
          return true
        }
      _ => ()
    }
  }
  false
}

///|
fn transport_has_publish_done(
  calls : Array[@test_support.TransportCall],
  stream : Int64,
) -> Bool {
  for call in calls {
    match call {
      Send(StreamId(id), bytes, _) =>
        if id == stream &&
          @protocol.decode_control(bytes) is Complete(PublishDone(_), _) {
          return true
        }
      _ => ()
    }
  }
  false
}

///|
fn transport_has_request_error(
  calls : Array[@test_support.TransportCall],
  stream : Int64,
  code : UInt64,
) -> Bool {
  for call in calls {
    match call {
      Send(StreamId(id), bytes, _) =>
        if id == stream {
          match @protocol.decode_control(bytes) {
            Complete(RequestError(error), _) =>
              if error.code == code {
                return true
              }
            _ => ()
          }
        }
      _ => ()
    }
  }
  false
}

///|
fn transport_publish_done_code(
  calls : Array[@test_support.TransportCall],
  stream : Int64,
) -> UInt64? {
  for call in calls {
    match call {
      Send(StreamId(id), bytes, _) =>
        if id == stream {
          match @protocol.decode_control(bytes) {
            Complete(PublishDone(message), _) => return Some(message.code)
            _ => ()
          }
        }
      _ => ()
    }
  }
  None
}

///|
fn transport_bytes_send_count(
  calls : Array[@test_support.TransportCall],
  stream : Int64,
  expected : Bytes,
) -> Int32 {
  let mut count = 0
  for call in calls {
    match call {
      Send(StreamId(id), bytes, _) =>
        if id == stream && bytes == expected {
          count = count + 1
        }
      _ => ()
    }
  }
  count
}

///|
test "stopping link opens no new targets and completes PUBLISH_DONE after drain" {
  let core = RelayCore::new(RelayConfig::default())
  let sub = RelayPeer::new(core)
  let publisher = RelayPeer::new(core)
  sub.connect()
  publisher.connect()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  sub.subscribe_tracks(40, 0UL, prefix)
  core.cycle(0UL)
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  assert_true(transport_open_count(sub.transport.take_calls()) >= 1)
  assert_true(sub.transport.complete_open(Opened(StreamId(20))))
  ignore(sub.transport.take_calls())
  peer_accept_local_publish(sub, 20)
  core.cycle(0UL)
  assert_eq(core.tracks[track_key(track)].links.length(), 1)

  let header = test_object_header(1UL, 0UL)
  publisher.driver.receive(InboundStreamStarted(StreamId(50), Unidirectional))
  publisher.driver.receive(
    StreamData(
      StreamId(50),
      @protocol.encode_subgroup_stream(header, [
        test_object_frame(0UL, b"first"),
      ]).unwrap(),
    ),
  )
  core.cycle(0UL)
  let sub_conn = core.connections.get(sub.id).unwrap()
  assert_eq(sub_conn.targets.length(), 1)
  assert_true(sub.transport.complete_open(Opened(StreamId(30))))
  core.cycle(0UL)
  ignore(sub.transport.take_calls())

  sub.driver.receive(StreamReset(StreamId(40), 7UL))
  core.cycle(0UL)
  let link = core.tracks[track_key(track)].links[0]
  assert_true(link.stopping)
  assert_true(link.active)
  assert_false(link.done_sent)

  let later_header = test_object_header(1UL, 1UL)
  publisher.driver.receive(InboundStreamStarted(StreamId(51), Unidirectional))
  publisher.driver.receive(
    StreamData(
      StreamId(51),
      @protocol.encode_subgroup_stream(later_header, [
        test_object_frame(0UL, b"second"),
      ]).unwrap(),
    ),
  )
  core.cycle(0UL)
  assert_eq(sub_conn.targets.length(), 1)
  assert_eq(transport_open_count(sub.transport.take_calls()), 0)

  publisher.driver.receive(InboundStreamFinished(StreamId(50)))
  core.cycle(0UL)
  sub.driver.receive(StreamDataCommitted(StreamId(30)))
  core.cycle(0UL)
  let done_calls = sub.transport.take_calls()
  assert_true(transport_has_publish_done(done_calls, 20))
  assert_eq(core.tracks[track_key(track)].links.length(), 0)
  let sub_conn = core.connections.get(sub.id).unwrap()
  assert_true(sub_conn.outgoing_publishes.is_empty())
}

///|
test "relay reports connection IDs and map keys in ascending order" {
  let core = RelayCore::new(RelayConfig::default())
  let first = RelayPeer::new(core)
  let second = RelayPeer::new(core)
  let third = RelayPeer::new(core)
  assert_eq(core.connection_ids(), [first.id, second.id, third.id])
  assert_true(first.id < second.id)
  assert_true(second.id < third.id)

  let strings : Map[String, Bool] = Map([])
  strings["z"] = true
  strings["a"] = true
  strings["m"] = true
  assert_eq(sorted_string_keys(strings), ["a", "m", "z"])
  let requests : Map[@session.RequestId, Bool] = Map([])
  requests[RequestId(6UL)] = true
  requests[RequestId(2UL)] = true
  assert_eq(sorted_request_id_keys(requests), [RequestId(2UL), RequestId(6UL)])
}

///|
fn setup_restarted_subscribe_tracks(
  core : RelayCore,
  sub : RelayPeer,
  publisher : RelayPeer,
  track : @protocol.TrackName,
) -> (RelayConnection, String) raise {
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  sub.subscribe_tracks(40, 0UL, prefix)
  core.cycle(0UL)
  let key = track_key(track)
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  assert_true(transport_open_count(sub.transport.take_calls()) >= 1)
  assert_true(sub.transport.complete_open(Opened(StreamId(20))))
  ignore(sub.transport.take_calls())
  peer_accept_local_publish(sub, 20)
  core.cycle(0UL)
  assert_eq(core.tracks[key].links.length(), 1)

  let header = test_object_header(1UL, 0UL)
  publisher.driver.receive(InboundStreamStarted(StreamId(50), Unidirectional))
  publisher.driver.receive(
    StreamData(
      StreamId(50),
      @protocol.encode_subgroup_stream(header, [
        test_object_frame(0UL, b"first"),
      ]).unwrap(),
    ),
  )
  core.cycle(0UL)
  let sub_conn = core.connections.get(sub.id).unwrap()
  assert_eq(sub_conn.targets.length(), 1)
  assert_true(sub.transport.complete_open(Opened(StreamId(30))))
  core.cycle(0UL)
  ignore(sub.transport.take_calls())

  sub.subscribe_tracks_update(40, 2UL, { fields: [b"other"], })
  core.cycle(0UL)
  assert_true(core.tracks[key].links[0].stopping)
  assert_eq(sub_conn.outgoing_publishes.length(), 1)
  sub.subscribe_tracks_update(40, 4UL, prefix)
  core.cycle(0UL)
  assert_true(core.tracks[key].links[0].stopping)
  assert_eq(core.tracks[key].links.length(), 1)
  assert_eq(sub_conn.outgoing_publishes.length(), 1)
  ignore(sub.transport.take_calls())
  (sub_conn, key)
}

///|
test "prefix update that re-adds a track republishes after the old link drains" {
  let core = RelayCore::new(RelayConfig::default())
  let sub = RelayPeer::new(core)
  let publisher = RelayPeer::new(core)
  sub.connect()
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  let (sub_conn, key) = setup_restarted_subscribe_tracks(
    core, sub, publisher, track,
  )
  publisher.driver.receive(InboundStreamFinished(StreamId(50)))
  core.cycle(0UL)
  sub.driver.receive(StreamDataCommitted(StreamId(30)))
  core.cycle(0UL)
  let calls = sub.transport.take_calls()
  assert_true(transport_open_count(calls) >= 1)
  assert_eq(core.tracks[key].links.length(), 0)
  assert_eq(sub_conn.outgoing_publishes.length(), 1)
  assert_true(sub.transport.complete_open(Opened(StreamId(22))))
  ignore(sub.transport.take_calls())
  peer_accept_local_publish(sub, 22)
  core.cycle(0UL)
  assert_eq(core.tracks[key].links.length(), 1)
  assert_false(core.tracks[key].links[0].stopping)
}

///|
test "peer-ended stopping PUBLISH republishes when the registration still matches" {
  let core = RelayCore::new(RelayConfig::default())
  let sub = RelayPeer::new(core)
  let publisher = RelayPeer::new(core)
  sub.connect()
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  let (sub_conn, key) = setup_restarted_subscribe_tracks(
    core, sub, publisher, track,
  )
  sub.driver.receive(StreamReset(StreamId(20), 7UL))
  core.cycle(0UL)
  let calls = sub.transport.take_calls()
  assert_true(transport_open_count(calls) >= 1)
  assert_eq(core.tracks[key].links.length(), 0)
  assert_eq(sub_conn.outgoing_publishes.length(), 1)
  assert_true(sub.transport.complete_open(Opened(StreamId(22))))
  ignore(sub.transport.take_calls())
  peer_accept_local_publish(sub, 22)
  core.cycle(0UL)
  assert_eq(core.tracks[key].links.length(), 1)
  assert_false(core.tracks[key].links[0].stopping)
}

///|
test "peer-ended non-stopping PUBLISH does not republish" {
  let core = RelayCore::new(RelayConfig::default())
  let sub = RelayPeer::new(core)
  let publisher = RelayPeer::new(core)
  sub.connect()
  publisher.connect()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  sub.subscribe_tracks(40, 0UL, prefix)
  core.cycle(0UL)
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  let key = track_key(track)
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  assert_true(transport_open_count(sub.transport.take_calls()) >= 1)
  assert_true(sub.transport.complete_open(Opened(StreamId(20))))
  ignore(sub.transport.take_calls())
  peer_accept_local_publish(sub, 20)
  core.cycle(0UL)
  assert_eq(core.tracks[key].links.length(), 1)
  ignore(sub.transport.take_calls())

  sub.driver.receive(StreamReset(StreamId(20), 7UL))
  core.cycle(0UL)
  let sub_conn = core.connections.get(sub.id).unwrap()
  assert_eq(transport_open_count(sub.transport.take_calls()), 0)
  assert_eq(core.tracks[key].links.length(), 0)
  assert_eq(sub_conn.outgoing_publishes.length(), 0)
}

///|
test "closing publisher drains queued PUBLISH_DONE before cleanup" {
  let core = RelayCore::new(RelayConfig::default())
  let sub = RelayPeer::new(core)
  let publisher = RelayPeer::new(core)
  sub.connect()
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  let key = track_key(track)
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  sub.subscribe(40, 0UL, track)
  core.cycle(0UL)
  assert_eq(core.tracks[key].links.length(), 1)
  ignore(sub.transport.take_calls())

  publisher.driver.receive(
    StreamData(
      StreamId(41),
      @protocol.encode_publish_done({
        code: 0UL,
        stream_count: 0UL,
        reason: b"",
      }).unwrap(),
    ),
  )
  core.transport_closed(publisher.id)
  core.cycle(0UL)
  let calls = sub.transport.take_calls()
  assert_eq(transport_publish_done_code(calls, 40), Some(0UL))
  assert_false(core.connection_exists(publisher.id))
}

///|
test "direct subscription stops an active SUBSCRIBE_TRACKS PUBLISH" {
  let core = RelayCore::new(RelayConfig::default())
  let sub = RelayPeer::new(core)
  let publisher = RelayPeer::new(core)
  sub.connect()
  publisher.connect()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  sub.subscribe_tracks(40, 0UL, prefix)
  core.cycle(0UL)
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  let key = track_key(track)
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  assert_true(transport_open_count(sub.transport.take_calls()) >= 1)
  assert_true(sub.transport.complete_open(Opened(StreamId(20))))
  ignore(sub.transport.take_calls())
  peer_accept_local_publish(sub, 20)
  core.cycle(0UL)
  assert_eq(core.tracks[key].links.length(), 1)
  let sub_conn = core.connections.get(sub.id).unwrap()
  assert_eq(sub_conn.outgoing_publishes.length(), 1)
  ignore(sub.transport.take_calls())

  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  assert_eq(core.tracks[key].links.length(), 1)
  assert_true(sub_conn.outgoing_publishes.is_empty())
  let link = core.tracks[key].links[0]
  assert_true(link.kind is RegisteredSubscription)
  assert_false(link.stopping)
  let calls = sub.transport.take_calls()
  assert_eq(transport_publish_done_code(calls, 20), Some(2UL))

  let object_header = test_object_header(1UL, 0UL)
  publisher.driver.receive(InboundStreamStarted(StreamId(50), Unidirectional))
  publisher.driver.receive(
    StreamData(
      StreamId(50),
      @protocol.encode_subgroup_stream(object_header, [
        test_object_frame(0UL, b"payload"),
      ]).unwrap(),
    ),
  )
  core.cycle(0UL)
  assert_eq(sub_conn.targets.length(), 1)
  assert_true(sub.transport.complete_open(Opened(StreamId(30))))
  core.cycle(0UL)
  let expected_header = @protocol.SubgroupHeader::{
    track_alias: link.track_alias.to_uint64(),
    group_id: 0UL,
    subgroup_id_mode: Zero,
    publisher_priority: Some(128),
    end_of_group: false,
    first_object: true,
    has_properties: false,
  }
  let expected = @protocol.encode_subgroup_frame(
    expected_header,
    None,
    test_object_frame(0UL, b"payload"),
  ).unwrap()
  let delivered = sub.transport.take_calls()
  assert_eq(transport_bytes_send_count(delivered, 30, expected), 1)
}

///|
test "SUBSCRIBE_TRACKS push is suppressed by an active direct subscription" {
  let core = RelayCore::new(RelayConfig::default())
  let sub = RelayPeer::new(core)
  let publisher = RelayPeer::new(core)
  sub.connect()
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  let key = track_key(track)
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  sub.subscribe(40, 0UL, track)
  core.cycle(0UL)
  assert_eq(core.tracks[key].links.length(), 1)
  ignore(sub.transport.take_calls())

  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  sub.subscribe_tracks(42, 2UL, prefix)
  core.cycle(0UL)
  let sub_conn = core.connections.get(sub.id).unwrap()
  assert_true(sub_conn.outgoing_publishes.is_empty())
  assert_eq(sub_conn.subscribe_tracks.length(), 1)
  assert_eq(core.tracks[key].links.length(), 1)
  let link = core.tracks[key].links[0]
  assert_true(link.kind is RegisteredSubscription)
  assert_false(link.stopping)
  assert_eq(transport_open_count(sub.transport.take_calls()), 0)

  let object_header = test_object_header(1UL, 0UL)
  publisher.driver.receive(InboundStreamStarted(StreamId(50), Unidirectional))
  publisher.driver.receive(
    StreamData(
      StreamId(50),
      @protocol.encode_subgroup_stream(object_header, [
        test_object_frame(0UL, b"payload"),
      ]).unwrap(),
    ),
  )
  core.cycle(0UL)
  assert_eq(sub_conn.targets.length(), 1)
  assert_true(sub.transport.complete_open(Opened(StreamId(30))))
  core.cycle(0UL)
  let expected_header = @protocol.SubgroupHeader::{
    track_alias: link.track_alias.to_uint64(),
    group_id: 0UL,
    subgroup_id_mode: Zero,
    publisher_priority: Some(128),
    end_of_group: false,
    first_object: true,
    has_properties: false,
  }
  let expected = @protocol.encode_subgroup_frame(
    expected_header,
    None,
    test_object_frame(0UL, b"payload"),
  ).unwrap()
  let delivered = sub.transport.take_calls()
  assert_eq(transport_bytes_send_count(delivered, 30, expected), 1)
}
