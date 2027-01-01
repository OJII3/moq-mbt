///|
priv struct RelayPeer {
  core : RelayCore
  transport : @test_support.ScriptedTransport
  driver : @driver.SessionDriver[@test_support.ScriptedTransport]
  id : Int64
}

///|
fn RelayPeer::new(core : RelayCore) -> RelayPeer {
  let transport = @test_support.ScriptedTransport::new()
  let session = relay_session().unwrap()
  session.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  let driver = @driver.SessionDriver::new(
    transport,
    session,
    @driver.SessionDriverConfig::default(),
  )
  let port = RelayConnectionPort::from_driver(driver~)
  let id = core.add_connection(port).unwrap()
  { core, transport, driver, id, }
}

///|
fn relay_peer_with_driver_config(
  core : RelayCore,
  driver_config : @driver.SessionDriverConfig,
) -> RelayPeer {
  let transport = @test_support.ScriptedTransport::new()
  let session = relay_session().unwrap()
  session.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  let driver = @driver.SessionDriver::new(transport, session, driver_config)
  let port = RelayConnectionPort::from_driver(driver~)
  let id = core.add_connection(port).unwrap()
  { core, transport, driver, id, }
}

///|
fn RelayPeer::connect(self : RelayPeer) -> Unit raise {
  self.core.connected(self.id, Some({ enabled: true, max_length: 65535, }))
  assert_true(self.transport.complete_open(Opened(StreamId(10))))
  ignore(self.transport.complete_send(StreamId(10), Written))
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
fn RelayPeer::publish(
  self : RelayPeer,
  stream : Int64,
  request_id : UInt64,
  track : @protocol.TrackName,
  parameters~ : Array[@protocol.MessageParameter] = [],
  properties~ : Bytes = b"",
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
          parameters,
          properties,
        }).unwrap(),
      ),
    ),
  )
}

///|
fn RelayPeer::publish_namespace(
  self : RelayPeer,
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
fn RelayPeer::request_update(
  self : RelayPeer,
  stream : Int64,
  update_id : UInt64,
  parameters : Array[@protocol.MessageParameter],
) -> Unit {
  ignore(
    self.driver.receive(
      StreamData(
        StreamId(stream),
        @protocol.encode_request_update(
          { request_id: update_id, parameters, },
          RequestStream,
        ).unwrap(),
      ),
    ),
  )
}

///|
fn RelayPeer::publish_state_notify(
  self : RelayPeer,
  stream : Int64,
  parameters : Array[@protocol.MessageParameter],
) -> Unit {
  ignore(
    self.driver.receive(
      StreamData(
        StreamId(stream),
        @protocol.encode_publish_state_notify({ parameters, }).unwrap(),
      ),
    ),
  )
}

///|
fn RelayPeer::subscribe_ok(
  self : RelayPeer,
  stream : Int64,
  track_alias : UInt64,
  parameters~ : Array[@protocol.MessageParameter] = [],
  properties~ : Bytes = b"",
) -> Unit {
  ignore(
    self.driver.receive(
      StreamData(
        StreamId(stream),
        @protocol.encode_subscribe_ok({ track_alias, parameters, properties, }).unwrap(),
      ),
    ),
  )
}

///|
fn RelayPeer::request_ok(self : RelayPeer, stream : Int64) -> Unit {
  ignore(
    self.driver.receive(
      StreamData(
        StreamId(stream),
        @protocol.encode_request_ok(
          { parameters: [], properties: b"", },
          RequestUpdate,
        ).unwrap(),
      ),
    ),
  )
}

///|
fn RelayPeer::request_error(
  self : RelayPeer,
  stream : Int64,
  code : UInt64,
) -> Unit {
  ignore(
    self.driver.receive(
      StreamData(
        StreamId(stream),
        @protocol.encode_request_error({
          code,
          retry_interval: 0UL,
          reason: b"",
          redirect: b"",
        }).unwrap(),
      ),
    ),
  )
}

///|
fn RelayPeer::subscribe(
  self : RelayPeer,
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
fn RelayPeer::subscribe_tracks(
  self : RelayPeer,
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
fn RelayPeer::subscribe_tracks_update(
  self : RelayPeer,
  stream : Int64,
  update_id : UInt64,
  prefix : @protocol.TrackNamespace,
) -> Unit {
  ignore(
    self.driver.receive(
      StreamData(
        StreamId(stream),
        @protocol.encode_request_update(
          { request_id: update_id, parameters: [TrackNamespacePrefix(prefix)], },
          RequestStream,
        ).unwrap(),
      ),
    ),
  )
}

///|
fn RelayPeer::fetch(
  self : RelayPeer,
  stream : Int64,
  request_id : UInt64,
  track : @protocol.TrackName,
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
) -> Unit {
  let filter = if end.object == 0UL {
    @protocol.AbsoluteGroupRange(start.group, start.object, end.group)
  } else {
    AbsoluteRange(start.group, start.object, end.group, end.object - 1UL)
  }
  ignore(
    self.driver.receive(InboundStreamStarted(StreamId(stream), Bidirectional)),
  )
  ignore(
    self.driver.receive(
      StreamData(
        StreamId(stream),
        @protocol.encode_fetch({
          request_id,
          track,
          parameters: [LocationFilter(filter)],
        }).unwrap(),
      ),
    ),
  )
}

///|
fn RelayPeer::fetch_with_parameters(
  self : RelayPeer,
  stream : Int64,
  request_id : UInt64,
  track : @protocol.TrackName,
  parameters : Array[@protocol.MessageParameter],
) -> Unit {
  ignore(
    self.driver.receive(InboundStreamStarted(StreamId(stream), Bidirectional)),
  )
  ignore(
    self.driver.receive(
      StreamData(
        StreamId(stream),
        @protocol.encode_fetch({ request_id, track, parameters, }).unwrap(),
      ),
    ),
  )
}

///|
fn peer_accept_local_publish(peer : RelayPeer, stream : Int64) -> Unit {
  ignore(
    peer.driver.receive(
      StreamData(
        StreamId(stream),
        @protocol.encode_request_ok(
          { parameters: [], properties: b"", },
          Publish,
        ).unwrap(),
      ),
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
fn feed_test_object(
  peer : RelayPeer,
  stream : Int64,
  group_id : UInt64,
  object_id : UInt64,
  payload : Bytes,
) -> Unit {
  ignore(
    peer.driver.receive(InboundStreamStarted(StreamId(stream), Unidirectional)),
  )
  ignore(
    peer.driver.receive(
      StreamData(
        StreamId(stream),
        @protocol.encode_subgroup_stream(test_object_header(1UL, group_id), [
          test_object_frame(object_id, payload),
        ]).unwrap(),
      ),
    ),
  )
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
fn transport_fetch_ok(
  calls : Array[@test_support.TransportCall],
  stream : Int64,
) -> @protocol.FetchOkMessage? {
  for call in calls {
    match call {
      Send(StreamId(id), bytes, _) =>
        if id == stream {
          match @protocol.decode_control(bytes) {
            Complete(FetchOk(response), _) => return Some(response)
            _ => ()
          }
        }
      _ => ()
    }
  }
  None
}

///|
fn transport_fetch_request(
  calls : Array[@test_support.TransportCall],
  stream : Int64,
) -> @protocol.FetchMessage? {
  for call in calls {
    match call {
      Send(StreamId(id), bytes, _) =>
        if id == stream {
          match @protocol.decode_control(bytes) {
            Complete(Fetch(message), _) => return Some(message)
            _ => ()
          }
        }
      _ => ()
    }
  }
  None
}

///|
fn transport_subscribe_request(
  calls : Array[@test_support.TransportCall],
  stream : Int64,
) -> @protocol.SubscribeMessage? {
  for call in calls {
    match call {
      Send(StreamId(id), bytes, _) =>
        if id == stream {
          match @protocol.decode_control(bytes) {
            Complete(Subscribe(message), _) => return Some(message)
            _ => ()
          }
        }
      _ => ()
    }
  }
  None
}

///|
fn transport_subscribe_ok(
  calls : Array[@test_support.TransportCall],
  stream : Int64,
) -> @protocol.SubscribeOkMessage? {
  for call in calls {
    match call {
      Send(StreamId(id), bytes, _) =>
        if id == stream {
          match @protocol.decode_control(bytes) {
            Complete(SubscribeOk(message), _) => return Some(message)
            _ => ()
          }
        }
      _ => ()
    }
  }
  None
}

///|
fn transport_request_updates(
  calls : Array[@test_support.TransportCall],
  stream : Int64,
) -> Array[@protocol.RequestUpdateMessage] {
  let updates : Array[@protocol.RequestUpdateMessage] = []
  for call in calls {
    match call {
      Send(StreamId(id), bytes, _) =>
        if id == stream {
          match @protocol.decode_control(bytes) {
            Complete(RequestUpdate(message), _) => updates.push(message)
            _ => ()
          }
        }
      _ => ()
    }
  }
  updates
}

///|
fn transport_request_ok(
  calls : Array[@test_support.TransportCall],
  stream : Int64,
) -> @protocol.RequestOkMessage? {
  for call in calls {
    match call {
      Send(StreamId(id), bytes, _) =>
        if id == stream {
          match @protocol.decode_control(bytes) {
            Complete(RequestOk(message), _) => return Some(message)
            _ => ()
          }
        }
      _ => ()
    }
  }
  None
}

///|
fn track_properties_varint(kind : UInt64, value : UInt64) -> Bytes {
  @protocol.encode_vi64(kind) + @protocol.encode_vi64(value)
}

///|
fn transport_abort_code(
  calls : Array[@test_support.TransportCall],
  stream : Int64,
) -> UInt64? {
  for call in calls {
    match call {
      AbortSend(StreamId(id), code) => if id == stream { return Some(code) }
      _ => ()
    }
  }
  None
}

///|
fn transport_fin_count(
  calls : Array[@test_support.TransportCall],
  stream : Int64,
) -> Int32 {
  let mut count = 0
  for call in calls {
    match call {
      Send(StreamId(id), _, fin) => if id == stream && fin { count = count + 1 }
      _ => ()
    }
  }
  count
}

///|
fn transport_stream_bytes(
  calls : Array[@test_support.TransportCall],
  stream : Int64,
) -> Bytes {
  let mut bytes : Bytes = b""
  for call in calls {
    match call {
      Send(StreamId(id), data, fin) =>
        if id == stream && !fin {
          bytes = bytes + data
        }
      _ => ()
    }
  }
  bytes
}

///|
fn transport_stream_bytes_including_fin(
  calls : Array[@test_support.TransportCall],
  stream : Int64,
) -> Bytes {
  let mut bytes : Bytes = b""
  for call in calls {
    match call {
      Send(StreamId(id), data, _) => if id == stream { bytes = bytes + data }
      _ => ()
    }
  }
  bytes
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
fn transport_publish_done_stream_count(
  calls : Array[@test_support.TransportCall],
  stream : Int64,
) -> UInt64? {
  for call in calls {
    match call {
      Send(StreamId(id), bytes, _) =>
        if id == stream {
          match @protocol.decode_control(bytes) {
            Complete(PublishDone(message), _) =>
              return Some(message.stream_count)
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
  ignore(
    publisher.driver.receive(InboundStreamStarted(StreamId(50), Unidirectional)),
  )
  ignore(
    publisher.driver.receive(
      StreamData(
        StreamId(50),
        @protocol.encode_subgroup_stream(header, [
          test_object_frame(0UL, b"first"),
        ]).unwrap(),
      ),
    ),
  )
  core.cycle(0UL)
  let sub_conn = core.connections.get(sub.id).unwrap()
  assert_eq(sub_conn.targets.length(), 1)
  assert_true(sub.transport.complete_open(Opened(StreamId(30))))
  core.cycle(0UL)
  ignore(sub.transport.take_calls())

  ignore(sub.driver.receive(StreamReset(StreamId(40), 7UL)))
  core.cycle(0UL)
  let link = only_track_link(core.tracks[track_key(track)])
  assert_true(link.stopping)
  assert_true(link.active)
  assert_false(link.done_sent)

  let later_header = test_object_header(1UL, 1UL)
  ignore(
    publisher.driver.receive(InboundStreamStarted(StreamId(51), Unidirectional)),
  )
  ignore(
    publisher.driver.receive(
      StreamData(
        StreamId(51),
        @protocol.encode_subgroup_stream(later_header, [
          test_object_frame(0UL, b"second"),
        ]).unwrap(),
      ),
    ),
  )
  core.cycle(0UL)
  assert_eq(sub_conn.targets.length(), 1)
  assert_eq(transport_open_count(sub.transport.take_calls()), 0)

  ignore(publisher.driver.receive(InboundStreamFinished(StreamId(50))))
  core.cycle(0UL)
  ignore(sub.driver.receive(StreamDataCommitted(StreamId(30))))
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
  ignore(
    publisher.driver.receive(InboundStreamStarted(StreamId(50), Unidirectional)),
  )
  ignore(
    publisher.driver.receive(
      StreamData(
        StreamId(50),
        @protocol.encode_subgroup_stream(header, [
          test_object_frame(0UL, b"first"),
        ]).unwrap(),
      ),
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
  assert_true(only_track_link(core.tracks[key]).stopping)
  assert_eq(sub_conn.outgoing_publishes.length(), 1)
  sub.subscribe_tracks_update(40, 4UL, prefix)
  core.cycle(0UL)
  assert_true(only_track_link(core.tracks[key]).stopping)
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
  ignore(publisher.driver.receive(InboundStreamFinished(StreamId(50))))
  core.cycle(0UL)
  ignore(sub.driver.receive(StreamDataCommitted(StreamId(30))))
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
  assert_false(only_track_link(core.tracks[key]).stopping)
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
  ignore(sub.driver.receive(StreamReset(StreamId(20), 7UL)))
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
  assert_false(only_track_link(core.tracks[key]).stopping)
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

  ignore(sub.driver.receive(StreamReset(StreamId(20), 7UL)))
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

  ignore(
    publisher.driver.receive(
      StreamData(
        StreamId(41),
        @protocol.encode_publish_done({
          code: 0UL,
          stream_count: 0UL,
          reason: b"",
        }).unwrap(),
      ),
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
  let link = only_track_link(core.tracks[key])
  assert_true(link.kind is RegisteredSubscription)
  assert_false(link.stopping)
  let calls = sub.transport.take_calls()
  assert_eq(transport_publish_done_code(calls, 20), Some(2UL))

  let object_header = test_object_header(1UL, 0UL)
  ignore(
    publisher.driver.receive(InboundStreamStarted(StreamId(50), Unidirectional)),
  )
  ignore(
    publisher.driver.receive(
      StreamData(
        StreamId(50),
        @protocol.encode_subgroup_stream(object_header, [
          test_object_frame(0UL, b"payload"),
        ]).unwrap(),
      ),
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
  let link = only_track_link(core.tracks[key])
  assert_true(link.kind is RegisteredSubscription)
  assert_false(link.stopping)
  assert_eq(transport_open_count(sub.transport.take_calls()), 0)

  let object_header = test_object_header(1UL, 0UL)
  ignore(
    publisher.driver.receive(InboundStreamStarted(StreamId(50), Unidirectional)),
  )
  ignore(
    publisher.driver.receive(
      StreamData(
        StreamId(50),
        @protocol.encode_subgroup_stream(object_header, [
          test_object_frame(0UL, b"payload"),
        ]).unwrap(),
      ),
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
test "relayed upstream FETCH times out and rejects the downstream request" {
  let core = RelayCore::new(RelayConfig::default())
  let sub = RelayPeer::new(core)
  let publisher = RelayPeer::new(core)
  sub.connect()
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  sub.fetch(50, 2UL, track, { group: 0UL, object: 0UL, }, {
    group: 0UL,
    object: 5UL,
  })
  core.cycle(0UL)
  assert_true(transport_open_count(publisher.transport.take_calls()) >= 1)
  assert_true(publisher.transport.complete_open(Opened(StreamId(60))))
  core.cycle(0UL)
  assert_eq(core.upstream_fetches.length(), 1)
  let sub_conn = core.connections.get(sub.id).unwrap()
  let publisher_conn = core.connections.get(publisher.id).unwrap()
  let job_id = sub_conn.downstream_fetch_jobs.get(RequestId(2UL)).unwrap()
  let job = core.upstream_fetches.get(job_id).unwrap()
  assert_eq(job.deadline_ms, Some(60000UL))
  assert_eq(core.next_deadline_ms(), Some(60000UL))
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  core.cycle(60000UL)
  assert_eq(core.upstream_fetches.length(), 0)
  assert_true(job.closed)
  assert_true(publisher_conn.upstream_fetch_jobs.is_empty())
  assert_true(sub_conn.downstream_fetch_jobs.is_empty())
  let publisher_calls = publisher.transport.take_calls()
  assert_true(transport_has_abort_on(publisher_calls, 60))
  let sub_calls = sub.transport.take_calls()
  assert_true(transport_has_request_error(sub_calls, 50, 0x02UL))
  assert_true(core.next_deadline_ms() != Some(60000UL))
}

///|
test "upstream object refreshes relayed FETCH deadline and timeout serves cache" {
  let core = RelayCore::new(RelayConfig::default())
  let sub = RelayPeer::new(core)
  let publisher = RelayPeer::new(core)
  sub.connect()
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  sub.fetch(50, 2UL, track, { group: 0UL, object: 0UL, }, {
    group: 0UL,
    object: 5UL,
  })
  core.cycle(0UL)
  assert_true(publisher.transport.complete_open(Opened(StreamId(60))))
  core.cycle(0UL)
  let sub_conn = core.connections.get(sub.id).unwrap()
  let publisher_conn = core.connections.get(publisher.id).unwrap()
  let job_id = sub_conn.downstream_fetch_jobs.get(RequestId(2UL)).unwrap()
  let job = core.upstream_fetches.get(job_id).unwrap()
  assert_eq(job.deadline_ms, Some(60000UL))
  ignore(core.advance_time(30000UL))
  core.handle_upstream_fetch_object(publisher_conn, job.upstream_request_id, {
    group_id: 0UL,
    subgroup_id: Some(0UL),
    object_id: 0UL,
    publisher_priority: 0,
    datagram_forwarding: false,
    properties: b"",
    payload: b"cached",
  })
  assert_eq(job.deadline_ms, Some(90000UL))
  assert_eq(core.next_deadline_ms(), Some(90000UL))
  core.cycle(70000UL)
  assert_eq(core.upstream_fetches.length(), 1)
  assert_false(job.closed)
  assert_eq(core.next_deadline_ms(), Some(90000UL))
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  core.cycle(90000UL)
  assert_eq(core.upstream_fetches.length(), 0)
  assert_true(job.closed)
  assert_true(publisher_conn.upstream_fetch_jobs.is_empty())
  assert_true(sub_conn.downstream_fetch_jobs.is_empty())
  let publisher_calls = publisher.transport.take_calls()
  assert_true(transport_has_abort_on(publisher_calls, 60))
  let sub_calls = sub.transport.take_calls()
  assert_false(transport_has_request_error(sub_calls, 50, 0x02UL))
  assert_true(transport_open_count(sub_calls) >= 1)
}

///|
test "relayed upstream FETCH absent FILL_TIMEOUT expiry reports a timed-out gap" {
  let core = RelayCore::new(RelayConfig::default())
  let sub = RelayPeer::new(core)
  let publisher = RelayPeer::new(core)
  sub.connect()
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  sub.fetch(50, 2UL, track, { group: 0UL, object: 0UL, }, {
    group: 0UL,
    object: 5UL,
  })
  core.cycle(0UL)
  assert_true(publisher.transport.complete_open(Opened(StreamId(60))))
  core.cycle(0UL)
  let sub_conn = core.connections.get(sub.id).unwrap()
  let publisher_conn = core.connections.get(publisher.id).unwrap()
  let job_id = sub_conn.downstream_fetch_jobs.get(RequestId(2UL)).unwrap()
  let job = core.upstream_fetches.get(job_id).unwrap()
  assert_eq(job.deadline_ms, Some(60000UL))
  ignore(
    publisher.driver.receive(
      StreamData(
        StreamId(60),
        @protocol.encode_fetch_ok({
          end_of_track: 0,
          end_location: { group: 0UL, object: 4UL, },
          parameters: [],
          track_properties: b"",
        }).unwrap(),
      ),
    ),
  )
  core.cycle(0UL)
  assert_true(job.downstream_accepted)
  assert_false(job.downstream_stream_open)
  assert_true(sub.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  assert_true(job.downstream_stream_open)
  ignore(publisher.transport.take_calls())
  let early_calls = sub.transport.take_calls()
  core.cycle(60000UL)
  assert_eq(core.upstream_fetches.length(), 0)
  assert_true(job.closed)
  assert_true(publisher_conn.upstream_fetch_jobs.is_empty())
  assert_true(sub_conn.downstream_fetch_jobs.is_empty())
  let publisher_calls = publisher.transport.take_calls()
  assert_true(transport_has_abort_on(publisher_calls, 60))
  let sub_calls = sub.transport.take_calls()
  assert_false(transport_has_abort_on(sub_calls, 50))
  assert_false(transport_has_abort_on(sub_calls, 70))
  let frames = decode_fetch_data_frames(
    transport_stream_bytes_including_fin(early_calls, 70) +
    transport_stream_bytes_including_fin(sub_calls, 70),
  )
  assert_eq(frames.length(), 1)
  match frames[0] {
    FetchDataRangeEnd(range_end) => {
      assert_eq(range_end.group_id, 0UL)
      assert_eq(range_end.object_id, 4UL)
      assert_eq(range_end.kind, EndOfTimedOutRange)
    }
    _ => fail("expected a timed-out range marker")
  }
  assert_eq(transport_fin_count(sub_calls, 70), 1)
}

///|
test "relayed FETCH is rejected with EXCESSIVE_LOAD when upstream job limit is reached" {
  let config = { ..RelayConfig::default(), max_upstream_fetch_jobs: 0UL, }
  let core = RelayCore::new(config)
  let sub = RelayPeer::new(core)
  let publisher = RelayPeer::new(core)
  sub.connect()
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  ignore(sub.transport.take_calls())
  sub.fetch(50, 2UL, track, { group: 0UL, object: 0UL, }, {
    group: 0UL,
    object: 5UL,
  })
  core.cycle(0UL)
  assert_eq(core.upstream_fetches.length(), 0)
  let sub_calls = sub.transport.take_calls()
  assert_true(transport_has_request_error(sub_calls, 50, 0x9UL))
}

///|
test "outgoing PUBLISH wait timeout cancels the local request and removes its state" {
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
  core.cycle(0UL)
  let sub_conn = core.connections.get(sub.id).unwrap()
  assert_eq(sub_conn.outgoing_publishes.length(), 1)
  let request_id = sorted_request_id_keys(sub_conn.outgoing_publishes)[0]
  let state = sub_conn.outgoing_publishes.get(request_id).unwrap()
  assert_eq(state.deadline_ms, Some(60000UL))
  assert_eq(core.next_deadline_ms(), Some(60000UL))
  ignore(sub.transport.take_calls())
  core.cycle(60000UL)
  assert_true(sub_conn.outgoing_publishes.is_empty())
  let sub_calls = sub.transport.take_calls()
  assert_true(transport_has_abort_on(sub_calls, 20))
  assert_true(core.next_deadline_ms() != Some(60000UL))
}

///|
test "expired outgoing PUBLISH accepted without a link cancels the request" {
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
  core.cycle(0UL)
  let sub_conn = core.connections.get(sub.id).unwrap()
  let request_id = sorted_request_id_keys(sub_conn.outgoing_publishes)[0]
  let state = sub_conn.outgoing_publishes.get(request_id).unwrap()
  state.accepted = true
  state.link_created = false
  assert_eq(state.deadline_ms, Some(60000UL))
  ignore(sub.transport.take_calls())
  core.cycle(60000UL)
  assert_true(sub_conn.outgoing_publishes.is_empty())
  assert_true(transport_has_abort_on(sub.transport.take_calls(), 20))
}

///|
test "expired outgoing PUBLISH with a stale linked state is removed without cancelling" {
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
  core.cycle(0UL)
  let sub_conn = core.connections.get(sub.id).unwrap()
  let request_id = sorted_request_id_keys(sub_conn.outgoing_publishes)[0]
  let state = sub_conn.outgoing_publishes.get(request_id).unwrap()
  state.accepted = true
  state.link_created = true
  state.link_id = Some(999L)
  assert_eq(state.deadline_ms, Some(60000UL))
  ignore(sub.transport.take_calls())
  core.cycle(60000UL)
  assert_true(sub_conn.outgoing_publishes.is_empty())
  assert_false(transport_has_abort_on(sub.transport.take_calls(), 20))
}

///|
test "outgoing PUBLISH link creation clears its wait deadline" {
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
  core.cycle(0UL)
  let sub_conn = core.connections.get(sub.id).unwrap()
  let request_id = sorted_request_id_keys(sub_conn.outgoing_publishes)[0]
  let state = sub_conn.outgoing_publishes.get(request_id).unwrap()
  assert_eq(state.deadline_ms, Some(60000UL))
  peer_accept_local_publish(sub, 20)
  core.cycle(0UL)
  let linked = sub_conn.outgoing_publishes.get(request_id).unwrap()
  assert_true(linked.link_created)
  assert_eq(linked.deadline_ms, None)
  assert_true(core.next_deadline_ms() != Some(60000UL))
}

///|
test "outgoing PUBLISH has no wait deadline when max_request_wait_ms is zero" {
  let config = { ..RelayConfig::default(), max_request_wait_ms: 0UL, }
  let core = RelayCore::new(config)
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
  core.cycle(0UL)
  let sub_conn = core.connections.get(sub.id).unwrap()
  let request_id = sorted_request_id_keys(sub_conn.outgoing_publishes)[0]
  let state = sub_conn.outgoing_publishes.get(request_id).unwrap()
  assert_eq(state.deadline_ms, None)
  assert_true(core.next_deadline_ms() is None)
  core.cycle(1000000UL)
  assert_eq(sub_conn.outgoing_publishes.length(), 1)
  assert_true(sub_conn.outgoing_publishes.contains(request_id))
}

///|
test "stopping link rejects REQUEST_UPDATE and retires" {
  let core = RelayCore::new(RelayConfig::default())
  let sub = RelayPeer::new(core)
  let publisher = RelayPeer::new(core)
  sub.connect()
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  let (sub_conn, key) = setup_restarted_subscribe_tracks(
    core, sub, publisher, track,
  )
  ignore(sub.transport.take_calls())
  let old_request_id = sorted_request_id_keys(sub_conn.outgoing_publishes)[0]
  let old_link = only_track_link(core.tracks[key])
  ignore(
    sub.driver.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_request_update(
          { request_id: 6UL, parameters: [], },
          RequestStream,
        ).unwrap(),
      ),
    ),
  )
  core.cycle(0UL)
  let calls = sub.transport.take_calls()
  assert_true(transport_has_request_error(calls, 20, 0x0UL))
  assert_eq(core.tracks[key].links.length(), 0)
  assert_false(sub_conn.outgoing_publishes.contains(old_request_id))
  assert_false(old_link.active)
  assert_true(old_link.done_sent)
  assert_true(old_link.pending_done is None)
  assert_false(old_link.retry_on_timer)
  assert_true(old_link.active_targets.is_empty())
  assert_true(sub_conn.links_by_id.is_empty())
  assert_true(sub_conn.links_by_stream.is_empty())
  assert_true(sub_conn.subscribe_tracks.contains(RequestId(0UL)))
  let new_ids = sorted_request_id_keys(sub_conn.outgoing_publishes)
  assert_eq(new_ids.length(), 1)
  assert_true(new_ids[0] != old_request_id)
  let new_state = sub_conn.outgoing_publishes.get(new_ids[0]).unwrap()
  assert_eq(new_state.track_key, key)
  assert_eq(new_state.subscribe_tracks_request_id, RequestId(0UL))
  assert_true(transport_open_count(calls) >= 1)
}

///|
test "stopping link preserves its stop PUBLISH_DONE code when the publisher ends" {
  let core = RelayCore::new(RelayConfig::default())
  let sub = RelayPeer::new(core)
  let publisher = RelayPeer::new(core)
  sub.connect()
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  let (_sub_conn, key) = setup_restarted_subscribe_tracks(
    core, sub, publisher, track,
  )
  ignore(sub.transport.take_calls())
  ignore(publisher.driver.receive(InboundStreamFinished(StreamId(50))))
  core.cycle(0UL)
  ignore(
    publisher.driver.receive(
      StreamData(
        StreamId(41),
        @protocol.encode_publish_done({
          code: 0UL,
          stream_count: 1UL,
          reason: b"",
        }).unwrap(),
      ),
    ),
  )
  core.cycle(0UL)
  assert_eq(core.tracks[key].links.length(), 1)
  ignore(sub.driver.receive(StreamDataCommitted(StreamId(30))))
  core.cycle(0UL)
  let calls = sub.transport.take_calls()
  assert_eq(transport_publish_done_code(calls, 20), Some(2UL))
  assert_eq(core.tracks[key].links.length(), 0)
}

///|
test "fanout PUBLISH_DONE reports every object stream after late object data" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub_a = RelayPeer::new(core)
  let sub_b = RelayPeer::new(core)
  publisher.connect()
  sub_a.connect()
  sub_b.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  sub_a.subscribe(40, 0UL, track)
  sub_b.subscribe(42, 2UL, track)
  core.cycle(0UL)
  let key = track_key(track)
  assert_eq(core.tracks[key].links.length(), 2)
  ignore(publisher.transport.take_calls())
  ignore(sub_a.transport.take_calls())
  ignore(sub_b.transport.take_calls())

  ignore(
    publisher.driver.receive(
      StreamData(
        StreamId(41),
        @protocol.encode_publish_done({
          code: 2UL,
          stream_count: 2UL,
          reason: b"",
        }).unwrap(),
      ),
    ),
  )
  core.cycle(0UL)
  assert_eq(core.tracks[key].links.length(), 2)
  for (stream_id, group_id) in [(50L, 0UL), (51L, 1UL)] {
    let header = test_object_header(1UL, group_id)
    ignore(
      publisher.driver.receive(
        InboundStreamStarted(StreamId(stream_id), Unidirectional),
      ),
    )
    ignore(
      publisher.driver.receive(
        StreamData(
          StreamId(stream_id),
          @protocol.encode_subgroup_stream(header, [
            test_object_frame(0UL, b"payload"),
          ]).unwrap(),
        ),
      ),
    )
  }
  core.cycle(0UL)
  assert_eq(core.tracks[key].cache.objects.length(), 2)
  assert_eq(core.connections.get(sub_a.id).unwrap().targets.length(), 2)
  assert_true(sub_a.transport.complete_open(Opened(StreamId(20))))
  assert_true(sub_a.transport.complete_open(Opened(StreamId(22))))
  assert_true(sub_b.transport.complete_open(Opened(StreamId(20))))
  assert_true(sub_b.transport.complete_open(Opened(StreamId(22))))
  core.cycle(0UL)
  ignore(publisher.driver.receive(InboundStreamFinished(StreamId(50))))
  ignore(publisher.driver.receive(InboundStreamFinished(StreamId(51))))
  core.cycle(0UL)
  ignore(sub_a.driver.receive(StreamDataCommitted(StreamId(20))))
  ignore(sub_a.driver.receive(StreamDataCommitted(StreamId(22))))
  ignore(sub_b.driver.receive(StreamDataCommitted(StreamId(20))))
  ignore(sub_b.driver.receive(StreamDataCommitted(StreamId(22))))
  core.cycle(0UL)
  assert_eq(core.tracks[key].links.length(), 0)
  let sub_a_calls = sub_a.transport.take_calls()
  let sub_b_calls = sub_b.transport.take_calls()
  assert_eq(transport_publish_done_stream_count(sub_a_calls, 40), Some(2UL))
  assert_eq(transport_publish_done_stream_count(sub_b_calls, 42), Some(2UL))
}

///|
test "cached FETCH response pauses on driver backpressure and resumes in order" {
  let core = RelayCore::new(RelayConfig::default())
  let sub = relay_peer_with_driver_config(core, {
    ..@driver.SessionDriverConfig::default(),
    max_in_flight_sends: 1,
    max_pending_actions: 2,
  })
  let publisher = RelayPeer::new(core)
  sub.connect()
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  let header = test_object_header(1UL, 0UL)
  ignore(
    publisher.driver.receive(InboundStreamStarted(StreamId(60), Unidirectional)),
  )
  ignore(
    publisher.driver.receive(
      StreamData(
        StreamId(60),
        @protocol.encode_subgroup_stream(header, [
          test_object_frame(0UL, b"a"),
          test_object_frame(1UL, b"b"),
          test_object_frame(2UL, b"c"),
          test_object_frame(3UL, b"d"),
        ]).unwrap(),
      ),
    ),
  )
  core.cycle(0UL)
  assert_eq(core.tracks[track_key(track)].cache.tail, Some((0UL, 3UL)))
  ignore(sub.transport.take_calls())
  sub.fetch(50, 2UL, track, { group: 0UL, object: 0UL, }, {
    group: 0UL,
    object: 4UL,
  })
  core.cycle(0UL)
  assert_true(sub.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  let sub_conn = core.connections.get(sub.id).unwrap()
  assert_true(sub.driver.backpressured())
  assert_eq(sub_conn.fetch_responses.length(), 1)
  let job = sub_conn.fetch_responses.get(RequestId(2UL)).unwrap()
  assert_true(job.stream_open)
  assert_true(job.next > 0)
  assert_true(job.next < job.emissions.length())
  assert_eq(core.stats().unexpected_session_errors, 0UL)
  let mut rounds = 0
  let mut idle = 0
  while rounds < 40 && idle < 3 {
    let completed = if sub.transport.complete_send(StreamId(50), Written) {
      true
    } else {
      sub.transport.complete_send(StreamId(70), Written)
    }
    if completed {
      idle = 0
    } else {
      idle = idle + 1
    }
    sub.driver.pump()
    core.cycle(0UL)
    rounds = rounds + 1
  }
  assert_true(sub_conn.fetch_responses.is_empty())
  assert_eq(sub_conn.fetch_response_bytes, 0UL)
  assert_false(sub.driver.backpressured())
  assert_eq(core.stats().unexpected_session_errors, 0UL)
  let calls = sub.transport.take_calls()
  let mut object_sends = 0
  let mut fin_sends = 0
  for call in calls {
    match call {
      Send(StreamId(70), _, fin) =>
        if fin {
          fin_sends = fin_sends + 1
        } else {
          object_sends = object_sends + 1
        }
      _ => ()
    }
  }
  assert_eq(object_sends, 5)
  assert_eq(fin_sends, 1)
}

///|
test "relayed upstream FETCH pauses on downstream backpressure and resumes" {
  let core = RelayCore::new(RelayConfig::default())
  let sub = relay_peer_with_driver_config(core, {
    ..@driver.SessionDriverConfig::default(),
    max_in_flight_sends: 1,
    max_pending_actions: 2,
  })
  let publisher = RelayPeer::new(core)
  sub.connect()
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  sub.fetch(50, 2UL, track, { group: 0UL, object: 0UL, }, {
    group: 0UL,
    object: 5UL,
  })
  core.cycle(0UL)
  assert_true(publisher.transport.complete_open(Opened(StreamId(60))))
  core.cycle(0UL)
  ignore(
    publisher.driver.receive(
      StreamData(
        StreamId(60),
        @protocol.encode_fetch_ok({
          end_of_track: 0,
          end_location: { group: 0UL, object: 4UL, },
          parameters: [],
          track_properties: b"",
        }).unwrap(),
      ),
    ),
  )
  core.cycle(0UL)
  let sub_conn = core.connections.get(sub.id).unwrap()
  let publisher_conn = core.connections.get(publisher.id).unwrap()
  let job_id = sub_conn.downstream_fetch_jobs.get(RequestId(2UL)).unwrap()
  let job = core.upstream_fetches.get(job_id).unwrap()
  assert_true(job.downstream_accepted)
  assert_false(job.downstream_stream_open)
  for object_id in 0..<5 {
    core.handle_upstream_fetch_object(publisher_conn, job.upstream_request_id, {
      group_id: 0UL,
      subgroup_id: Some(0UL),
      object_id: object_id.to_uint64(),
      publisher_priority: 0,
      datagram_forwarding: false,
      properties: b"",
      payload: b"payload",
    })
  }
  core.handle_upstream_fetch_finished(publisher_conn, job.upstream_request_id)
  assert_eq(job.buffered.length(), 5)
  ignore(sub.transport.take_calls())
  assert_true(sub.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  assert_true(sub.driver.backpressured())
  assert_true(!job.buffered.is_empty())
  assert_eq(core.stats().unexpected_session_errors, 0UL)
  let mut rounds = 0
  let mut idle = 0
  while rounds < 40 && idle < 3 {
    let completed = if sub.transport.complete_send(StreamId(50), Written) {
      true
    } else {
      sub.transport.complete_send(StreamId(70), Written)
    }
    if completed {
      idle = 0
    } else {
      idle = idle + 1
    }
    sub.driver.pump()
    core.cycle(0UL)
    rounds = rounds + 1
  }
  assert_true(job.buffered.is_empty())
  assert_true(job.finished)
  assert_true(job.closed)
  assert_true(sub_conn.downstream_fetch_jobs.is_empty())
  assert_true(publisher_conn.upstream_fetch_jobs.is_empty())
  assert_true(core.upstream_fetches.is_empty())
  assert_false(sub.driver.backpressured())
  assert_eq(core.stats().unexpected_session_errors, 0UL)
  let calls = sub.transport.take_calls()
  let mut fin_sends = 0
  let mut stream_bytes : Bytes = b""
  for call in calls {
    match call {
      Send(StreamId(70), bytes, fin) =>
        if fin {
          fin_sends = fin_sends + 1
        } else {
          stream_bytes = stream_bytes + bytes
        }
      _ => ()
    }
  }
  assert_eq(fin_sends, 1)
  match @protocol.decode_fetch_header(stream_bytes) {
    Complete(header, header_bytes) => {
      assert_eq(header.request_id, 2UL)
      let decoder = @protocol.FetchDataDecoder::new(Ascending)
      let mut remaining = stream_bytes[header_bytes:].to_owned()
      for object_id in 0..<5 {
        match decoder.decode_next(remaining) {
          Complete(FetchDataObject(object), frame_bytes) => {
            assert_eq(object.object_id, object_id.to_uint64())
            remaining = remaining[frame_bytes:].to_owned()
          }
          _ => fail("expected a FETCH object frame")
        }
      }
      assert_true(remaining.is_empty())
    }
    _ => fail("expected a FETCH_HEADER")
  }
}

///|
test "cached FETCH over the response budget is rejected with EXCESSIVE_LOAD" {
  let config = { ..RelayConfig::default(), max_fetch_response_bytes: 1UL, }
  let core = RelayCore::new(config)
  let sub = RelayPeer::new(core)
  let publisher = RelayPeer::new(core)
  sub.connect()
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  let header = test_object_header(1UL, 0UL)
  ignore(
    publisher.driver.receive(InboundStreamStarted(StreamId(60), Unidirectional)),
  )
  ignore(
    publisher.driver.receive(
      StreamData(
        StreamId(60),
        @protocol.encode_subgroup_stream(header, [test_object_frame(0UL, b"a")]).unwrap(),
      ),
    ),
  )
  core.cycle(0UL)
  ignore(sub.transport.take_calls())
  sub.fetch(50, 2UL, track, { group: 0UL, object: 0UL, }, {
    group: 0UL,
    object: 1UL,
  })
  core.cycle(0UL)
  let sub_conn = core.connections.get(sub.id).unwrap()
  assert_true(sub_conn.fetch_responses.is_empty())
  let calls = sub.transport.take_calls()
  assert_true(transport_has_request_error(calls, 50, 0x9UL))
}

///|
test "relay propagates cache tail to subscriptions and resolves relative FETCH from it" {
  let core = RelayCore::new(RelayConfig::default())
  let sub = RelayPeer::new(core)
  let publisher = RelayPeer::new(core)
  sub.connect()
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  feed_test_object(publisher, 60, 1UL, 0UL, b"a")
  core.cycle(0UL)
  assert_eq(core.tracks[track_key(track)].cache.tail, Some((1UL, 0UL)))
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  let sub_conn = core.connections.get(sub.id).unwrap()
  assert_eq(sub_conn.registrations.length(), 1)
  feed_test_object(publisher, 61, 5UL, 0UL, b"b")
  core.cycle(0UL)
  assert_eq(core.tracks[track_key(track)].cache.tail, Some((5UL, 0UL)))
  assert_true(sub.transport.complete_open(Opened(StreamId(60))))
  core.cycle(0UL)
  ignore(sub.transport.take_calls())
  sub.fetch_with_parameters(50, 4UL, track, [LocationFilter(RelativeStart(1UL))])
  core.cycle(0UL)
  let calls = sub.transport.take_calls()
  match transport_fetch_ok(calls, 50) {
    Some(response) => {
      assert_eq(response.end_location, { group: 5UL, object: 0UL, })
      assert_eq(response.end_of_track, 0)
    }
    None => fail("expected FETCH_OK")
  }
  assert_true(sub.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  let data_calls = sub.transport.take_calls()
  let stream_bytes = transport_stream_bytes(data_calls, 70)
  match @protocol.decode_fetch_header(stream_bytes) {
    Complete(header, header_bytes) => {
      assert_eq(header.request_id, 4UL)
      let decoder = @protocol.FetchDataDecoder::new(Ascending)
      let mut remaining = stream_bytes[header_bytes:].to_owned()
      match decoder.decode_next(remaining) {
        Complete(FetchDataObject(object), frame_bytes) => {
          assert_eq(object.group_id, 5UL)
          assert_eq(object.object_id, 0UL)
          remaining = remaining[frame_bytes:].to_owned()
        }
        _ => fail("expected a FETCH object frame")
      }
      assert_true(remaining.is_empty())
    }
    _ => fail("expected a FETCH_HEADER")
  }
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "fill FETCH stream-open wait expires without cancelling its subscription" {
  let config = { ..RelayConfig::default(), max_request_wait_ms: 50UL, }
  let core = RelayCore::new(config)
  let sub = RelayPeer::new(core)
  let publisher = RelayPeer::new(core)
  sub.connect()
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  feed_test_object(publisher, 60, 0UL, 0UL, b"a")
  core.cycle(0UL)
  ignore(sub.transport.take_calls())
  sub.subscribe(42, 2UL, track, parameters=[
    FillParameters([LocationFilter(AbsoluteStart(0UL, 0UL))]),
  ])
  core.cycle(0UL)
  let sub_conn = core.connections.get(sub.id).unwrap()
  assert_true(sub_conn.fetch_responses.contains(RequestId(2UL)))
  assert_true(sub_conn.fill_request_links.contains(RequestId(2UL)))
  let job = sub_conn.fetch_responses.get(RequestId(2UL)).unwrap()
  assert_false(job.stream_open)
  assert_eq(job.stream_open_deadline_ms, Some(50UL))
  core.cycle(49UL)
  assert_true(sub_conn.fetch_responses.contains(RequestId(2UL)))
  ignore(sub.transport.take_calls())
  core.cycle(50UL)
  assert_true(sub_conn.fetch_responses.is_empty())
  assert_true(sub_conn.fill_request_links.is_empty())
  match sub_conn.links_by_stream.get(StreamId(42)) {
    Some(link) => {
      assert_true(link.active)
      assert_eq(link.fill_pending, 0)
    }
    None => fail("expected the subscription link to remain")
  }
  let calls = sub.transport.take_calls()
  assert_false(transport_has_abort_on(calls, 42))
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "standalone FETCH stream-open wait expires and cancels the request" {
  let config = { ..RelayConfig::default(), max_request_wait_ms: 50UL, }
  let core = RelayCore::new(config)
  let fetcher = RelayPeer::new(core)
  let publisher = RelayPeer::new(core)
  fetcher.connect()
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  feed_test_object(publisher, 60, 0UL, 0UL, b"a")
  core.cycle(0UL)
  ignore(fetcher.transport.take_calls())
  fetcher.fetch(50, 2UL, track, { group: 0UL, object: 0UL, }, {
    group: 0UL,
    object: 1UL,
  })
  core.cycle(0UL)
  let conn = core.connections.get(fetcher.id).unwrap()
  assert_true(conn.fetch_responses.contains(RequestId(2UL)))
  assert_false(conn.fill_request_links.contains(RequestId(2UL)))
  let job = conn.fetch_responses.get(RequestId(2UL)).unwrap()
  assert_false(job.stream_open)
  assert_eq(job.stream_open_deadline_ms, Some(50UL))
  core.cycle(49UL)
  assert_true(conn.fetch_responses.contains(RequestId(2UL)))
  ignore(fetcher.transport.take_calls())
  core.cycle(50UL)
  assert_true(conn.fetch_responses.is_empty())
  let calls = fetcher.transport.take_calls()
  assert_true(transport_has_abort_on(calls, 50))
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "relay resolves relative FETCH from cache tail for a FETCH-only connection" {
  let core = RelayCore::new(RelayConfig::default())
  let fetcher = RelayPeer::new(core)
  let publisher = RelayPeer::new(core)
  fetcher.connect()
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  feed_test_object(publisher, 60, 1UL, 0UL, b"a")
  feed_test_object(publisher, 61, 5UL, 0UL, b"b")
  core.cycle(0UL)
  assert_eq(core.tracks[track_key(track)].cache.tail, Some((5UL, 0UL)))
  assert_true(
    core.connections.get(fetcher.id).unwrap().registrations.is_empty(),
  )
  ignore(fetcher.transport.take_calls())
  fetcher.fetch_with_parameters(50, 4UL, track, [
    LocationFilter(RelativeStart(1UL)),
  ])
  core.cycle(0UL)
  let calls = fetcher.transport.take_calls()
  match transport_fetch_ok(calls, 50) {
    Some(response) => {
      assert_eq(response.end_location, { group: 5UL, object: 0UL, })
      assert_eq(response.end_of_track, 0)
    }
    None => fail("expected FETCH_OK")
  }
  assert_true(fetcher.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  let data_calls = fetcher.transport.take_calls()
  let stream_bytes = transport_stream_bytes(data_calls, 70)
  match @protocol.decode_fetch_header(stream_bytes) {
    Complete(header, header_bytes) => {
      assert_eq(header.request_id, 4UL)
      let decoder = @protocol.FetchDataDecoder::new(Ascending)
      let mut remaining = stream_bytes[header_bytes:].to_owned()
      match decoder.decode_next(remaining) {
        Complete(FetchDataObject(object), frame_bytes) => {
          assert_eq(object.group_id, 5UL)
          assert_eq(object.object_id, 0UL)
          remaining = remaining[frame_bytes:].to_owned()
        }
        _ => fail("expected a FETCH object frame")
      }
      assert_true(remaining.is_empty())
    }
    _ => fail("expected a FETCH_HEADER")
  }
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "relay rejects RelativeStart(0), NextObject, and relative FETCH without a cache tail" {
  let core = RelayCore::new(RelayConfig::default())
  let fetcher = RelayPeer::new(core)
  let publisher = RelayPeer::new(core)
  fetcher.connect()
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  ignore(fetcher.transport.take_calls())
  fetcher.fetch_with_parameters(50, 4UL, track, [
    LocationFilter(RelativeStart(1UL)),
  ])
  core.cycle(0UL)
  assert_true(
    transport_has_request_error(fetcher.transport.take_calls(), 50, 0x11UL),
  )
  feed_test_object(publisher, 60, 5UL, 0UL, b"a")
  core.cycle(0UL)
  assert_eq(core.tracks[track_key(track)].cache.tail, Some((5UL, 0UL)))
  ignore(fetcher.transport.take_calls())
  fetcher.fetch_with_parameters(51, 6UL, track, [
    LocationFilter(RelativeStart(0UL)),
  ])
  core.cycle(0UL)
  assert_true(
    transport_has_request_error(fetcher.transport.take_calls(), 51, 0x11UL),
  )
  fetcher.fetch_with_parameters(52, 8UL, track, [LocationFilter(NextObject)])
  core.cycle(0UL)
  assert_true(
    transport_has_request_error(fetcher.transport.take_calls(), 52, 0x11UL),
  )
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "empty but valid cached FETCH accepts with FETCH_OK and an unknown range marker" {
  let core = RelayCore::new(RelayConfig::default())
  let fetcher = RelayPeer::new(core)
  let publisher = RelayPeer::new(core)
  fetcher.connect()
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  feed_test_object(publisher, 60, 5UL, 0UL, b"a")
  core.cycle(0UL)
  assert_eq(core.tracks[track_key(track)].cache.tail, Some((5UL, 0UL)))
  core.transport_closed(publisher.id)
  core.cycle(0UL)
  assert_false(core.connection_exists(publisher.id))
  ignore(fetcher.transport.take_calls())
  fetcher.fetch(50, 4UL, track, { group: 2UL, object: 0UL, }, {
    group: 3UL,
    object: 0UL,
  })
  core.cycle(0UL)
  let calls = fetcher.transport.take_calls()
  match transport_fetch_ok(calls, 50) {
    Some(response) => {
      assert_eq(response.end_location, {
        group: 3UL,
        object: 0xffffffffffffffffUL,
      })
      assert_eq(response.end_of_track, 0)
    }
    None => fail("expected FETCH_OK")
  }
  assert_true(fetcher.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  let data_calls = fetcher.transport.take_calls()
  assert_eq(transport_fin_count(data_calls, 70), 1)
  let stream_bytes = transport_stream_bytes(data_calls, 70)
  match @protocol.decode_fetch_header(stream_bytes) {
    Complete(header, header_bytes) => {
      assert_eq(header.request_id, 4UL)
      let frames = decode_fetch_data_frames(stream_bytes)
      assert_eq(frames.length(), 1)
      match frames[0] {
        FetchDataRangeEnd(range_end) => {
          assert_eq(range_end.group_id, 3UL)
          assert_eq(range_end.object_id, 0xffffffffffffffffUL)
          assert_eq(range_end.kind, EndOfUnknownRange)
        }
        _ => fail("expected an unknown range marker")
      }
      assert_true(header_bytes < stream_bytes.length())
    }
    _ => fail("expected a FETCH_HEADER")
  }
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "fill FETCH over the response budget resets its data stream" {
  let config = { ..RelayConfig::default(), max_fetch_response_bytes: 1UL, }
  let core = RelayCore::new(config)
  let sub = RelayPeer::new(core)
  let publisher = RelayPeer::new(core)
  sub.connect()
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  feed_test_object(publisher, 60, 0UL, 0UL, b"a")
  core.cycle(0UL)
  assert_eq(core.tracks[track_key(track)].cache.tail, Some((0UL, 0UL)))
  ignore(sub.transport.take_calls())
  sub.subscribe(42, 2UL, track, parameters=[
    FillParameters([LocationFilter(AbsoluteStart(0UL, 0UL))]),
  ])
  core.cycle(0UL)
  let sub_conn = core.connections.get(sub.id).unwrap()
  assert_true(sub_conn.fetch_responses.is_empty())
  assert_true(sub_conn.fill_request_links.is_empty())
  assert_true(sub.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  let calls = sub.transport.take_calls()
  assert_eq(transport_abort_code(calls, 70), Some(0x9UL))
  assert_eq(transport_fin_count(calls, 70), 0)
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "relative FETCH keeps session bounds when the cache advances in the same cycle" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  feed_test_object(publisher, 60, 1UL, 0UL, b"a")
  core.cycle(0UL)
  assert_eq(core.tracks[track_key(track)].cache.tail, Some((1UL, 0UL)))
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  assert_eq(core.connections.get(sub.id).unwrap().registrations.length(), 1)
  ignore(sub.transport.take_calls())
  sub.fetch_with_parameters(50, 4UL, track, [LocationFilter(RelativeStart(1UL))])
  feed_test_object(publisher, 61, 5UL, 0UL, b"b")
  core.cycle(0UL)
  assert_eq(core.tracks[track_key(track)].cache.tail, Some((5UL, 0UL)))
  let calls = sub.transport.take_calls()
  match transport_fetch_ok(calls, 50) {
    Some(response) => {
      assert_eq(response.end_location, { group: 1UL, object: 0UL, })
      assert_eq(response.end_of_track, 0)
    }
    None => fail("expected FETCH_OK")
  }
  assert_true(sub.transport.complete_open(Opened(StreamId(60))))
  core.cycle(0UL)
  assert_true(sub.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  let data_calls = sub.transport.take_calls()
  let stream_bytes = transport_stream_bytes(data_calls, 70)
  match @protocol.decode_fetch_header(stream_bytes) {
    Complete(header, header_bytes) => {
      assert_eq(header.request_id, 4UL)
      let decoder = @protocol.FetchDataDecoder::new(Ascending)
      let mut remaining = stream_bytes[header_bytes:].to_owned()
      match decoder.decode_next(remaining) {
        Complete(FetchDataObject(object), frame_bytes) => {
          assert_eq(object.group_id, 1UL)
          assert_eq(object.object_id, 0UL)
          remaining = remaining[frame_bytes:].to_owned()
        }
        _ => fail("expected a FETCH object frame")
      }
      assert_true(remaining.is_empty())
    }
    _ => fail("expected a FETCH_HEADER")
  }
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "relative FETCH resolves from the LargestObject publish parameter without a cache tail" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let fetcher = RelayPeer::new(core)
  publisher.connect()
  fetcher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track, parameters=[LargestObject(5UL, 0UL)])
  core.cycle(0UL)
  assert_true(core.tracks[track_key(track)].cache.tail is None)
  ignore(publisher.transport.take_calls())
  ignore(fetcher.transport.take_calls())
  fetcher.fetch_with_parameters(50, 4UL, track, [
    LocationFilter(RelativeStart(1UL)),
  ])
  core.cycle(0UL)
  assert_true(publisher.transport.complete_open(Opened(StreamId(80))))
  core.cycle(0UL)
  let calls = publisher.transport.take_calls()
  match transport_fetch_request(calls, 80) {
    Some(message) => {
      assert_eq(message.track, track)
      let mut filter : @protocol.LocationFilter? = None
      for parameter in message.parameters {
        if parameter is LocationFilter(value) {
          filter = Some(value)
        }
      }
      assert_eq(filter, Some(AbsoluteRange(5UL, 0UL, 5UL, 0UL)))
    }
    None => fail("expected an upstream FETCH")
  }
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "cache clear keeps the subscription session's largest published location" {
  let core = RelayCore::new(RelayConfig::default())
  let sub = RelayPeer::new(core)
  let publisher = RelayPeer::new(core)
  sub.connect()
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  feed_test_object(publisher, 60, 5UL, 0UL, b"a")
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  let hub = core.tracks[track_key(track)]
  assert_eq(hub.cache.tail, Some((5UL, 0UL)))
  core.clear_track_cache(hub)
  assert_true(hub.cache.tail is None)
  ignore(sub.transport.take_calls())
  ignore(publisher.transport.take_calls())
  sub.fetch_with_parameters(50, 4UL, track, [LocationFilter(RelativeStart(1UL))])
  core.cycle(0UL)
  assert_true(publisher.transport.complete_open(Opened(StreamId(80))))
  core.cycle(0UL)
  let calls = publisher.transport.take_calls()
  match transport_fetch_request(calls, 80) {
    Some(message) => {
      let mut filter : @protocol.LocationFilter? = None
      for parameter in message.parameters {
        if parameter is LocationFilter(value) {
          filter = Some(value)
        }
      }
      assert_eq(filter, Some(AbsoluteRange(5UL, 0UL, 5UL, 0UL)))
    }
    None => fail("expected an upstream FETCH")
  }
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "RelativeStart(0) is valid when the cache tail is in the max group" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let fetcher = RelayPeer::new(core)
  publisher.connect()
  fetcher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  feed_test_object(publisher, 60, 0xffffffffffffffffUL, 0UL, b"a")
  core.cycle(0UL)
  assert_eq(
    core.tracks[track_key(track)].cache.tail,
    Some((0xffffffffffffffffUL, 0UL)),
  )
  ignore(fetcher.transport.take_calls())
  fetcher.fetch_with_parameters(50, 4UL, track, [
    LocationFilter(RelativeStart(0UL)),
  ])
  core.cycle(0UL)
  let calls = fetcher.transport.take_calls()
  match transport_fetch_ok(calls, 50) {
    Some(response) => {
      assert_eq(response.end_location, {
        group: 0xffffffffffffffffUL,
        object: 0UL,
      })
      assert_eq(response.end_of_track, 0)
    }
    None => fail("expected FETCH_OK")
  }
  assert_true(fetcher.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  let data_calls = fetcher.transport.take_calls()
  let stream_bytes = transport_stream_bytes(data_calls, 70)
  match @protocol.decode_fetch_header(stream_bytes) {
    Complete(header, header_bytes) => {
      assert_eq(header.request_id, 4UL)
      let decoder = @protocol.FetchDataDecoder::new(Ascending)
      let mut remaining = stream_bytes[header_bytes:].to_owned()
      match decoder.decode_next(remaining) {
        Complete(FetchDataObject(object), frame_bytes) => {
          assert_eq(object.group_id, 0xffffffffffffffffUL)
          assert_eq(object.object_id, 0UL)
          remaining = remaining[frame_bytes:].to_owned()
        }
        _ => fail("expected a FETCH object frame")
      }
      assert_true(remaining.is_empty())
    }
    _ => fail("expected a FETCH_HEADER")
  }
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "SUBSCRIBE_TRACKS outgoing publish seeds and propagates largest for relative FETCH" {
  let core = RelayCore::new(RelayConfig::default())
  let sub = RelayPeer::new(core)
  let publisher = RelayPeer::new(core)
  sub.connect()
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  feed_test_object(publisher, 60, 1UL, 0UL, b"a")
  core.cycle(0UL)
  assert_eq(core.tracks[track_key(track)].cache.tail, Some((1UL, 0UL)))
  ignore(sub.transport.take_calls())
  sub.subscribe_tracks(40, 0UL, prefix)
  core.cycle(0UL)
  assert_true(sub.transport.complete_open(Opened(StreamId(20))))
  core.cycle(0UL)
  ignore(sub.transport.take_calls())
  peer_accept_local_publish(sub, 20)
  core.cycle(0UL)
  let sub_conn = core.connections.get(sub.id).unwrap()
  assert_eq(sub_conn.outgoing_publishes.length(), 1)
  assert_eq(core.tracks[track_key(track)].links.length(), 1)
  ignore(sub.transport.take_calls())
  sub.fetch_with_parameters(50, 4UL, track, [LocationFilter(RelativeStart(1UL))])
  core.cycle(0UL)
  let calls = sub.transport.take_calls()
  match transport_fetch_ok(calls, 50) {
    Some(response) => {
      assert_eq(response.end_location, { group: 1UL, object: 0UL, })
      assert_eq(response.end_of_track, 0)
    }
    None => fail("expected FETCH_OK")
  }
  assert_true(sub.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  let data_calls = sub.transport.take_calls()
  let stream_bytes = transport_stream_bytes(data_calls, 70)
  match @protocol.decode_fetch_header(stream_bytes) {
    Complete(header, header_bytes) => {
      assert_eq(header.request_id, 4UL)
      let decoder = @protocol.FetchDataDecoder::new(Ascending)
      let mut remaining = stream_bytes[header_bytes:].to_owned()
      match decoder.decode_next(remaining) {
        Complete(FetchDataObject(object), frame_bytes) => {
          assert_eq(object.group_id, 1UL)
          assert_eq(object.object_id, 0UL)
          remaining = remaining[frame_bytes:].to_owned()
        }
        _ => fail("expected a FETCH object frame")
      }
      assert_true(remaining.is_empty())
    }
    _ => fail("expected a FETCH_HEADER")
  }
  feed_test_object(publisher, 61, 5UL, 0UL, b"b")
  core.cycle(0UL)
  assert_eq(core.tracks[track_key(track)].cache.tail, Some((5UL, 0UL)))
  assert_true(sub.transport.complete_open(Opened(StreamId(60))))
  core.cycle(0UL)
  ignore(sub.transport.take_calls())
  sub.fetch_with_parameters(51, 6UL, track, [LocationFilter(RelativeStart(1UL))])
  core.cycle(0UL)
  let calls = sub.transport.take_calls()
  match transport_fetch_ok(calls, 51) {
    Some(response) => {
      assert_eq(response.end_location, { group: 5UL, object: 0UL, })
      assert_eq(response.end_of_track, 0)
    }
    None => fail("expected FETCH_OK")
  }
  assert_true(sub.transport.complete_open(Opened(StreamId(72))))
  core.cycle(0UL)
  let data_calls = sub.transport.take_calls()
  let stream_bytes = transport_stream_bytes(data_calls, 72)
  match @protocol.decode_fetch_header(stream_bytes) {
    Complete(header, header_bytes) => {
      assert_eq(header.request_id, 6UL)
      let decoder = @protocol.FetchDataDecoder::new(Ascending)
      let mut remaining = stream_bytes[header_bytes:].to_owned()
      match decoder.decode_next(remaining) {
        Complete(FetchDataObject(object), frame_bytes) => {
          assert_eq(object.group_id, 5UL)
          assert_eq(object.object_id, 0UL)
          remaining = remaining[frame_bytes:].to_owned()
        }
        _ => fail("expected a FETCH object frame")
      }
      assert_true(remaining.is_empty())
    }
    _ => fail("expected a FETCH_HEADER")
  }
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}
