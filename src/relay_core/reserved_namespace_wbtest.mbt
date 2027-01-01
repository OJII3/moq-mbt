///|
fn reserved_track_for_relay() -> @protocol.TrackName {
  { namespace_fields: [b"."], name: b"video", }
}

///|
fn reserved_namespace_for_relay() -> @protocol.TrackNamespace {
  { fields: [b"."], }
}

///|
fn mandatory_properties_for_relay() -> Bytes {
  @protocol.encode_vi64(0x4000UL) + @protocol.encode_vi64(1UL)
}

///|
fn RelayHarness::peer_publish_with_properties(
  self : RelayHarness,
  stream : Int64,
  request_id : UInt64,
  track : @protocol.TrackName,
  properties : Bytes,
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
          properties,
        }).unwrap(),
      ),
    ),
  )
}

///|
fn RelayHarness::peer_subscribe_namespace(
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
        @protocol.encode_subscribe_namespace({
          request_id,
          track_namespace: prefix,
          parameters: [],
        }).unwrap(),
      ),
    ),
  )
}

///|
fn RelayHarness::peer_fetch(
  self : RelayHarness,
  stream : Int64,
  request_id : UInt64,
  track : @protocol.TrackName,
) -> Unit {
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
          parameters: [LocationFilter(AbsoluteGroupRange(0UL, 0UL, 0UL))],
        }).unwrap(),
      ),
    ),
  )
}

///|
test "relay rejects reserved namespace requests with DOES_NOT_EXIST" {
  let harness = RelayHarness::new()
  harness.connect()
  harness.peer_publish(40, 0UL, reserved_track_for_relay())
  harness.core.cycle(0UL)
  assert_eq(harness.core.tracks.length(), 0)
  assert_true(
    transport_has_request_error(
      harness.transport.take_calls(),
      40,
      @protocol.request_error_does_not_exist,
    ),
  )
  harness.peer_subscribe(41, 2UL, reserved_track_for_relay(), parameters=[
    RendezvousTimeout(1000UL),
  ])
  harness.core.cycle(0UL)
  assert_true(
    transport_has_request_error(
      harness.transport.take_calls(),
      41,
      @protocol.request_error_does_not_exist,
    ),
  )
  assert_eq(harness.core.pending_subscriptions.length(), 0)
  harness.peer_fetch(42, 4UL, reserved_track_for_relay())
  harness.core.cycle(0UL)
  assert_true(
    transport_has_request_error(
      harness.transport.take_calls(),
      42,
      @protocol.request_error_does_not_exist,
    ),
  )
  harness.peer_publish_namespace(43, 6UL, reserved_namespace_for_relay())
  harness.core.cycle(0UL)
  assert_true(
    transport_has_request_error(
      harness.transport.take_calls(),
      43,
      @protocol.request_error_does_not_exist,
    ),
  )
  assert_eq(harness.core.namespaces.length(), 0)
  harness.peer_subscribe_namespace(44, 8UL, reserved_namespace_for_relay())
  harness.core.cycle(0UL)
  assert_true(
    transport_has_request_error(
      harness.transport.take_calls(),
      44,
      @protocol.request_error_does_not_exist,
    ),
  )
  harness.peer_subscribe_tracks(45, 10UL, reserved_namespace_for_relay())
  harness.core.cycle(0UL)
  assert_true(
    transport_has_request_error(
      harness.transport.take_calls(),
      45,
      @protocol.request_error_does_not_exist,
    ),
  )
}

///|
test "relay rejects PUBLISH with an unknown mandatory track property" {
  let harness = RelayHarness::new()
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish_with_properties(
    40,
    0UL,
    track,
    mandatory_properties_for_relay(),
  )
  harness.core.cycle(0UL)
  assert_eq(harness.core.tracks.length(), 0)
  assert_true(
    transport_has_request_error(
      harness.transport.take_calls(),
      40,
      @protocol.request_error_unsupported_extension,
    ),
  )
}

///|
test "relay rejects SUBSCRIBE when hub track properties are unknown mandatory" {
  let harness = RelayHarness::new()
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  let hub = harness.core.tracks[track_key(track)]
  hub.properties = mandatory_properties_for_relay()
  harness.peer_subscribe(41, 2UL, track)
  harness.core.cycle(0UL)
  assert_eq(hub.links.length(), 0)
  assert_true(
    transport_has_request_error(
      harness.transport.take_calls(),
      41,
      @protocol.request_error_unsupported_extension,
    ),
  )
}

///|
test "relay rejects FETCH when hub track properties are unknown mandatory" {
  let harness = RelayHarness::new()
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  harness.core.tracks[track_key(track)].properties = mandatory_properties_for_relay()
  harness.peer_fetch(41, 2UL, track)
  harness.core.cycle(0UL)
  assert_true(
    transport_has_request_error(
      harness.transport.take_calls(),
      41,
      @protocol.request_error_unsupported_extension,
    ),
  )
}

///|
test "relay SUBSCRIBE_TRACKS skips tracks with unknown mandatory properties" {
  let core = RelayCore::new(RelayConfig::default())
  let subscriber = RelayPeer::new(core)
  let publisher = RelayPeer::new(core)
  subscriber.connect()
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  core.tracks[track_key(track)].properties = mandatory_properties_for_relay()
  ignore(subscriber.transport.take_calls())
  subscriber.subscribe_tracks(45, 2UL, { fields: [b"demo"], })
  core.cycle(0UL)
  let conn = core.connections.get(subscriber.id).unwrap()
  assert_eq(conn.outgoing_publishes.length(), 0)
  let calls = subscriber.transport.take_calls()
  let mut skipped = false
  for call in calls {
    match call {
      Send(_, bytes, _) =>
        match @protocol.decode_control(bytes) {
          Complete(PublishSkipped(_), _) => skipped = true
          _ => ()
        }
      _ => ()
    }
  }
  assert_true(skipped)
}

///|
test "relay fails upstream fetch with UNSUPPORTED_EXTENSION before forwarding FETCH_OK" {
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
  assert_eq(core.upstream_fetches.length(), 1)
  let sub_conn = core.connections.get(sub.id).unwrap()
  let publisher_conn = core.connections.get(publisher.id).unwrap()
  let job_id = sub_conn.downstream_fetch_jobs.get(RequestId(2UL)).unwrap()
  let job = core.upstream_fetches.get(job_id).unwrap()
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  let response = @protocol.FetchOkMessage::{
    end_of_track: 0,
    end_location: { group: 0UL, object: 5UL, },
    parameters: [],
    track_properties: mandatory_properties_for_relay(),
  }
  core.handle_fetch_notice(
    publisher_conn,
    LocalFetchResponseAcceptedNotice(
      job.upstream_request_id,
      StreamId(60),
      response,
    ),
  )
  core.cycle(0UL)
  assert_eq(core.upstream_fetches.length(), 0)
  assert_true(job.closed)
  let sub_calls = sub.transport.take_calls()
  assert_true(
    transport_has_request_error(
      sub_calls, 50, @protocol.request_error_unsupported_extension,
    ),
  )
}

///|
test "relay handlers reject reserved namespaces without session pre-checks" {
  let harness = RelayHarness::new()
  harness.connect()
  let conn = harness.core.connections.get(harness.id).unwrap()
  let valid_track = @protocol.TrackName::from_utf8_field("demo", "video")
  let valid_namespace = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let reserved_track = reserved_track_for_relay()
  let reserved_namespace = reserved_namespace_for_relay()
  ignore(harness.transport.take_calls())
  harness.peer_publish(40, 0UL, valid_track)
  harness.core.handle_publication(
    conn,
    @session.InboundRequest::new(0UL, 40),
    reserved_track,
    [],
    b"",
  )
  assert_true(
    transport_has_request_error(
      harness.transport.take_calls(),
      40,
      @protocol.request_error_does_not_exist,
    ),
  )
  harness.peer_publish(42, 2UL, valid_track, track_alias=2UL)
  harness.core.handle_publication(
    conn,
    @session.InboundRequest::new(2UL, 42),
    valid_track,
    [TrackNamespacePrefix(reserved_namespace)],
    b"",
  )
  assert_true(
    transport_has_request_error(
      harness.transport.take_calls(),
      42,
      @protocol.request_error_does_not_exist,
    ),
  )
  harness.peer_subscribe(44, 4UL, valid_track)
  harness.core.handle_subscription(
    conn,
    @session.InboundRequest::new(4UL, 44),
    reserved_track,
    [],
  )
  assert_true(
    transport_has_request_error(
      harness.transport.take_calls(),
      44,
      @protocol.request_error_does_not_exist,
    ),
  )
  harness.peer_fetch(46, 6UL, valid_track)
  harness.core.handle_peer_fetch(
    conn,
    @session.InboundRequest::new(6UL, 46),
    reserved_track,
    Unresolved,
    [],
  )
  assert_true(
    transport_has_request_error(
      harness.transport.take_calls(),
      46,
      @protocol.request_error_does_not_exist,
    ),
  )
  harness.peer_publish_namespace(48, 8UL, valid_namespace)
  harness.core.handle_namespace_publication(
    conn,
    @session.InboundRequest::new(8UL, 48),
    reserved_namespace,
  )
  assert_true(
    transport_has_request_error(
      harness.transport.take_calls(),
      48,
      @protocol.request_error_does_not_exist,
    ),
  )
  harness.peer_subscribe_namespace(50, 10UL, valid_namespace)
  harness.core.handle_namespace_subscription_requested(
    conn,
    @session.InboundRequest::new(10UL, 50),
    reserved_namespace,
  )
  assert_true(
    transport_has_request_error(
      harness.transport.take_calls(),
      50,
      @protocol.request_error_does_not_exist,
    ),
  )
  harness.peer_subscribe_tracks(52, 12UL, valid_namespace)
  harness.core.handle_subscribe_tracks_requested(
    conn,
    @session.InboundRequest::new(12UL, 52),
    reserved_namespace,
    [],
  )
  assert_true(
    transport_has_request_error(
      harness.transport.take_calls(),
      52,
      @protocol.request_error_does_not_exist,
    ),
  )
  assert_eq(harness.core.tracks.length(), 0)
  assert_eq(harness.core.namespaces.length(), 0)
  assert_eq(harness.core.pending_subscriptions.length(), 0)
  assert_eq(harness.core.stats().unexpected_session_errors, 0UL)
}

///|
test "relay accepts the shared supported track property set" {
  let mut properties = b""
  let mut previous = 0UL
  for kind in @protocol.supported_track_property_kinds {
    assert_true(@protocol.is_supported_track_property(kind))
    assert_true(kind >= previous)
    let entry = if kind == @protocol.property_immutable_properties {
      let nested = @protocol.encode_vi64(0x02UL) + @protocol.encode_vi64(1UL)
      @protocol.encode_vi64(kind - previous) +
      @protocol.encode_vi64(nested.length().to_uint64()) +
      nested
    } else {
      @protocol.encode_vi64(kind - previous) + @protocol.encode_vi64(1UL)
    }
    properties = properties + entry
    previous = kind
  }
  assert_eq(@protocol.unknown_mandatory_track_property(properties), Ok(None))
  let mandatory = @protocol.encode_vi64(0x4000UL) + @protocol.encode_vi64(1UL)
  assert_eq(
    @protocol.unknown_mandatory_track_property(mandatory),
    Ok(Some(0x4000UL)),
  )
  let harness = RelayHarness::new()
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish_with_properties(40, 0UL, track, properties)
  harness.core.cycle(0UL)
  assert_true(harness.core.tracks.contains(track_key(track)))
  let hub = harness.core.tracks[track_key(track)]
  assert_eq(hub.properties, properties)
  assert_eq(@protocol.default_publisher_priority(hub.properties), Ok(1))
  harness.peer_publish_with_properties(
    42,
    2UL,
    track,
    mandatory,
    track_alias=2UL,
  )
  harness.core.cycle(0UL)
  assert_true(
    transport_has_request_error(
      harness.transport.take_calls(),
      42,
      @protocol.request_error_unsupported_extension,
    ),
  )
}
