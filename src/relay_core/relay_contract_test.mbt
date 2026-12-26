///|
/// Public-API contract tests for the relay core. Unlike the white-box tests,
/// these only use `RelayCore`'s exported methods, `relay_session`,
/// `RelayConnectionPort`, and observable stats/failures.
priv struct ContractPeer {
  core : @relay_core.RelayCore
  transport : @test_support.ScriptedTransport
  driver : @driver.SessionDriver[@test_support.ScriptedTransport]
  id : Int64
}

///|
fn contract_peer(
  core : @relay_core.RelayCore,
  config : @relay_core.RelayConfig,
) -> ContractPeer {
  let transport = @test_support.ScriptedTransport::new()
  let session = @relay_core.relay_session(config~).unwrap()
  session.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  let driver = @driver.SessionDriver::new(
    transport,
    session,
    config.driver_config,
  )
  let port = @relay_core.RelayConnectionPort::from_driver(driver~)
  let id = core.add_connection(port).unwrap()
  { core, transport, driver, id, }
}

///|
fn ContractPeer::connect(self : ContractPeer) -> Unit raise {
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
fn ContractPeer::publish(
  self : ContractPeer,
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
        @protocol.encode_publish({
          request_id,
          track,
          track_alias: 1UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
  )
}

///|
fn ContractPeer::subscribe(
  self : ContractPeer,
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
        @protocol.encode_subscribe({ request_id, track, parameters: [], }).unwrap(),
      ),
    ),
  )
}

///|
fn contract_feed_object(
  peer : ContractPeer,
  stream : Int64,
  frames : Array[@protocol.SubgroupFrame],
) -> Unit {
  let header = @protocol.SubgroupHeader::{
    track_alias: 1UL,
    group_id: 0UL,
    subgroup_id_mode: Zero,
    publisher_priority: Some(128),
    end_of_group: false,
    first_object: true,
    has_properties: false,
  }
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
fn contract_frame(
  object_id : UInt64,
  payload : Bytes,
) -> @protocol.SubgroupFrame {
  { object_id, status: Normal, properties: b"", payload, }
}

///|
test "relay core public contract accepts PUBLISH and SUBSCRIBE" {
  let config = @relay_core.RelayConfig::default()
  let core = @relay_core.RelayCore::new(config)
  let peer = contract_peer(core, config)
  peer.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  peer.publish(40, 0UL, track)
  core.cycle(0UL)
  peer.subscribe(41, 2UL, track)
  core.cycle(0UL)
  let stats = core.stats()
  assert_eq(stats.unexpected_session_errors, 0UL)
  assert_eq(stats.stale_session_errors, 0UL)
  assert_true(core.connection_active(peer.id))
  assert_true(core.take_failures().is_empty())
}

///|
test "relay core public contract enforces the per-connection buffer budget" {
  let config = {
    ..@relay_core.RelayConfig::default(),
    max_buffered_bytes_per_destination: 1000UL,
    max_buffered_bytes_total: 1000UL,
    max_buffered_bytes_per_connection: 40UL,
  }
  let core = @relay_core.RelayCore::new(config)
  let peer = contract_peer(core, config)
  peer.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  peer.publish(40, 0UL, track)
  core.cycle(0UL)
  peer.subscribe(41, 2UL, track)
  core.cycle(0UL)
  contract_feed_object(peer, 50, [
    contract_frame(0UL, Bytes::make(20, b'a')),
    contract_frame(1UL, Bytes::make(20, b'b')),
  ])
  core.cycle(0UL)
  let stats = core.stats()
  assert_eq(stats.buffered_bytes, 0UL)
  assert_eq(stats.link_overflows, 1UL)
  assert_eq(stats.dropped_frames, 0UL)
  assert_true(core.connection_active(peer.id))
}

///|
test "relay core public contract drains with GOAWAY and closes" {
  let config = @relay_core.RelayConfig::default()
  let core = @relay_core.RelayCore::new(config)
  let peer = contract_peer(core, config)
  peer.connect()
  core.drain()
  assert_true(core.draining())
  assert_true(peer.transport.complete_send(StreamId(10), Written))
  core.cycle(0UL)
  assert_true(core.closed())
  assert_false(core.draining())
  assert_false(core.connection_exists(peer.id))
  assert_true(core.take_failures().is_empty())
}
