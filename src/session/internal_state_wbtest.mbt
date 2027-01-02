///|
test "stream table owns route, tombstone, and discarded invariants" {
  let streams = StreamTable::new()
  let first = StreamId(4)
  streams.set_owner(first, TrackResponse(RequestId(2UL)))
  assert_true(streams.owner(first) is Some(TrackResponse(RequestId(2UL))))
  assert_true(streams.has_route(first))
  assert_true(streams.is_closed_route(first) == false)
  streams.mark_closed_route(first)
  assert_true(streams.is_closed_route(first))
  assert_eq(streams.evict_closed_routes(1UL).length(), 0)
  let second = StreamId(6)
  streams.set_owner(second, TrackResponse(RequestId(3UL)))
  streams.mark_closed_route(second)
  let evicted = streams.evict_closed_routes(1UL)
  assert_eq(evicted.length(), 1)
  assert_true(evicted[0] == first)
  assert_true(streams.owner(first) is None)
  assert_true(streams.stream_kind(first) is Some(Discarded))
  assert_eq(streams.metadata_entry_count(), 2UL)
  let third = StreamId(8)
  streams.set_owner(third, TrackResponse(RequestId(4UL)))
  streams.mark_closed_route(third)
  ignore(streams.evict_closed_routes(1UL))
  assert_true(streams.owner(second) is None)
  assert_true(streams.stream_kind(first) is None)
  assert_eq(streams.metadata_entry_count(), 2UL)
  streams.clear()
  assert_true(streams.owner(third) is None)
  assert_eq(streams.metadata_entry_count(), 0UL)
}

///|
test "request table owns peer request and update id invariants" {
  let table = RequestTable::new()
  let first = StreamId(4)
  table.map_peer_request(RequestId(2UL), first)
  assert_true(table.peer_request_stream(RequestId(2UL)) == Some(first))
  table.register_peer_update(RequestId(9UL), first)
  assert_true(table.peer_request_id_seen(RequestId(9UL)))
  table.release_peer_update(RequestId(9UL), 0UL)
  assert_true(table.peer_request_id_seen(RequestId(9UL)))
  assert_eq(table.metadata_entry_count(), 1UL)
  table.release_peer_request_ids_for_stream(first)
  assert_true(table.peer_request_stream(RequestId(2UL)) is None)
  let goaways = RequestGoAwayState::new()
  goaways.mark_request_goaway(first, { uri: b"", timeout_ms: 5UL, })
  assert_true(goaways.has_request_goaway(first))
  goaways.clear_request_goaway(first)
  assert_true(!goaways.has_request_goaway(first))
  goaways.clear()
  table.clear()
}

///|
test "stream table releases buffers and classification through methods" {
  let table = StreamTable::new()
  let counter = BufferCounter::new()
  let stream = StreamId(10)
  table.set_unclassified_buffer(stream, ByteQueue::tracked(counter))
  let inbound = ByteQueue::tracked(counter)
  inbound.append(b"\x01")
  table.set_inbound_buffer(stream, inbound)
  assert_true(table.unclassified_buffer(stream) is Some(_))
  assert_true(table.inbound_buffer(stream) is Some(_))
  assert_eq(counter.bytes, 1UL)
  table.set_stream_kind(stream, Request)
  assert_true(table.stream_kind(stream) is Some(Request))
  assert_true(table.unclassified_buffer(stream) is None)
  table.release_unclassified_buffer(stream)
  assert_true(table.unclassified_buffer(stream) is None)
  assert_true(table.inbound_buffer(stream) is None)
  assert_true(table.has_inbound_buffer(stream) == false)
  assert_eq(counter.bytes, 0UL)
  table.set_stream_kind(stream, Discarded)
  table.clear_discarded_stream(stream)
  assert_true(table.stream_kind(stream) is None)
}

///|
test "object stream registry owns token and pending invariants" {
  let registry = ObjectStreamRegistry::new()
  let header = @protocol.SubgroupHeader::{
    track_alias: 1UL,
    group_id: 0UL,
    subgroup_id_mode: Zero,
    publisher_priority: None,
    end_of_group: false,
    first_object: true,
    has_properties: false,
  }
  let token = registry.open_pending(StreamId(4), header)
  assert_eq(token.to_uint64(), 0UL)
  let second_token = registry.open_pending(StreamId(6), header)
  assert_eq(second_token.to_uint64(), 1UL)
  assert_true(registry.has_pending_for(StreamId(4)))
  assert_true(registry.stream_for_token(token) is None)
  assert_eq(registry.allocate_datagram_token().to_uint64(), 0UL)
  assert_eq(registry.allocate_datagram_token().to_uint64(), 1UL)
  assert_true(registry.has_pending_work())
  ignore(registry.cancel_pending_for_subscription(StreamId(4), 7UL))
  assert_true(
    registry.pending(token).unwrap().cancelled_error_code == Some(7UL),
  )
  ignore(registry.remove_pending(token))
  ignore(registry.remove_pending(second_token))
  assert_true(!registry.has_pending_work())
  let streams = StreamTable::new()
  let outgoing = OutgoingObjectStream::{
    subscription_stream: StreamId(4),
    header,
    token,
    previous_object_id: None,
    resolved_subgroup_id: None,
    finishing: false,
    abort_sent: false,
    partial_object: None,
  }
  streams.register_outgoing(StreamId(8), outgoing)
  assert_true(streams.outgoing(StreamId(8)) is Some(_))
  assert_true(streams.outgoing_streams_for(StreamId(4)) == [StreamId(8)])
  assert_true(streams.close_outgoing(StreamId(8)) is Some(_))
  assert_true(streams.outgoing(StreamId(8)) is None)
}

///|
test "stream table ignores and releases incoming streams" {
  let table = StreamTable::new()
  let counter = BufferCounter::new()
  let stream = StreamId(12)
  let incoming = table.incoming_or_init(stream, counter)
  let buffer = table.ensure_buffer(stream, counter)
  buffer.append(b"ab")
  assert_true(table.incoming(stream) is Some(_))
  assert_true(table.incoming_streams_for(RequestId(1UL)).is_empty())
  incoming.route = Some({
    request_id: RequestId(1UL),
    header: {
      track_alias: 1UL,
      group_id: 0UL,
      subgroup_id_mode: Zero,
      publisher_priority: None,
      end_of_group: false,
      first_object: true,
      has_properties: false,
    },
    decoder: @protocol.SubgroupDecoder::new({
      track_alias: 1UL,
      group_id: 0UL,
      subgroup_id_mode: Zero,
      publisher_priority: None,
      end_of_group: false,
      first_object: true,
      has_properties: false,
    }),
    last_object_id: None,
  })
  assert_true(!table.incoming_streams_for(RequestId(1UL)).is_empty())
  assert_eq(table.incoming_streams_for(RequestId(1UL)).length(), 1)
  table.release_incoming(stream)
  assert_true(table.incoming(stream) is None)
  assert_eq(counter.bytes, 0UL)
  table.ignore_stream(stream, RequestId(1UL), false)
  assert_true(table.is_ignored(stream))
  assert_true(table.remove_ignored(stream) is Some(_))
  assert_true(!table.is_ignored(stream))
}

///|
test "notice log stages, rolls back, and drains emitted notices" {
  let log = NoticeLog::new()
  log.push(Lifecycle(SessionEndedNotice(Local(0UL, b""))))
  assert_eq(log.length(), 1)
  let mark = log.length()
  log.push(Lifecycle(SessionEndedNotice(Peer(0UL))))
  assert_eq(log.length(), 2)
  log.rollback(mark)
  assert_eq(log.length(), 1)
  let emitted = log.take_since(0)
  assert_eq(emitted.length(), 1)
  assert_eq(log.length(), 0)
  assert_true(log.take_since(0).is_empty())
}

///|
fn internal_test_track_request() -> ClientRequest {
  {
    kind: Subscribing,
    properties: b"",
    track: { namespace_fields: [], name: b"t", },
    locally_initiated: true,
    track_alias: None,
    core: RequestCore::new(BufferCounter::new(), None),
    dynamic_groups: false,
    object_drain: {
      state: @lifecycle.ObjectDrainState::new(),
      pending_done: None,
      pending_done_expired: false,
      pending_done_timeout_ms: 0UL,
    },
    parameters: [],
    desired_parameters: [],
    forward: true,
    group_order: Ascending,
    object_timeout: 0UL,
    subgroup_timeout: 0UL,
    joining_location: None,
    pending_local_update: None,
    update_failed: false,
    fill_parameters: None,
    namespace_publisher: false,
  }
}

///|
test "request table owns joining-location and lookup invariants" {
  let table = RequestTable::new()
  assert_true(table.track_request(RequestId(1UL)) is None)
  assert_true(table.published_subscription(StreamId(4)) is None)
  assert_true(table.fetch_record(RequestId(1UL)) is None)
  assert_true(table.namespace_request(RequestId(1UL)) is None)
  assert_true(table.track_status_request(RequestId(1UL)) is None)
  let request = internal_test_track_request()
  request.mark_terminal()
  table.insert_track_request(RequestId(2UL), request)
  table.add_pending_joining_location(RequestId(2UL), StreamId(4))
  assert_eq(table.pending_joining_locations(RequestId(2UL)).length(), 1)
  table.add_pending_joining_location(RequestId(2UL), StreamId(4))
  assert_eq(table.pending_joining_locations(RequestId(2UL)).length(), 1)
  table.remove_pending_joining_location(RequestId(2UL), StreamId(4))
  assert_true(table.pending_joining_locations(RequestId(2UL)).is_empty())
  assert_eq(table.retained_record_count(), 1UL)
  assert_true(!table.has_active_work())
  table.clear()
}

///|
test "control state exposes transition methods" {
  let control = ControlState::new()
  assert_true(!control.start_requested())
  control.mark_start_requested()
  assert_true(control.start_requested())
  control.bind_outbound_stream(StreamId(4))
  assert_true(control.is_outbound_stream(StreamId(4)))
  assert_true(control.outbound_stream() == Some(StreamId(4)))
  control.bind_peer_stream(StreamId(6))
  assert_true(control.is_peer_stream(StreamId(6)))
  assert_true(!control.goaway_sent())
  control.mark_goaway_sent()
  assert_true(control.goaway_sent())
  assert_true(!control.goaway_received())
  assert_true(!control.peer_goaway_received())
  control.mark_goaway_received()
  assert_true(control.goaway_received())
  assert_true(control.peer_goaway_received())
  control.buffer_append(b"ab")
  assert_eq(control.buffer_length(), 2)
  assert_true(!control.buffer_is_empty())
  assert_eq(control.buffered_bytes(), 2)
  control.set_pending_frame_length(Some(4))
  assert_eq(control.pending_frame_length(), Some(4))
  control.buffer_clear()
  assert_true(control.buffer_is_empty())
  assert_eq(control.pending_frame_length(), None)
  control.set_pending_frame_length(Some(4))
  control.clear()
  assert_true(!control.start_requested())
  assert_eq(control.pending_frame_length(), None)
}
