///|
test "stream router owns route, tombstone, and peer-id invariants" {
  let router = StreamRouter::new()
  let first = StreamId(4)
  router.set_owner(first, TrackResponse(RequestId(2UL)))
  assert_true(router.owner(first) is Some(TrackResponse(RequestId(2UL))))
  router.map_peer_request(RequestId(2UL), first)
  assert_true(router.peer_request_stream(RequestId(2UL)) == Some(first))
  router.register_peer_update(RequestId(9UL), first)
  router.mark_request_goaway(first, { uri: b"", timeout_ms: 5UL, }, Some(50UL))
  assert_true(router.has_request_goaway(first))
  assert_true(router.is_closed_route(first) == false)
  router.mark_closed_route(first)
  assert_true(router.is_closed_route(first))
  assert_eq(router.evict_closed_routes(1UL).length(), 0)
  let second = StreamId(6)
  router.set_owner(second, TrackResponse(RequestId(3UL)))
  router.mark_closed_route(second)
  let evicted = router.evict_closed_routes(1UL)
  assert_eq(evicted.length(), 1)
  assert_true(evicted[0] == first)
  assert_true(router.owner(first) is None)
  assert_true(router.peer_request_stream(RequestId(2UL)) is None)
  assert_true(!router.has_request_goaway(first))
  assert_true(router.stream_kind(first) is Some(Discarded))
  assert_eq(router.metadata_entry_count(), 2UL)
  let third = StreamId(8)
  router.set_owner(third, TrackResponse(RequestId(4UL)))
  router.mark_closed_route(third)
  ignore(router.evict_closed_routes(1UL))
  assert_true(router.owner(second) is None)
  assert_true(router.stream_kind(first) is None)
  assert_eq(router.metadata_entry_count(), 2UL)
  router.release_peer_update(RequestId(9UL), 0UL)
  assert_true(router.peer_request_id_seen(RequestId(9UL)))
  router.clear()
  assert_true(router.owner(third) is None)
  assert_eq(router.metadata_entry_count(), 0UL)
}

///|
test "stream router releases buffers and classification through methods" {
  let router = StreamRouter::new()
  let counter = BufferCounter::new()
  let stream = StreamId(10)
  router.set_unclassified_buffer(stream, ByteQueue::tracked(counter))
  let inbound = ByteQueue::tracked(counter)
  inbound.append(b"\x01")
  router.set_inbound_buffer(stream, inbound)
  assert_true(router.has_unclassified_buffer(stream))
  assert_true(router.unclassified_buffer(stream) is Some(_))
  assert_true(router.inbound_buffer(stream) is Some(_))
  assert_eq(counter.bytes, 1UL)
  router.set_stream_kind(stream, Request)
  assert_true(router.stream_kind(stream) is Some(Request))
  router.release_unclassified_buffer(stream)
  assert_true(!router.has_unclassified_buffer(stream))
  router.release_inbound_buffer(stream)
  assert_true(router.inbound_buffer(stream) is None)
  assert_true(router.has_inbound_buffer(stream) == false)
  assert_eq(counter.bytes, 0UL)
  router.clear_discarded_stream(stream)
  assert_true(router.stream_kind(stream) is None)
}

///|
test "object stream registry owns token and deadline invariants" {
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
  let outgoing = OutgoingObjectStream::{
    subscription_stream: StreamId(4),
    header,
    token,
    previous_object_id: None,
    resolved_subgroup_id: None,
    finishing: false,
    abort_sent: false,
    pending_send_count: 0UL,
    delivery_deadline_ms: Some(100UL),
    partial_object: None,
  }
  registry.register_outgoing(StreamId(8), outgoing)
  assert_eq(registry.timed_outgoing_streams, 1)
  assert_true(registry.stream_for_token(token) == Some(StreamId(8)))
  assert_true(registry.outgoing(StreamId(8)) is Some(_))
  assert_true(registry.expire_outgoing_streams(99UL).is_empty())
  assert_eq(registry.expire_outgoing_streams(1000UL).length(), 1)
  registry.note_outgoing_deadline(outgoing, None)
  assert_eq(registry.timed_outgoing_streams, 0)
  ignore(registry.close_outgoing(StreamId(8)))
  assert_true(registry.stream_for_token(token) is None)
  assert_true(registry.has_active_work())
  registry.cancel_pending_for_subscription(StreamId(4), 7UL)
  assert_true(
    registry.pending(token).unwrap().cancelled_error_code == Some(7UL),
  )
  ignore(registry.remove_pending(token))
  ignore(registry.remove_pending(second_token))
  assert_true(!registry.has_active_work())
}

///|
test "object stream registry ignores and releases incoming streams" {
  let registry = ObjectStreamRegistry::new()
  let counter = BufferCounter::new()
  let stream = StreamId(12)
  let incoming = registry.incoming_or_init(stream, counter)
  incoming.buffer.append(b"ab")
  assert_true(registry.incoming(stream) is Some(_))
  assert_true(registry.has_incoming_for(RequestId(1UL)) == false)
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
  assert_true(registry.has_incoming_for(RequestId(1UL)))
  assert_eq(registry.incoming_streams_for(RequestId(1UL)).length(), 1)
  registry.release_incoming(stream)
  assert_true(registry.incoming(stream) is None)
  assert_eq(counter.bytes, 0UL)
  registry.ignore_stream(stream, RequestId(1UL), false)
  assert_true(registry.is_ignored(stream))
  assert_true(registry.remove_ignored(stream) is Some(_))
  assert_true(!registry.is_ignored(stream))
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
test "request table owns joining-location and lookup invariants" {
  let table = RequestTable::new()
  assert_true(table.track_request(RequestId(1UL)) is None)
  assert_true(table.published_subscription(StreamId(4)) is None)
  assert_true(table.fetch_record(RequestId(1UL)) is None)
  assert_true(table.namespace_request(RequestId(1UL)) is None)
  assert_true(table.track_status_request(RequestId(1UL)) is None)
  table.add_pending_joining_location(RequestId(2UL), StreamId(4))
  assert_true(
    table.track_requests.pending_joining_locations.get(RequestId(2UL))
    is Some(_),
  )
  table.add_pending_joining_location(RequestId(2UL), StreamId(4))
  assert_eq(
    table.track_requests.pending_joining_locations
    .get(RequestId(2UL))
    .unwrap()
    .length(),
    1,
  )
  table.remove_pending_joining_location(RequestId(2UL), StreamId(4))
  assert_true(
    table.track_requests.pending_joining_locations.get(RequestId(2UL)) is None,
  )
  assert_eq(table.retained_record_count(), 0UL)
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
  control.mark_goaway_sent(Some(100UL))
  assert_true(control.goaway_sent())
  assert_true(control.goaway_deadline() == Some(100UL))
  assert_true(!control.goaway_received())
  assert_true(!control.peer_goaway_received())
  control.mark_goaway_received()
  assert_true(control.goaway_received())
  assert_true(control.peer_goaway_received())
  control.buffer_append(b"ab")
  assert_eq(control.buffer_length(), 2)
  assert_true(!control.buffer_is_empty())
  assert_eq(control.buffered_bytes(), 2)
  control.buffer_clear()
  assert_true(control.buffer_is_empty())
  control.clear()
  assert_true(!control.start_requested())
}
