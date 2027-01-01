///|
fn aggregate_test_track_request(kind : ClientRequestKind) -> ClientRequest {
  {
    kind,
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
fn aggregate_test_published_subscription(
  request_id : RequestId,
  publisher_request_id : RequestId,
) -> PublishedSubscription {
  {
    opened_stream_count: 0UL,
    open_stream_count: 0UL,
    parameters: [],
    pending_updates: [],
    pending_failure: None,
    resolved_filter: None,
    resolved_range_filters: None,
    request_id,
    publisher_request_id,
    core: RequestCore::new(BufferCounter::new(), None),
    joining_location: None,
    forward: true,
    object_timeout: 0UL,
    subgroup_timeout: 0UL,
  }
}

///|
test "request records share one aggregate keyed by RequestKey" {
  let table = RequestTable::new()
  let request = aggregate_test_track_request(Publishing)
  table.insert_track_request(RequestId(0UL), request)
  let fetch = new_client_fetch(
    RequestId(4UL),
    { namespace_fields: [], name: b"t", },
    { group: 0UL, object: 0UL, },
    { group: 1UL, object: 0UL, },
    true,
    None,
    [],
    BufferCounter::new(),
  )
  fetch.fill = true
  fetch.fill_owner = Some(RequestId(0UL))
  table.insert_fetch(RequestId(4UL), fetch)
  table.insert_published_subscription(
    StreamId(20),
    aggregate_test_published_subscription(RequestId(0UL), RequestId(0UL)),
  )
  assert_eq(table.retained_record_count(), 3UL)
  assert_eq(table.record_count_in_family(TrackRequestFamily), 1UL)
  assert_eq(table.record_count_in_family(FetchFamily), 1UL)
  assert_eq(table.record_count_in_family(PublishedSubscriptionFamily), 1UL)
  let owner = table.record(TrackRequestRecord(RequestId(0UL))).unwrap()
  assert_eq(owner.child_fetches, [RequestId(4UL)])
  assert_eq(owner.subscription_streams, [StreamId(20)])
  assert_true(owner.has_owned_links())
  assert_true(table.core(FetchRecord(RequestId(4UL))) is Some(_))
  ignore(table.remove_record(FetchRecord(RequestId(4UL)), 16UL))
  assert_true(owner.child_fetches.is_empty())
  assert_eq(table.record_count_in_family(FetchFamily), 0UL)
  ignore(table.remove_record(PublishedSubscriptionRecord(StreamId(20)), 16UL))
  assert_true(owner.subscription_streams.is_empty())
  assert_true(!owner.has_owned_links())
}

///|
test "record removal owns alias, location, joining, and child cleanup" {
  let table = RequestTable::new()
  let request = aggregate_test_track_request(Publishing)
  request.mark_terminal()
  table.insert_track_request(RequestId(2UL), request)
  table.register_track_alias(RequestId(2UL), TrackAlias(7UL))
  assert_eq(request.track_alias, Some(TrackAlias(7UL)))
  assert_eq(table.track_alias_request(TrackAlias(7UL)), Some(RequestId(2UL)))
  table.set_largest_published_location(RequestId(2UL), (3UL, 4UL))
  assert_eq(table.largest_published_location(RequestId(2UL)), Some((3UL, 4UL)))
  table.add_pending_joining_location(RequestId(2UL), StreamId(5))
  assert_eq(table.pending_joining_locations(RequestId(2UL)), [StreamId(5)])
  table.link_child_stream(TrackRequestRecord(RequestId(2UL)), StreamId(6))
  table.link_pending_object_token(
    [TrackRequestRecord(RequestId(2UL))],
    ObjectStreamToken(0UL),
  )
  assert_true(
    table.record(TrackRequestRecord(RequestId(2UL))).unwrap().has_owned_links(),
  )
  ignore(table.remove_record(TrackRequestRecord(RequestId(2UL)), 16UL))
  assert_true(table.track_alias_request(TrackAlias(7UL)) is None)
  assert_true(table.largest_published_location(RequestId(2UL)) is None)
  assert_true(table.record(TrackRequestRecord(RequestId(2UL))) is None)
  assert_true(table.records.is_empty())
  assert_true(table.records_by_request_id.is_empty())
}

///|
fn aggregate_test_inbound_subscription(
  request_id : RequestId,
  stream : StreamId,
  track : @protocol.TrackName,
) -> InboundSubscription {
  {
    request_id,
    track,
    publisher_request_id: None,
    parameters: [],
    core: RequestCore::new(BufferCounter::new(), Some(stream)),
    group_order: Ascending,
  }
}

///|
test "pending inbound subscriptions link only to accepted active publishers" {
  let table = RequestTable::new()
  let track = @protocol.TrackName::{ namespace_fields: [], name: b"t", }
  let pending_publisher = aggregate_test_track_request(Publishing)
  table.insert_track_request(RequestId(2UL), pending_publisher)
  table.insert_inbound_subscription(
    StreamId(40),
    aggregate_test_inbound_subscription(RequestId(1UL), StreamId(40), track),
  )
  let pending_record = table.record(TrackRequestRecord(RequestId(2UL))).unwrap()
  assert_true(pending_record.subscription_streams.is_empty())
  let terminal_publisher = aggregate_test_track_request(Publishing)
  terminal_publisher.mark_terminal()
  table.insert_track_request(RequestId(4UL), terminal_publisher)
  let terminal_record = table
    .record(TrackRequestRecord(RequestId(4UL)))
    .unwrap()
  assert_true(terminal_record.subscription_streams.is_empty())
  let accepted_publisher = aggregate_test_track_request(Publishing)
  accepted_publisher.mark_accepted()
  table.insert_track_request(RequestId(6UL), accepted_publisher)
  let accepted_record = table
    .record(TrackRequestRecord(RequestId(6UL)))
    .unwrap()
  assert_eq(accepted_record.subscription_streams, [StreamId(40)])
  let later_pending_publisher = aggregate_test_track_request(Publishing)
  table.insert_track_request(RequestId(8UL), later_pending_publisher)
  let later_pending_record = table
    .record(TrackRequestRecord(RequestId(8UL)))
    .unwrap()
  assert_true(later_pending_record.subscription_streams.is_empty())
  let inbound = table.inbound_subscription(StreamId(40)).unwrap()
  inbound.publisher_request_id = Some(RequestId(6UL))
  inbound.core.mark_accepted()
  let later_accepted_publisher = aggregate_test_track_request(Publishing)
  later_accepted_publisher.mark_accepted()
  table.insert_track_request(RequestId(10UL), later_accepted_publisher)
  let later_accepted_record = table
    .record(TrackRequestRecord(RequestId(10UL)))
    .unwrap()
  assert_true(later_accepted_record.subscription_streams.is_empty())
  table.insert_inbound_subscription(
    StreamId(42),
    aggregate_test_inbound_subscription(RequestId(3UL), StreamId(42), track),
  )
  assert_true(pending_record.subscription_streams.is_empty())
  assert_true(terminal_record.subscription_streams.is_empty())
  assert_true(later_pending_record.subscription_streams.is_empty())
  assert_eq(accepted_record.subscription_streams, [StreamId(40), StreamId(42)])
  assert_eq(later_accepted_record.subscription_streams, [StreamId(42)])
  table.relink_inbound_subscription(StreamId(42), Some(RequestId(10UL)))
  assert_eq(accepted_record.subscription_streams, [StreamId(40)])
  assert_eq(later_accepted_record.subscription_streams, [StreamId(42)])
}

///|
test "fill fetch ownership is derived from the owner record" {
  let session = client_session_ready()
  let track = client_track(b"archive")
  let fill = @protocol.FillParameters([LocationFilter(AbsoluteStart(0UL, 0UL))])
  let (request_id, _) = session
    .subscribe_track(track, parameters=[fill])
    .unwrap()
  let owner = session.requests.record(TrackRequestRecord(request_id)).unwrap()
  assert_eq(owner.child_fetches, [request_id])
  assert_true(session.requests.record(FetchRecord(request_id)) is Some(_))
  ignore(session.requests.remove_record(FetchRecord(request_id), 16UL))
  assert_true(owner.child_fetches.is_empty())
}
