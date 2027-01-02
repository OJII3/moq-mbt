///|
fn schedule_test_item(
  kind~ : ScheduleItemKind = SubgroupFrameItem,
  subscriber_priority~ : Byte = 128,
  publisher_priority~ : Byte = 128,
  group_id~ : UInt64 = 0UL,
  subgroup_id~ : UInt64? = Some(0UL),
  object_id~ : UInt64 = 0UL,
  fill~ : Bool = false,
  fill_order_differs~ : Bool = false,
  order~ : @protocol.FetchGroupOrder = Ascending,
  seq~ : UInt64 = 0UL,
  order_seq~ : UInt64 = 0UL,
) -> ScheduleItem {
  {
    kind,
    link_id: 1L,
    target_id: 0L,
    request_id: None,
    source_connection_id: 0L,
    subscriber_priority,
    publisher_priority,
    group_id,
    subgroup_id,
    object_id,
    fill,
    fill_order_differs,
    order,
    frame: None,
    datagram: None,
    bytes: 0UL,
    expires_at_ms: None,
    seq,
    order_seq,
  }
}

///|
fn schedule_test_connection() -> RelayConnection {
  let harness = RelayHarness::new()
  harness.core.connections.get(harness.id).unwrap()
}

///|
fn schedule_test_link(id : Int64, forward : Bool) -> SubscriberLink {
  {
    id,
    connection_id: 1L,
    subscription_stream: StreamId(40),
    track_key: "track-a",
    track_alias: TrackAlias(1UL),
    kind: RegisteredSubscription,
    subscriber_priority: 128,
    publisher_priority: 128,
    group_order: Ascending,
    forward,
    subscription_parameters: [],
    scheduler: LinkScheduler::new(id),
    stopping: false,
    retry_on_timer: false,
    retry_delay_ms: 0UL,
    retry_due_ms: 0UL,
    active: true,
    done_sent: false,
    queued_datagram_bytes: 0UL,
    active_targets: {},
    fill_pending: 0,
    pending_done: None,
    drain_deadline_ms: None,
  }
}

///|
fn schedule_test_target(
  id : Int64,
  connection_id : Int64,
  link_id : Int64,
  stream : @session.StreamId?,
) -> OutgoingTarget {
  {
    id,
    connection_id,
    link_id,
    group_id: 0UL,
    subgroup_id: Some(0UL),
    publisher_priority: 128,
    token: None,
    stream,
    dead: false,
    retired: false,
    finish_requested: false,
    finish_sent: false,
    buffered_bytes: 0UL,
  }
}

///|
test "scheduler orders by subscriber then publisher priority" {
  let high_subscriber = schedule_test_item(subscriber_priority=1)
  let low_subscriber = schedule_test_item(subscriber_priority=2)
  assert_true(compare_schedule_items(high_subscriber, low_subscriber, true) < 0)
  assert_true(compare_schedule_items(low_subscriber, high_subscriber, true) > 0)
  let high_publisher = schedule_test_item(publisher_priority=10)
  let low_publisher = schedule_test_item(publisher_priority=20)
  assert_true(compare_schedule_items(high_publisher, low_publisher, true) < 0)
  let same_publisher_low_subscriber = schedule_test_item(
    subscriber_priority=2,
    publisher_priority=10,
  )
  assert_true(
    compare_schedule_items(high_subscriber, same_publisher_low_subscriber, true) <
    0,
  )
}

///|
test "scheduler honors ascending and descending group order" {
  let group_zero = schedule_test_item(group_id=0UL, order=Ascending)
  let group_one = schedule_test_item(group_id=1UL, order=Ascending)
  assert_true(compare_schedule_items(group_zero, group_one, true) < 0)
  let descending_zero = schedule_test_item(group_id=0UL, order=Descending)
  let descending_one = schedule_test_item(group_id=1UL, order=Descending)
  assert_true(compare_schedule_items(descending_one, descending_zero, true) < 0)
}

///|
test "scheduler yields to subscription delivery when fill group order differs" {
  let subscription = schedule_test_item(
    group_id=5UL,
    fill=false,
    order=Ascending,
  )
  let fill = schedule_test_item(group_id=1UL, fill=true, order=Descending)
  assert_true(compare_schedule_items(subscription, fill, true) < 0)
  assert_true(compare_schedule_items(fill, subscription, true) > 0)
}

///|
test "scheduler yields to subscription delivery for either differing fill order" {
  let subscription = schedule_test_item(
    group_id=5UL,
    fill=false,
    order=Descending,
    fill_order_differs=false,
  )
  let fill = schedule_test_item(
    group_id=1UL,
    fill=true,
    order=Ascending,
    fill_order_differs=true,
  )
  assert_true(compare_schedule_items(subscription, fill, true) < 0)
  assert_true(compare_schedule_items(fill, subscription, true) > 0)
}

///|
test "scheduler comparator is a strict weak order for mixed fill and order keys" {
  let items : Array[ScheduleItem] = []
  let orders : Array[@protocol.FetchGroupOrder] = [Ascending, Descending]
  let priorities : Array[Byte] = [1, 2]
  for fill in [false, true] {
    for order in orders {
      for differs in [false, true] {
        for group in [0UL, 1UL] {
          for subscriber in priorities {
            items.push(
              schedule_test_item(
                fill~,
                order~,
                fill_order_differs=differs,
                group_id=group,
                subscriber_priority=subscriber,
              ),
            )
          }
        }
      }
    }
  }
  for a in items {
    for b in items {
      let ab = compare_schedule_items(a, b, true)
      let ba = compare_schedule_items(b, a, true)
      let ab_sign = if ab < 0 { -1 } else if ab > 0 { 1 } else { 0 }
      let ba_sign = if ba < 0 { -1 } else if ba > 0 { 1 } else { 0 }
      assert_eq(ab_sign, -ba_sign)
      for c in items {
        let bc = compare_schedule_items(b, c, true)
        let ac = compare_schedule_items(a, c, true)
        if ab <= 0 && bc <= 0 {
          assert_true(ac <= 0)
        }
        if ab < 0 && bc < 0 {
          assert_true(ac < 0)
        }
        if ab == 0 {
          assert_eq(ac, bc)
        }
      }
    }
  }
}

///|
test "scheduler delivers fill before subscription in the same group" {
  let fill = schedule_test_item(
    group_id=0UL,
    object_id=5UL,
    fill=true,
    order=Ascending,
  )
  let subscription = schedule_test_item(
    group_id=0UL,
    object_id=0UL,
    fill=false,
    order=Ascending,
  )
  assert_true(compare_schedule_items(fill, subscription, true) < 0)
}

///|
test "scheduler orders datagrams before subgroups and lower IDs first" {
  let datagram = schedule_test_item(
    kind=DatagramItem,
    group_id=0UL,
    subgroup_id=None,
    object_id=5UL,
  )
  let subgroup = schedule_test_item(
    kind=SubgroupFrameItem,
    group_id=0UL,
    subgroup_id=Some(0UL),
    object_id=0UL,
  )
  assert_true(compare_schedule_items(datagram, subgroup, true) < 0)
  let subgroup_one = schedule_test_item(subgroup_id=Some(1UL), object_id=0UL)
  let subgroup_zero = schedule_test_item(subgroup_id=Some(0UL), object_id=9UL)
  assert_true(compare_schedule_items(subgroup_zero, subgroup_one, true) < 0)
  let object_zero = schedule_test_item(subgroup_id=Some(0UL), object_id=0UL)
  let object_one = schedule_test_item(subgroup_id=Some(0UL), object_id=1UL)
  assert_true(compare_schedule_items(object_zero, object_one, true) < 0)
}

///|
test "scheduler preserves FIFO order for equal keys and when priority is disabled" {
  let first = schedule_test_item(seq=0UL, subscriber_priority=2)
  let second = schedule_test_item(seq=1UL, subscriber_priority=1)
  assert_true(compare_schedule_items(first, second, true) > 0)
  assert_true(compare_schedule_items(first, second, false) < 0)
  let scheduler = LinkScheduler::new(1L)
  let conn = schedule_test_connection()
  scheduler.push(schedule_test_item(subscriber_priority=2), conn, true)
  scheduler.push(schedule_test_item(subscriber_priority=1), conn, true)
  assert_eq(scheduler.items[0].seq, 0UL)
  assert_eq(scheduler.items[1].seq, 1UL)
}

///|
test "scheduler uses global arrival order when priority scheduling is disabled" {
  let first = schedule_test_item(subscriber_priority=2, order_seq=1UL, seq=0UL)
  let second = schedule_test_item(subscriber_priority=1, order_seq=0UL, seq=1UL)
  assert_true(compare_schedule_items(second, first, false) < 0)
  assert_true(compare_schedule_items(second, first, true) < 0)
  assert_true(compare_schedule_items(first, second, false) > 0)
}

///|
test "scheduler update_priority rewrites queued priorities and preserves fill order" {
  let scheduler = LinkScheduler::new(1L)
  let conn = schedule_test_connection()
  scheduler.push(
    schedule_test_item(
      kind=FillEmissionItem,
      fill=true,
      order=Descending,
      group_id=1UL,
    ),
    conn,
    true,
  )
  scheduler.push(
    schedule_test_item(fill=false, order=Ascending, group_id=0UL),
    conn,
    true,
  )
  scheduler.update_priority(3, Descending)
  assert_eq(scheduler.items[0].subscriber_priority, 3)
  assert_eq(scheduler.items[1].subscriber_priority, 3)
  assert_eq(scheduler.items[0].order, Descending)
  assert_eq(scheduler.items[1].order, Descending)
  assert_false(scheduler.items[0].fill_order_differs)
  assert_false(scheduler.items[1].fill_order_differs)
  scheduler.update_priority(4, Ascending)
  assert_true(scheduler.items[0].fill_order_differs)
  assert_eq(scheduler.items[0].order, Descending)
  assert_eq(scheduler.items[1].order, Ascending)
  assert_false(scheduler.items[1].fill_order_differs)
}

///|
test "link scheduler removes target and fill request items" {
  let scheduler = LinkScheduler::new(1L)
  let conn = schedule_test_connection()
  scheduler.push({ ..schedule_test_item(), target_id: 7L, }, conn, true)
  scheduler.push(
    {
      ..schedule_test_item(kind=FillEmissionItem, fill=true),
      request_id: Some(RequestId(2UL)),
    },
    conn,
    true,
  )
  assert_true(scheduler.has_items_for_target(7L))
  scheduler.remove_target(7L)
  assert_false(scheduler.has_items_for_target(7L))
  assert_eq(scheduler.items.length(), 1)
  scheduler.remove_request(RequestId(2UL))
  assert_true(scheduler.items.is_empty())
}

///|
test "scheduler maintains cached best incrementally across push and remove" {
  let conn = schedule_test_connection()
  conn.links_by_id[1L] = schedule_test_link(1L, true)
  conn.targets[10L] = schedule_test_target(10L, conn.id, 1L, Some(StreamId(60)))
  let scheduler = LinkScheduler::new(1L)
  assert_true(scheduler.peek_best(conn, true) is None)
  assert_true(scheduler.best_valid)

  let low = { ..schedule_test_item(subscriber_priority=2), target_id: 10L, }
  scheduler.push(low, conn, true)
  assert_true(scheduler.best is Some((0, _)))
  assert_eq(scheduler.peek_best(conn, true).unwrap().0, 0)

  let high = { ..schedule_test_item(subscriber_priority=1), target_id: 10L, }
  scheduler.push(high, conn, true)
  assert_true(scheduler.best is Some((1, _)))
  assert_eq(scheduler.peek_best(conn, true).unwrap().0, 1)
  assert_true(scheduler.best_valid)

  let lower = { ..schedule_test_item(subscriber_priority=3), target_id: 10L, }
  scheduler.push(lower, conn, true)
  assert_true(scheduler.best is Some((1, _)))
  assert_true(scheduler.best_valid)

  let unready = { ..schedule_test_item(subscriber_priority=0), target_id: 99L, }
  scheduler.push(unready, conn, true)
  assert_true(scheduler.best is Some((1, _)))
  assert_true(scheduler.best_valid)

  let removed = scheduler.remove_at(0)
  assert_eq(removed.seq, 0UL)
  assert_true(scheduler.best is Some((0, _)))
  assert_eq(scheduler.peek_best(conn, true).unwrap().0, 0)

  ignore(scheduler.remove_at(1))
  assert_true(scheduler.best is Some((0, _)))

  ignore(scheduler.remove_at(0))
  assert_false(scheduler.best_valid)
  assert_true(scheduler.peek_best(conn, true) is None)
  assert_true(scheduler.best_valid)

  scheduler.push(low, conn, true)
  assert_true(scheduler.best is Some((1, _)))
  assert_eq(scheduler.peek_best(conn, true).unwrap().0, 1)
}

///|
test "scheduler incremental best honors external invalidation" {
  let conn = schedule_test_connection()
  conn.links_by_id[1L] = schedule_test_link(1L, true)
  conn.targets[10L] = schedule_test_target(10L, conn.id, 1L, Some(StreamId(60)))
  let scheduler = LinkScheduler::new(1L)
  scheduler.push(
    { ..schedule_test_item(subscriber_priority=2), target_id: 10L, },
    conn,
    true,
  )
  scheduler.push(
    { ..schedule_test_item(subscriber_priority=1), target_id: 10L, },
    conn,
    true,
  )
  assert_true(scheduler.peek_best(conn, true) is Some((1, _)))

  let link = conn.links_by_id.get(1L).unwrap()
  link.forward = false
  scheduler.invalidate()
  assert_true(scheduler.peek_best(conn, true) is None)
  link.forward = true
  scheduler.invalidate()
  assert_true(scheduler.peek_best(conn, true) is Some((1, _)))

  let target = conn.targets.get(10L).unwrap()
  target.finish_sent = true
  scheduler.invalidate()
  assert_true(scheduler.peek_best(conn, true) is None)
  target.finish_sent = false
  scheduler.invalidate()
  assert_true(scheduler.peek_best(conn, true) is Some((1, _)))
}
