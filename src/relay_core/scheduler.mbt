///|
priv enum ScheduleItemKind {
  SubgroupFrameItem
  DatagramItem
  FillEmissionItem
}

///|
priv struct ScheduleItem {
  kind : ScheduleItemKind
  link_id : Int64
  target_id : Int64
  request_id : @session.RequestId?
  source_connection_id : Int64
  subscriber_priority : Byte
  publisher_priority : Byte
  group_id : UInt64
  subgroup_id : UInt64?
  object_id : UInt64
  fill : Bool
  fill_order_differs : Bool
  order : @protocol.FetchGroupOrder
  frame : @protocol.SubgroupFrame?
  datagram : @protocol.ObjectDatagram?
  bytes : UInt64
  expires_at_ms : UInt64?
  seq : UInt64
  order_seq : UInt64
}

///|
priv struct LinkScheduler {
  link_id : Int64
  mut items : Array[ScheduleItem]
  mut next_seq : UInt64
  mut best : (Int32, ScheduleItem)?
  mut best_valid : Bool
}

///|
fn LinkScheduler::new(link_id : Int64) -> LinkScheduler {
  { link_id, items: [], next_seq: 0UL, best: None, best_valid: false, }
}

///|
fn LinkScheduler::invalidate(self : LinkScheduler) -> Unit {
  self.best = None
  self.best_valid = false
}

///|
fn LinkScheduler::push(
  self : LinkScheduler,
  item : ScheduleItem,
  conn : RelayConnection,
  priority_scheduling : Bool,
) -> Unit {
  let seq = self.next_seq
  self.next_seq = seq + 1UL
  let pushed = { ..item, link_id: self.link_id, seq, }
  let index = self.items.length()
  self.items.push(pushed)
  if !self.best_valid {
    return
  }
  if !schedule_item_ready(conn, pushed) {
    return
  }
  match self.best {
    None => self.best = Some((index, pushed))
    Some((_, current)) =>
      if compare_schedule_items(pushed, current, priority_scheduling) < 0 {
        self.best = Some((index, pushed))
      }
  }
}

///|
fn LinkScheduler::has_items_for_target(
  self : LinkScheduler,
  target_id : Int64,
) -> Bool {
  for item in self.items {
    if item.kind is SubgroupFrameItem && item.target_id == target_id {
      return true
    }
  }
  false
}

///|
fn LinkScheduler::remove_target(
  self : LinkScheduler,
  target_id : Int64,
) -> Unit {
  let kept : Array[ScheduleItem] = []
  for item in self.items {
    if !(item.kind is SubgroupFrameItem && item.target_id == target_id) {
      kept.push(item)
    }
  }
  self.items = kept
  self.invalidate()
}

///|
fn LinkScheduler::remove_request(
  self : LinkScheduler,
  request_id : @session.RequestId,
) -> Unit {
  let kept : Array[ScheduleItem] = []
  for item in self.items {
    let matches = match item.request_id {
      Some(id) => item.kind is FillEmissionItem && id == request_id
      None => false
    }
    if !matches {
      kept.push(item)
    }
  }
  self.items = kept
  self.invalidate()
}

///|
fn LinkScheduler::remove_datagrams(self : LinkScheduler) -> Unit {
  let kept : Array[ScheduleItem] = []
  for item in self.items {
    if !(item.kind is DatagramItem) {
      kept.push(item)
    }
  }
  self.items = kept
  self.invalidate()
}

///|
fn LinkScheduler::update_priority(
  self : LinkScheduler,
  subscriber_priority : Byte,
  group_order : @protocol.FetchGroupOrder,
) -> Unit {
  let updated : Array[ScheduleItem] = []
  for item in self.items {
    let is_fill = item.kind is FillEmissionItem || item.fill
    let order = if is_fill { item.order } else { group_order }
    updated.push({
      ..item,
      subscriber_priority,
      order,
      fill_order_differs: is_fill && order != group_order,
    })
  }
  self.items = updated
  self.invalidate()
}

///|
fn compare_schedule_u64(a : UInt64, b : UInt64) -> Int32 {
  if a < b {
    -1
  } else if a > b {
    1
  } else {
    0
  }
}

///|
fn compare_schedule_byte(a : Byte, b : Byte) -> Int32 {
  if a < b {
    -1
  } else if a > b {
    1
  } else {
    0
  }
}

///|
fn schedule_order_rank(order : @protocol.FetchGroupOrder) -> UInt64 {
  match order {
    Ascending => 0UL
    _ => 1UL
  }
}

///|
fn schedule_group_key(item : ScheduleItem) -> UInt64 {
  if item.order == Descending {
    0xffffffffffffffffUL - item.group_id
  } else {
    item.group_id
  }
}

///|
/// Draft 22 §5.1.2 ordering as a total key order: subscriber priority,
/// publisher priority, fill fetch with a differing group order yielding to
/// subscription delivery, group order direction and group ID, fill before
/// subscription, datagrams before subgroups, then subgroup ID, object ID,
/// arrival sequence, and link ID. Equal keys preserve FIFO order per link and
/// link ID order across links.
fn compare_schedule_items(
  a : ScheduleItem,
  b : ScheduleItem,
  priority_scheduling : Bool,
) -> Int32 {
  if !priority_scheduling {
    if a.order_seq != b.order_seq {
      return compare_schedule_u64(a.order_seq, b.order_seq)
    }
    if a.link_id != b.link_id {
      return if a.link_id < b.link_id { -1 } else { 1 }
    }
    return compare_schedule_u64(a.seq, b.seq)
  }
  let by_subscriber = compare_schedule_byte(
    a.subscriber_priority,
    b.subscriber_priority,
  )
  if by_subscriber != 0 {
    return by_subscriber
  }
  let by_publisher = compare_schedule_byte(
    a.publisher_priority,
    b.publisher_priority,
  )
  if by_publisher != 0 {
    return by_publisher
  }
  if a.fill_order_differs != b.fill_order_differs {
    return if a.fill_order_differs { 1 } else { -1 }
  }
  let by_order = compare_schedule_u64(
    schedule_order_rank(a.order),
    schedule_order_rank(b.order),
  )
  if by_order != 0 {
    return by_order
  }
  let by_group = compare_schedule_u64(
    schedule_group_key(a),
    schedule_group_key(b),
  )
  if by_group != 0 {
    return by_group
  }
  if a.fill != b.fill {
    return if a.fill { -1 } else { 1 }
  }
  let a_datagram = a.kind is DatagramItem
  let b_datagram = b.kind is DatagramItem
  if a_datagram != b_datagram {
    return if a_datagram { -1 } else { 1 }
  }
  match (a.subgroup_id, b.subgroup_id) {
    (Some(left), Some(right)) =>
      if left != right {
        return compare_schedule_u64(left, right)
      }
    (None, Some(_)) => return -1
    (Some(_), None) => return 1
    (None, None) => ()
  }
  let by_object = compare_schedule_u64(a.object_id, b.object_id)
  if by_object != 0 {
    return by_object
  }
  let by_seq = compare_schedule_u64(a.seq, b.seq)
  if by_seq != 0 {
    return by_seq
  }
  if a.link_id != b.link_id {
    return if a.link_id < b.link_id { -1 } else { 1 }
  }
  0
}

///|
fn schedule_item_ready(conn : RelayConnection, item : ScheduleItem) -> Bool {
  match item.kind {
    SubgroupFrameItem =>
      match conn.links_by_id.get(item.link_id) {
        Some(link) =>
          if !link.forward {
            false
          } else {
            match conn.targets.get(item.target_id) {
              Some(target) =>
                !target.retired &&
                !target.dead &&
                target.stream is Some(_) &&
                !target.finish_sent
              None => false
            }
          }
        None => false
      }
    DatagramItem =>
      match conn.links_by_id.get(item.link_id) {
        Some(link) => link.forward
        None => false
      }
    FillEmissionItem =>
      match item.request_id {
        Some(request_id) =>
          match conn.fetch_responses.get(request_id) {
            Some(job) => job.stream_open && job.next < job.emissions.length()
            None => false
          }
        None => false
      }
  }
}

///|
fn LinkScheduler::peek_best(
  self : LinkScheduler,
  conn : RelayConnection,
  priority_scheduling : Bool,
) -> (Int32, ScheduleItem)? {
  if self.best_valid {
    return self.best
  }
  let mut best_index = -1
  let mut best : ScheduleItem? = None
  for index = 0; index < self.items.length(); index = index + 1 {
    let item = self.items[index]
    if !schedule_item_ready(conn, item) {
      continue
    }
    match best {
      None => {
        best = Some(item)
        best_index = index
      }
      Some(current) =>
        if compare_schedule_items(item, current, priority_scheduling) < 0 {
          best = Some(item)
          best_index = index
        }
    }
  }
  let result = match best {
    Some(item) => Some((best_index, item))
    None => None
  }
  self.best = result
  self.best_valid = true
  result
}

///|
fn LinkScheduler::remove_at(
  self : LinkScheduler,
  index : Int32,
) -> ScheduleItem {
  let item = self.items.remove(index)
  if self.best_valid {
    match self.best {
      Some((best_index, best_item)) =>
        if best_index == index {
          self.best = None
          self.best_valid = false
        } else if index < best_index {
          self.best = Some((best_index - 1, best_item))
        }
      None => ()
    }
  }
  item
}

///|
fn RelayCore::push_schedule_item(
  self : RelayCore,
  conn : RelayConnection,
  link : SubscriberLink,
  item : ScheduleItem,
) -> Unit {
  let order_seq = self.next_schedule_seq
  self.next_schedule_seq = order_seq + 1UL
  link.scheduler.push(
    { ..item, order_seq, },
    conn,
    self.config.priority_scheduling,
  )
}
