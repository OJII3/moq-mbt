///|
fn RelayCore::handle_object_notice(
  self : RelayCore,
  conn : RelayConnection,
  notice : @session.ObjectNotice,
) -> Unit {
  match notice {
    ObjectReceivedNotice(request_id, upstream_stream, track, header, frames) =>
      self.handle_object_received(
        conn, request_id, upstream_stream, track, header, frames,
      )
    ObjectStreamFinishedNotice(_request_id, upstream_stream) =>
      self.handle_object_stream_finished(conn, upstream_stream)
    ObjectStreamResetNotice(_request_id, upstream_stream) =>
      self.handle_object_stream_reset(conn, upstream_stream)
    _ => ()
  }
}

///|
fn RelayCore::find_target(
  self : RelayCore,
  target_id : Int64,
) -> OutgoingTarget? {
  for (_, conn) in self.connections {
    match conn.targets.get(target_id) {
      Some(target) => return Some(target)
      None => ()
    }
  }
  None
}

///|
fn RelayCore::handle_object_received(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
  upstream_stream : @session.StreamId,
  _track : @protocol.TrackName,
  header : @protocol.SubgroupHeader,
  frames : Array[@protocol.SubgroupFrame],
) -> Unit {
  let source = match publisher_source_for_request(conn, request_id) {
    Some(value) => value
    None => return
  }
  let hub = match self.tracks.get(source.track_key) {
    Some(value) => value
    None => return
  }
  let priority : Byte = match header.publisher_priority {
    Some(value) => value
    None =>
      @protocol.default_publisher_priority(hub.properties).unwrap_or(
        @protocol.default_priority,
      )
  }
  let subgroup_id = match header.subgroup_id_mode {
    Zero => Some(0UL)
    Explicit(value) => Some(value)
    FirstObject =>
      Some(if frames.is_empty() { 0UL } else { frames[0].object_id })
    @protocol.SubgroupIdMode::.. => None
  }
  guard subgroup_id is Some(subgroup_id) else { return }
  let now = self.now_ms
  let duration = source.cache_duration_ms
  let forward_frames : Array[@protocol.SubgroupFrame] = []
  let frame_expiries : Array[UInt64?] = []
  for frame in frames {
    match frame.status {
      Normal => {
        let expires_at = match duration {
          Some(ms) => Some(@primitives.deadline_after(now, ms))
          None => None
        }
        let cached = CachedObject::{
          group_id: header.group_id,
          subgroup_id: Some(subgroup_id),
          object_id: frame.object_id,
          publisher_priority: priority,
          properties: frame.properties,
          payload: frame.payload,
          expires_at_ms: None,
          datagram: false,
        }
        match self.cache_put(hub, cached, duration) {
          Malformed => {
            self.handle_malformed_track_source(
              conn,
              request_id,
              source.track_key,
            )
            return
          }
          Stored | Rejected => ()
        }
        let expired = match expires_at {
          Some(deadline) => deadline <= now
          None => false
        }
        if !expired {
          forward_frames.push(frame)
          frame_expiries.push(expires_at)
        }
      }
      _ => {
        self.note_received_object_location(
          hub,
          header.group_id,
          frame.object_id,
        )
        forward_frames.push(frame)
        frame_expiries.push(None)
      }
    }
  }
  if forward_frames.is_empty() {
    return
  }
  let state = match conn.upstream_streams.get(upstream_stream) {
    Some(existing) => existing
    None => {
      let targets : Array[Int64] = []
      for link_id in sorted_int64_keys(hub.links) {
        guard hub.links.get(link_id) is Some(link) else { continue }
        if !link.active || link.done_sent || link.stopping || !link.forward {
          continue
        }
        match self.open_downstream_target(link, header, subgroup_id, priority) {
          Some(target) => targets.push(target.id)
          None => ()
        }
      }
      let created = UpstreamFanout::{ targets, }
      conn.upstream_streams[upstream_stream] = created
      created
    }
  }
  for target_id in state.targets {
    match self.find_target(target_id) {
      Some(target) => {
        if target.retired || target.dead {
          continue
        }
        for index = 0; index < forward_frames.length(); index = index + 1 {
          if target.retired || target.dead {
            break
          }
          self.forward_frame_to_target(
            target,
            forward_frames[index],
            frame_expiries[index],
          )
        }
      }
      None => ()
    }
  }
}

///|
fn RelayCore::open_downstream_target(
  self : RelayCore,
  link : SubscriberLink,
  header : @protocol.SubgroupHeader,
  subgroup_id : UInt64,
  publisher_priority : Byte,
) -> OutgoingTarget? {
  guard self.connections.get(link.connection_id) is Some(conn) else {
    return None
  }
  if conn.closing || conn.failed() {
    return None
  }
  if link.stopping {
    return None
  }
  let rewritten = @protocol.SubgroupHeader::{
    track_alias: link.track_alias.to_uint64(),
    group_id: header.group_id,
    subgroup_id_mode: header.subgroup_id_mode,
    publisher_priority: header.publisher_priority,
    end_of_group: header.end_of_group,
    first_object: header.first_object,
    has_properties: header.has_properties,
  }
  match
    conn.operations.open_object_stream(link.subscription_stream, rewritten) {
    Ok(token) => {
      let target_id = self.next_target_id
      self.next_target_id = target_id + 1L
      let target = OutgoingTarget::{
        id: target_id,
        connection_id: conn.id,
        link_id: link.id,
        group_id: header.group_id,
        subgroup_id: Some(subgroup_id),
        publisher_priority,
        token: Some(token),
        stream: None,
        dead: false,
        retired: false,
        finish_requested: false,
        finish_sent: false,
        buffered_bytes: 0UL,
      }
      conn.targets[target_id] = target
      conn.targets_by_token[token] = target
      link.active_targets[target_id] = true
      self.drain_opened_streams(conn)
      Some(target)
    }
    Err(Driver(_)) => {
      self.queue_cleanup(conn.id)
      None
    }
    Err(Session(error)) => {
      self.record_session_error(conn.id, error)
      None
    }
  }
}

///|
fn RelayCore::forward_frame_to_target(
  self : RelayCore,
  target : OutgoingTarget,
  frame : @protocol.SubgroupFrame,
  expires_at_ms : UInt64?,
) -> Unit {
  if target.retired || target.dead {
    return
  }
  guard self.connections.get(target.connection_id) is Some(conn) else {
    self.abort_downstream_target(target)
    return
  }
  let link = match conn.links_by_id.get(target.link_id) {
    Some(link) => link
    None => return
  }
  if !link.forward {
    return
  }
  let stream_open = target.stream is Some(_)
  if stream_open {
    if target.finish_sent {
      return
    }
    if conn.closing || conn.failed() {
      return
    }
  }
  let bytes = subgroup_frame_bytes(frame)
  let per_destination = if stream_open {
    self.config.max_link_queued_bytes
  } else {
    self.config.max_buffered_bytes_per_destination
  }
  let connection_bytes = self.connection_buffered_bytes(target.connection_id)
  let exceeded = buffer_would_exceed(
      target.buffered_bytes,
      bytes,
      per_destination,
    ) ||
    buffer_would_exceed(
      connection_bytes,
      bytes,
      self.config.max_buffered_bytes_per_connection,
    ) ||
    buffer_would_exceed(
      self.buffered_bytes,
      bytes,
      self.config.max_buffered_bytes_total,
    )
  if exceeded {
    self.link_overflows = self.link_overflows + 1UL
    if stream_open && self.config.link_overflow_policy == DropFrames {
      self.dropped_frames = self.dropped_frames + 1UL
      return
    }
    self.abort_downstream_target(target)
    return
  }
  target.buffered_bytes = target.buffered_bytes + bytes
  self.buffered_bytes = self.buffered_bytes + bytes
  self.add_connection_buffered_bytes(target.connection_id, bytes)
  self.push_schedule_item(link, {
    kind: SubgroupFrameItem,
    link_id: link.id,
    target_id: target.id,
    request_id: None,
    source_connection_id: conn.id,
    subscriber_priority: link.subscriber_priority,
    publisher_priority: target.publisher_priority,
    group_id: target.group_id,
    subgroup_id: target.subgroup_id,
    object_id: frame.object_id,
    fill: false,
    fill_order_differs: false,
    order: link.group_order,
    frame: Some(frame),
    datagram: None,
    bytes,
    expires_at_ms,
    seq: 0UL,
    order_seq: 0UL,
  })
  if stream_open {
    self.flush_connection_links(conn)
  }
}

///|
fn RelayCore::flush_connection_links(
  self : RelayCore,
  conn : RelayConnection,
) -> Unit {
  if conn.closing || conn.failed() {
    return
  }
  let link_ids = sorted_int64_keys(conn.links_by_id)
  let priority_scheduling = self.config.priority_scheduling
  while !conn.operations.backpressured() {
    if conn.closing || conn.failed() {
      return
    }
    let mut best_link_id : Int64? = None
    let mut best_index = -1
    let mut best_item : ScheduleItem? = None
    for link_id in link_ids {
      guard conn.links_by_id.get(link_id) is Some(link) else { continue }
      match link.scheduler.peek_best(conn, priority_scheduling) {
        Some((index, item)) =>
          match best_item {
            None => {
              best_item = Some(item)
              best_link_id = Some(link_id)
              best_index = index
            }
            Some(current) =>
              if compare_schedule_items(item, current, priority_scheduling) < 0 {
                best_item = Some(item)
                best_link_id = Some(link_id)
                best_index = index
              }
          }
        None => ()
      }
    }
    if best_link_id is None || best_item is None {
      break
    }
    let link_id = best_link_id.unwrap()
    let item = best_item.unwrap()
    guard conn.links_by_id.get(link_id) is Some(link) else { break }
    ignore(link.scheduler.remove_at(best_index))
    match item.kind {
      SubgroupFrameItem => self.send_scheduled_subgroup_frame(conn, item)
      DatagramItem => self.send_scheduled_datagram(conn, link, item)
      FillEmissionItem => self.send_scheduled_fill_emission(conn, link, item)
    }
  }
  self.finish_drained_targets(conn)
}

///|
fn RelayCore::send_scheduled_subgroup_frame(
  self : RelayCore,
  conn : RelayConnection,
  item : ScheduleItem,
) -> Unit {
  let target = match conn.targets.get(item.target_id) {
    Some(target) => target
    None => return
  }
  if target.retired || target.dead || target.finish_sent {
    return
  }
  let stream = match target.stream {
    Some(stream) => stream
    None => return
  }
  let frame = match item.frame {
    Some(frame) => frame
    None => return
  }
  let bytes = item.bytes
  target.buffered_bytes = if bytes >= target.buffered_bytes {
    0UL
  } else {
    target.buffered_bytes - bytes
  }
  self.buffered_bytes = if bytes >= self.buffered_bytes {
    0UL
  } else {
    self.buffered_bytes - bytes
  }
  self.subtract_connection_buffered_bytes(target.connection_id, bytes)
  let forward = match conn.links_by_id.get(item.link_id) {
    Some(link) => link.forward
    None => false
  }
  if !forward {
    return
  }
  match item.expires_at_ms {
    Some(deadline) =>
      if deadline <= self.now_ms {
        self.abort_downstream_target_with_code(
          target, @protocol.stream_reset_cancelled,
        )
        return
      }
    None => ()
  }
  match conn.operations.send_object(stream, frame) {
    Ok(_) => ()
    Err(Driver(_)) => {
      self.queue_cleanup(conn.id)
      self.abort_downstream_target(target)
    }
    Err(Session(error)) => {
      self.record_session_error(conn.id, error)
      self.abort_downstream_target(target)
    }
  }
}

///|
fn RelayCore::send_scheduled_datagram(
  self : RelayCore,
  conn : RelayConnection,
  link : SubscriberLink,
  item : ScheduleItem,
) -> Unit {
  let datagram = match item.datagram {
    Some(datagram) => datagram
    None => return
  }
  let bytes = item.bytes
  link.queued_datagram_bytes = if bytes >= link.queued_datagram_bytes {
    0UL
  } else {
    link.queued_datagram_bytes - bytes
  }
  self.subtract_buffered_bytes(bytes)
  self.subtract_connection_buffered_bytes(link.connection_id, bytes)
  if !link.forward {
    return
  }
  match item.expires_at_ms {
    Some(deadline) => if deadline <= self.now_ms { return }
    None => ()
  }
  match
    conn.operations.send_object_datagram(link.subscription_stream, datagram) {
    Ok(_) => ()
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(error)) =>
      self.record_dropped_datagram(item.source_connection_id, conn.id, error)
  }
}

///|
fn RelayCore::send_scheduled_fill_emission(
  self : RelayCore,
  conn : RelayConnection,
  link : SubscriberLink,
  item : ScheduleItem,
) -> Unit {
  let request_id = match item.request_id {
    Some(request_id) => request_id
    None => return
  }
  match self.send_next_fetch_emission(conn, request_id) {
    SentMore => self.push_next_fill_emission_item(conn, link, request_id)
    SentLast => self.complete_fill_fetch_response(conn, request_id)
    Idle => ()
    Failed => ()
  }
}

///|
fn RelayCore::finish_drained_targets(
  self : RelayCore,
  conn : RelayConnection,
) -> Unit {
  for link_id in sorted_int64_keys(conn.links_by_id) {
    guard conn.links_by_id.get(link_id) is Some(link) else { continue }
    for target_id in sorted_int64_keys(link.active_targets) {
      match conn.targets.get(target_id) {
        Some(target) =>
          if !target.retired &&
            !target.dead &&
            target.finish_requested &&
            !target.finish_sent &&
            !link.scheduler.has_items_for_target(target.id) {
            self.finish_target_stream(target)
          }
        None => ()
      }
    }
  }
}

///|
fn RelayCore::finish_target_stream(
  self : RelayCore,
  target : OutgoingTarget,
) -> Unit {
  if target.retired || target.dead {
    return
  }
  target.finish_requested = true
  let has_items = match self.connections.get(target.connection_id) {
    Some(conn) =>
      match conn.links_by_id.get(target.link_id) {
        Some(link) => link.scheduler.has_items_for_target(target.id)
        None => false
      }
    None => false
  }
  if has_items {
    return
  }
  match target.stream {
    None => ()
    Some(stream) =>
      if !target.finish_sent {
        target.finish_sent = true
        match self.connections.get(target.connection_id) {
          Some(conn) =>
            match conn.links_by_id.get(target.link_id) {
              Some(link) => link.scheduler.invalidate()
              None => ()
            }
          None => ()
        }
        match self.connections.get(target.connection_id) {
          Some(conn) =>
            if !conn.closing && !conn.failed() {
              match conn.operations.finish_object_stream(stream) {
                Ok(_) => ()
                Err(Driver(_)) => {
                  self.queue_cleanup(conn.id)
                  self.abort_downstream_target(target)
                }
                Err(Session(error)) => {
                  self.record_session_error(conn.id, error)
                  self.abort_downstream_target(target)
                }
              }
            }
          None => self.abort_downstream_target(target)
        }
      }
  }
}

///|
fn RelayCore::handle_object_stream_finished(
  self : RelayCore,
  conn : RelayConnection,
  upstream_stream : @session.StreamId,
) -> Unit {
  let state = match conn.upstream_streams.remove_and_get(upstream_stream) {
    Some(value) => value
    None => return
  }
  for target_id in state.targets {
    match self.find_target(target_id) {
      Some(target) =>
        if !target.retired && !target.dead {
          target.finish_requested = true
          self.finish_target_stream(target)
        }
      None => ()
    }
  }
}

///|
fn RelayCore::handle_object_stream_reset(
  self : RelayCore,
  conn : RelayConnection,
  upstream_stream : @session.StreamId,
) -> Unit {
  let state = match conn.upstream_streams.remove_and_get(upstream_stream) {
    Some(value) => value
    None => return
  }
  for target_id in state.targets {
    match self.find_target(target_id) {
      Some(target) =>
        if !target.retired {
          self.abort_downstream_target(target)
        }
      None => ()
    }
  }
}
