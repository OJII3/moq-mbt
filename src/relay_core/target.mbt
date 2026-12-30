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
/// Resolve an outgoing target by its globally unique id across connections.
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
  let publisher = match conn.publishers.get(request_id) {
    Some(value) => value
    None => return
  }
  let hub = match self.tracks.get(publisher.track_key) {
    Some(value) => value
    None => return
  }
  let state = match conn.upstream_streams.get(upstream_stream) {
    Some(existing) => existing
    None => {
      let subgroup_id = match header.subgroup_id_mode {
        Zero => Some(0UL)
        Explicit(value) => Some(value)
        FirstObject =>
          Some(if frames.is_empty() { 0UL } else { frames[0].object_id })
        @protocol.SubgroupIdMode::.. => None
      }
      guard subgroup_id is Some(value) else { return }
      let subgroup_id = value
      let targets : Array[Int64] = []
      for link_id in sorted_int64_keys(hub.links) {
        guard hub.links.get(link_id) is Some(link) else { continue }
        if !link.active || link.done_sent || link.stopping {
          continue
        }
        match self.open_downstream_target(link, header) {
          Some(target) => targets.push(target.id)
          None => ()
        }
      }
      let created = UpstreamFanout::{ subgroup_id, targets, }
      conn.upstream_streams[upstream_stream] = created
      created
    }
  }
  let priority : Byte = match header.publisher_priority {
    Some(value) => value
    None => 128
  }
  for frame in frames {
    match frame.status {
      Normal => {
        let cached = CachedObject::{
          group_id: header.group_id,
          subgroup_id: state.subgroup_id,
          object_id: frame.object_id,
          publisher_priority: priority,
          properties: frame.properties,
          payload: frame.payload,
        }
        self.cache_put(hub, cached)
      }
      _ => ()
    }
  }
  for target_id in state.targets {
    match self.find_target(target_id) {
      Some(target) => {
        if target.retired || target.dead {
          continue
        }
        for frame in frames {
          if target.retired || target.dead {
            break
          }
          self.forward_frame_to_target(target, frame)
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
        token: Some(token),
        stream: None,
        dead: false,
        retired: false,
        finish_requested: false,
        finish_sent: false,
        buffered: [],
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
fn RelayCore::enqueue_target_frame(
  self : RelayCore,
  target : OutgoingTarget,
  frame : @protocol.SubgroupFrame,
  stream_open : Bool,
) -> Bool {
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
      return false
    }
    self.abort_downstream_target(target)
    return false
  }
  target.buffered.push(frame)
  target.buffered_bytes = target.buffered_bytes + bytes
  self.buffered_bytes = self.buffered_bytes + bytes
  self.add_connection_buffered_bytes(target.connection_id, bytes)
  true
}

///|
fn RelayCore::forward_frame_to_target(
  self : RelayCore,
  target : OutgoingTarget,
  frame : @protocol.SubgroupFrame,
) -> Unit {
  if target.retired || target.dead {
    return
  }
  match target.stream {
    Some(_) => {
      if target.finish_sent {
        return
      }
      guard self.connections.get(target.connection_id) is Some(conn) else {
        self.abort_downstream_target(target)
        return
      }
      if conn.closing || conn.failed() {
        return
      }
      if self.enqueue_target_frame(target, frame, true) {
        self.flush_target(target)
      }
    }
    None => ignore(self.enqueue_target_frame(target, frame, false))
  }
}

///|
fn RelayCore::flush_target(self : RelayCore, target : OutgoingTarget) -> Unit {
  if target.retired || target.dead {
    return
  }
  let stream = match target.stream {
    Some(value) => value
    None => return
  }
  guard self.connections.get(target.connection_id) is Some(conn) else {
    self.abort_downstream_target(target)
    return
  }
  if conn.closing || conn.failed() {
    return
  }
  while !target.buffered.is_empty() {
    if conn.operations.backpressured() {
      return
    }
    let frame = target.buffered.remove(0)
    let bytes = subgroup_frame_bytes(frame)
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
    match conn.operations.send_object(stream, frame) {
      Ok(_) => ()
      Err(Driver(_)) => {
        self.queue_cleanup(conn.id)
        self.abort_downstream_target(target)
        return
      }
      Err(Session(error)) => {
        self.record_session_error(conn.id, error)
        self.abort_downstream_target(target)
        return
      }
    }
  }
  if target.finish_requested && !target.finish_sent {
    self.finish_target_stream(target)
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
  if !target.buffered.is_empty() {
    return
  }
  match target.stream {
    None => ()
    Some(stream) =>
      if !target.finish_sent {
        target.finish_sent = true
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
