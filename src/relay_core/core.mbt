///|
fn relay_setup() -> @protocol.Setup {
  {
    options: [
      { kind: 6UL, value: Integer(64UL), },
      { kind: 7UL, value: Data(b"moq-mbt-relay/0.7.0"), },
    ],
  }
}

///|
/// Create the server-role session used by one relay connection.
pub fn relay_session() -> Result[@session.Session, @protocol.CodecError] {
  @session.Session::new(Server, Draft22, relay_setup())
}

///|
/// Create an empty Sans-I/O relay core.
pub fn RelayCore::new(config : RelayConfig) -> RelayCore {
  {
    config,
    closed: false,
    now_ms: 0UL,
    next_connection_id: 1L,
    next_link_id: 1L,
    next_target_id: 1L,
    next_upstream_fetch_id: 1L,
    next_track_seq: 0UL,
    connections: {},
    tracks: {},
    namespaces: {},
    upstream_fetches: {},
    pending_subscriptions: [],
    cleanup_queue: [],
    retry_deadline_ms: None,
  }
}

///|
/// Whether the relay core has been closed.
pub fn RelayCore::closed(self : RelayCore) -> Bool {
  self.closed
}

///|
/// Advance the core's single monotonic clock to `now_ms`, clamped against the
/// previously accepted time, and return the effective time. A closed core
/// keeps its time unchanged.
pub fn RelayCore::advance_time(self : RelayCore, now_ms : UInt64) -> UInt64 {
  if self.closed {
    return self.now_ms
  }
  self.now_ms = @moq_core.monotonic_clock_next(self.now_ms, now_ms)
  self.now_ms
}

///|
/// The core's current effective monotonic time in milliseconds.
pub fn RelayCore::current_time_ms(self : RelayCore) -> UInt64 {
  self.now_ms
}

///|
/// Register a connection port and return the relay-assigned connection ID.
/// If the core is already closed or the connection limit is reached, the port
/// is closed and `None` is returned. The core delivers its current time to the
/// port before storing it.
pub fn RelayCore::add_connection(
  self : RelayCore,
  port : RelayConnectionPort,
) -> Int64? {
  if self.closed ||
    self.connections.length().to_uint64() >= self.config.max_connections {
    (port.close)()
    return None
  }
  (port.set_time)(self.now_ms)
  let id = self.next_connection_id
  self.next_connection_id = id + 1L
  let operations = port.operations
  self.connections[id] = {
    id,
    port,
    operations,
    closing: false,
    started: false,
    registrations: {},
    publishers: {},
    namespace_publishers: {},
    subscribe_tracks: {},
    outgoing_publishes: {},
    links_by_stream: {},
    links_by_id: {},
    targets: {},
    targets_by_stream: {},
    targets_by_token: {},
    upstream_streams: {},
    fill_request_links: {},
    fill_stream_refs: {},
    upstream_fetch_jobs: {},
    downstream_fetch_jobs: {},
  }
  Some(id)
}

///|
/// Whether the connection exists, is not closing, and its driver has not
/// failed.
pub fn RelayCore::connection_active(self : RelayCore, id : Int64) -> Bool {
  match self.connections.get(id) {
    Some(conn) => !conn.closing && !conn.failed()
    None => false
  }
}

///|
/// Whether the connection is still registered in the relay core.
pub fn RelayCore::connection_exists(self : RelayCore, id : Int64) -> Bool {
  self.connections.contains(id)
}

///|
/// Notify the core that the transport or driver for `id` can no longer be
/// used. Cleanup runs during the next `cycle`.
pub fn RelayCore::transport_closed(self : RelayCore, id : Int64) -> Unit {
  self.queue_cleanup(id)
}

///|
/// Deliver the transport's datagram capability and start the server session.
/// A missing capability or a failed start schedules connection cleanup.
pub fn RelayCore::connected(
  self : RelayCore,
  id : Int64,
  capability : (Bool, Int32)?,
) -> Unit {
  match self.connections.get(id) {
    None => ()
    Some(conn) => {
      if conn.started || conn.closing || conn.failed() {
        return
      }
      conn.started = true
      (conn.port.set_time)(self.now_ms)
      match capability {
        None => {
          self.queue_cleanup(id)
          return
        }
        Some((enabled, max_length)) =>
          (conn.port.receive)(
            DatagramSendCapabilityChanged(enabled~, max_length~),
          )
      }
      match conn.operations.start() {
        Ok(_) => ()
        Err(_) => self.queue_cleanup(id)
      }
    }
  }
}

///|
/// Run one relay cycle using `now_ms` as the core's monotonic time. The
/// effective time is clamped and stored through `advance_time`. The transport
/// adapter must deliver accepted connections and raw transport events with
/// that effective time before calling this method. Closing connections whose
/// driver has not failed receive one final tick and drain queued notices
/// before cleanup.
pub fn RelayCore::cycle(self : RelayCore, now_ms : UInt64) -> Unit {
  if self.closed {
    return
  }
  ignore(self.advance_time(now_ms))
  self.tick_drivers()
  self.drain_driver_outputs()
  self.expire_pending_subscriptions()
  self.drain_driver_outputs()
  self.expire_upstream_fetches()
  self.drain_driver_outputs()
  self.expire_outgoing_publishes()
  self.drain_driver_outputs()
  self.retry_pending_done()
  self.drain_driver_outputs()
  self.try_release_registrations()
  self.drain_driver_outputs()
}

///|
/// Close every connection and release all relay state. Idempotent.
pub fn RelayCore::close(self : RelayCore) -> Unit {
  if self.closed {
    return
  }
  self.closed = true
  let ids = self.connection_ids()
  for id in ids {
    match self.connections.remove_and_get(id) {
      Some(conn) => {
        conn.closing = true
        (conn.port.close)()
      }
      None => ()
    }
  }
  self.tracks.clear()
  self.namespaces.clear()
  self.upstream_fetches.clear()
  self.pending_subscriptions = []
  self.cleanup_queue.clear()
  self.retry_deadline_ms = None
}

///|
fn RelayCore::connection_ids(self : RelayCore) -> Array[Int64] {
  let ids : Array[Int64] = []
  for (id, _) in self.connections {
    ids.push(id)
  }
  sorted_int64s(ids)
}

///|
fn RelayCore::queue_cleanup(self : RelayCore, id : Int64) -> Unit {
  match self.connections.get(id) {
    Some(conn) =>
      if !conn.closing {
        conn.closing = true
        self.cleanup_queue.push(id)
      }
    None => ()
  }
}

///|
fn RelayCore::tick_drivers(self : RelayCore) -> Unit {
  for id in self.connection_ids() {
    guard self.connections.get(id) is Some(conn) else { continue }
    if conn.failed() {
      continue
    }
    (conn.port.set_time)(self.now_ms)
    (conn.port.tick)()
    if conn.failed() {
      self.queue_cleanup(id)
    }
  }
}

///|
fn RelayCore::drain_driver_outputs(self : RelayCore) -> Unit {
  while true {
    let mut drained = false
    for id in self.connection_ids() {
      guard self.connections.get(id) is Some(conn) else { continue }
      if conn.failed() {
        self.queue_cleanup(id)
        continue
      }
      let opened = (conn.port.take_opened_streams)()
      if !opened.is_empty() {
        drained = true
        if !conn.closing {
          for pair in opened {
            if conn.failed() || !self.connections.contains(id) {
              break
            }
            if conn.closing {
              break
            }
            self.handle_opened_stream(conn, pair.0, pair.1)
          }
        }
      }
      let notices = (conn.port.take_notices)()
      if !notices.is_empty() {
        drained = true
        for notice in notices {
          if conn.failed() || !self.connections.contains(id) {
            break
          }
          self.handle_notice(conn, notice)
        }
      }
      if conn.failed() {
        self.queue_cleanup(id)
      }
    }
    if drained {
      // Handlers can enqueue more driver output for connections already
      // visited in this pass. Drain that output before cleaning up anything.
      continue
    }
    if self.cleanup_queue.is_empty() {
      break
    }
    self.process_cleanup_queue()
  }
}

///|
fn RelayCore::drain_opened_streams(
  self : RelayCore,
  conn : RelayConnection,
) -> Unit {
  let opened = (conn.port.take_opened_streams)()
  for pair in opened {
    if conn.closing || conn.failed() {
      break
    }
    self.handle_opened_stream(conn, pair.0, pair.1)
  }
}

///|
fn RelayCore::handle_opened_stream(
  self : RelayCore,
  conn : RelayConnection,
  purpose : @session.StreamPurpose,
  stream : @session.StreamId,
) -> Unit {
  match purpose {
    Object(token) =>
      match conn.targets_by_token.remove_and_get(token) {
        Some(target) =>
          if target.retired || target.dead {
            match conn.operations.abort_object_stream(stream, 0UL) {
              Ok(_) => ()
              Err(Driver(_)) => self.queue_cleanup(conn.id)
              Err(Session(_)) => ()
            }
          } else if target.stream is None {
            target.stream = Some(stream)
            target.token = None
            conn.targets_by_stream[stream] = target
            let buffered = target.buffered
            target.buffered = []
            target.buffered_bytes = 0UL
            for frame in buffered {
              self.forward_frame_to_target(target, frame)
            }
            if target.finish_requested && !target.finish_sent {
              self.finish_target_stream(target)
            }
          }
        None =>
          match conn.operations.abort_object_stream(stream, 0UL) {
            Ok(_) => ()
            Err(Driver(_)) => self.queue_cleanup(conn.id)
            Err(Session(_)) => ()
          }
      }
    FetchData(request_id) => {
      match conn.fill_request_links.get(request_id) {
        Some(link_id) =>
          conn.fill_stream_refs[stream] = { link_id, request_id, }
        None => ()
      }
      self.handle_downstream_fetch_stream_opened(conn, request_id)
    }
    Request(request_id) =>
      self.handle_outgoing_request_opened(conn, request_id, stream)
    _ => ()
  }
}

///|
fn RelayCore::process_cleanup_queue(self : RelayCore) -> Unit {
  while !self.cleanup_queue.is_empty() {
    let mut smallest = 0
    for index = 1; index < self.cleanup_queue.length(); index = index + 1 {
      if self.cleanup_queue[index] < self.cleanup_queue[smallest] {
        smallest = index
      }
    }
    let id = self.cleanup_queue.remove(smallest)
    self.cleanup_connection(id)
  }
}

///|
fn RelayCore::cleanup_connection(self : RelayCore, id : Int64) -> Unit {
  guard self.connections.remove_and_get(id) is Some(conn) else { return }
  conn.closing = true
  for request_id in sorted_request_id_keys(conn.namespace_publishers) {
    match conn.namespace_publishers.remove_and_get(request_id) {
      Some(key) => self.remove_namespace_publisher_ref(id, request_id, key)
      None => ()
    }
  }
  for target_id in sorted_int64_keys(conn.targets) {
    match conn.targets.get(target_id) {
      Some(target) => {
        target.dead = true
        target.retired = true
        target.buffered.clear()
        target.buffered_bytes = 0UL
        target.link.active_targets.remove(target.id)
      }
      None => ()
    }
  }
  conn.targets.clear()
  conn.targets_by_stream.clear()
  conn.targets_by_token.clear()
  for stream in sorted_stream_keys(conn.upstream_streams) {
    match conn.upstream_streams.remove_and_get(stream) {
      Some(state) =>
        for target in state.targets {
          if !target.retired {
            self.abort_downstream_target(target)
          }
        }
      None => ()
    }
  }
  self.fail_upstream_fetches_for_publisher(conn)
  self.release_downstream_fetches(conn)
  for key in sorted_string_keys(self.tracks) {
    guard self.tracks.get(key) is Some(track) else { continue }
    let kept_links : Array[SubscriberLink] = []
    let mut removed_link = false
    for link in track.links {
      if link.connection_id == id {
        link.active = false
        link.done_sent = true
        link.pending_done = None
        link.active_targets.clear()
        removed_link = true
      } else {
        kept_links.push(link)
      }
    }
    if removed_link {
      track.links = kept_links
    }
    let kept_publishers : Array[PublisherSource] = []
    let mut removed_publisher = false
    for source in track.publishers {
      if source.connection_id == id {
        removed_publisher = true
      } else {
        kept_publishers.push(source)
      }
    }
    if removed_publisher {
      let had_publishers = !track.publishers.is_empty()
      track.publishers = kept_publishers
      if had_publishers && track.publishers.is_empty() {
        self.end_track_links(track, 2UL, b"")
      }
    }
    self.maybe_remove_empty_track(key)
  }
  if !self.pending_subscriptions.is_empty() {
    let remaining : Array[PendingSubscription] = []
    for pending in self.pending_subscriptions {
      if pending.connection_id != id {
        remaining.push(pending)
      }
    }
    self.pending_subscriptions = remaining
  }
  conn.registrations.clear()
  conn.publishers.clear()
  conn.namespace_publishers.clear()
  conn.subscribe_tracks.clear()
  conn.outgoing_publishes.clear()
  conn.links_by_stream.clear()
  conn.links_by_id.clear()
  conn.fill_request_links.clear()
  conn.fill_stream_refs.clear()
  conn.upstream_fetch_jobs.clear()
  conn.downstream_fetch_jobs.clear()
  (conn.port.close)()
}

///|
fn RelayCore::retire_target(self : RelayCore, target : OutgoingTarget) -> Unit {
  if target.retired {
    return
  }
  target.retired = true
  target.dead = true
  target.buffered.clear()
  target.buffered_bytes = 0UL
  target.link.active_targets.remove(target.id)
  match self.connections.get(target.connection_id) {
    Some(conn) => {
      match target.stream {
        Some(stream) =>
          match conn.targets_by_stream.get(stream) {
            Some(existing) =>
              if existing.id == target.id {
                conn.targets_by_stream.remove(stream)
              }
            None => ()
          }
        None => ()
      }
      match target.token {
        Some(token) =>
          match conn.targets_by_token.get(token) {
            Some(existing) =>
              if existing.id == target.id {
                conn.targets_by_token.remove(token)
              }
            None => ()
          }
        None => ()
      }
      match conn.targets.get(target.id) {
        Some(existing) =>
          if existing.id == target.id {
            conn.targets.remove(target.id)
          }
        None => ()
      }
    }
    None => ()
  }
}

///|
fn RelayCore::abort_downstream_target(
  self : RelayCore,
  target : OutgoingTarget,
) -> Unit {
  if target.retired {
    return
  }
  match target.stream {
    Some(stream) =>
      match self.connections.get(target.connection_id) {
        Some(target_conn) =>
          if !target_conn.closing && !target_conn.failed() {
            match target_conn.operations.abort_object_stream(stream, 0UL) {
              Ok(_) => ()
              Err(Driver(_)) => self.queue_cleanup(target_conn.id)
              Err(Session(_)) => ()
            }
          }
        None => ()
      }
    None => ()
  }
  self.retire_target(target)
  if target.link.pending_done is Some(_) {
    self.try_complete_link(target.link)
  }
}

///|
fn min_deadline(current : UInt64?, candidate : UInt64?) -> UInt64? {
  match (current, candidate) {
    (None, value) => value
    (value, None) => value
    (Some(a), Some(b)) => Some(if a < b { a } else { b })
  }
}

///|
/// Wait deadline for a relayed upstream FETCH job or an outgoing PUBLISH.
/// `max_request_wait_ms = 0` disables the deadline.
fn RelayCore::request_wait_deadline(self : RelayCore) -> UInt64? {
  if self.config.max_request_wait_ms == 0UL {
    None
  } else {
    Some(@moq_core.deadline_after(self.now_ms, self.config.max_request_wait_ms))
  }
}

///|
/// Earliest absolute deadline across pending subscriptions, relayed upstream
/// FETCH jobs, outgoing publishes, retry work, and drivers. When cleanup is
/// queued or any connection is closing, the core asks to run again immediately
/// at the current time so cleanup and final driver drains are not delayed.
pub fn RelayCore::next_deadline_ms(self : RelayCore) -> UInt64? {
  if !self.cleanup_queue.is_empty() {
    return Some(self.now_ms)
  }
  for (_, conn) in self.connections {
    if conn.closing {
      return Some(self.now_ms)
    }
  }
  let mut result = self.retry_deadline_ms
  for pending in self.pending_subscriptions {
    result = min_deadline(result, Some(pending.deadline_ms))
  }
  for (_, job) in self.upstream_fetches {
    if !job.closed {
      result = min_deadline(result, job.deadline_ms)
    }
  }
  for (_, conn) in self.connections {
    for (_, state) in conn.outgoing_publishes {
      result = min_deadline(result, state.deadline_ms)
    }
  }
  for (_, conn) in self.connections {
    if !conn.closing {
      result = min_deadline(result, (conn.port.next_deadline_ms)())
    }
  }
  result
}

///|
fn RelayCore::handle_notice(
  self : RelayCore,
  conn : RelayConnection,
  notice : @session.SessionNotice,
) -> Unit {
  match notice {
    Control(control_notice) => self.handle_control_notice(conn, control_notice)
    Publish(publish_notice) => self.handle_publish_notice(conn, publish_notice)
    Subscribe(subscribe_notice) =>
      self.handle_subscribe_notice(conn, subscribe_notice)
    SubscribeTracks(subscribe_tracks_notice) =>
      self.handle_subscribe_tracks_notice(conn, subscribe_tracks_notice)
    Fetch(fetch_notice) => self.handle_fetch_notice(conn, fetch_notice)
    Namespace(namespace_notice) =>
      self.handle_namespace_notice(conn, namespace_notice)
    TrackStatus(track_status_notice) =>
      self.handle_track_status_notice(conn, track_status_notice)
    Object(object_notice) => self.handle_object_notice(conn, object_notice)
    Datagram(datagram_notice) =>
      self.handle_datagram_notice(conn, datagram_notice)
    Stream(stream_notice) => self.handle_stream_notice(conn, stream_notice)
    Lifecycle(lifecycle_notice) =>
      match lifecycle_notice {
        SessionEndedNotice(_) => self.queue_cleanup(conn.id)
        _ => ()
      }
  }
}
