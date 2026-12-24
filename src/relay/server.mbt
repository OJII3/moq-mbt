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
/// Start a native Draft 22 MoQ relay listener.
pub fn RelayServer::listen(
  cert_path : String,
  key_path : String,
  bind_host : String,
  port : Int32,
  config~ : RelayConfig = RelayConfig::default(),
) -> RelayServer raise @transport.TransportError {
  let listener = @transport.Server::listen(cert_path, key_path, bind_host, port)
  {
    listener,
    config,
    closed: false,
    next_connection_id: 1L,
    next_link_id: 1L,
    next_target_id: 1L,
    next_upstream_fetch_id: 1L,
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
/// Return the actual local UDP port bound by the relay listener.
pub fn RelayServer::port(
  self : RelayServer,
) -> Int32 raise @transport.TransportError {
  self.listener.port()
}

///|
/// Drive one relay cycle. `timeout_ms >= 0` caps the wait for new activity;
/// `timeout_ms < 0` waits until server activity or the next relay deadline.
pub fn RelayServer::poll(
  self : RelayServer,
  timeout_ms : Int32,
) -> Unit raise @transport.TransportError {
  if self.closed {
    return
  }
  let activity = self.listener.activity()
  self.cycle()
  if self.closed || timeout_ms == 0 {
    return
  }
  let now = now_ms()
  let mut wait_ms : Int32 = if timeout_ms < 0 { -1 } else { timeout_ms }
  match self.next_deadline_ms() {
    Some(deadline) => {
      let delta = if deadline <= now { 0UL } else { deadline - now }
      let capped = if delta > 2147483647UL {
        2147483647
      } else {
        delta.to_int()
      }
      if wait_ms < 0 || capped < wait_ms {
        wait_ms = capped
      }
    }
    None => ()
  }
  if wait_ms == 0 {
    return
  }
  ignore(self.listener.wait(activity, wait_ms))
}

///|
/// Block until `close` is called while driving acceptance, timers, and IO;
/// transport failures are raised.
pub fn RelayServer::run(
  self : RelayServer,
) -> Unit raise @transport.TransportError {
  while !self.closed {
    self.poll(-1)
  }
}

///|
/// Close the listener and every active connection. Idempotent.
pub fn RelayServer::close(self : RelayServer) -> Unit {
  if self.closed {
    return
  }
  self.closed = true
  let ids = self.connection_ids()
  for id in ids {
    match self.connections.remove_and_get(id) {
      Some(conn) => {
        conn.closing = true
        conn.connection.close()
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
  self.listener.close()
}

///|
fn RelayServer::cycle(
  self : RelayServer,
) -> Unit raise @transport.TransportError {
  self.accept_pending()
  self.drain_transport_events()
  self.tick_drivers()
  self.expire_pending_subscriptions()
  self.drain_driver_outputs()
  self.retry_pending_done()
  self.try_release_registrations()
  self.drain_driver_outputs()
}

///|
fn RelayServer::connection_ids(self : RelayServer) -> Array[Int64] {
  let ids : Array[Int64] = []
  for (id, _) in self.connections {
    ids.push(id)
  }
  ids
}

///|
fn RelayServer::accept_pending(
  self : RelayServer,
) -> Unit raise @transport.TransportError {
  while true {
    match self.listener.accept(0) {
      Some(connection) => self.add_connection(connection)
      None => break
    }
  }
}

///|
fn RelayServer::add_connection(
  self : RelayServer,
  connection : @transport.Connection,
) -> Unit {
  let session = match @session.Session::new(Server, Draft22, relay_setup()) {
    Ok(value) => value
    Err(_) => {
      connection.close()
      return
    }
  }
  let driver = @transport.QuicSessionDriver::new(connection, session)
  let operations = driver.operations()
  let id = self.next_connection_id
  self.next_connection_id = id + 1L
  self.connections[id] = {
    id,
    connection,
    driver,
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
}

///|
fn RelayServer::queue_cleanup(self : RelayServer, id : Int64) -> Unit {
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
fn RelayServer::handle_connected(
  self : RelayServer,
  conn : RelayConnection,
) -> Unit {
  if conn.started {
    return
  }
  conn.started = true
  let capability = Some(conn.connection.datagram_send_capability()) catch {
    _ => None
  }
  match capability {
    None => {
      self.queue_cleanup(conn.id)
      return
    }
    Some(value) =>
      conn.driver.receive(
        DatagramSendCapabilityChanged(
          enabled=value.enabled,
          max_length=value.max_length,
        ),
      )
  }
  match conn.operations.start() {
    Ok(_) => ()
    Err(_) => self.queue_cleanup(conn.id)
  }
}

///|
fn RelayServer::drain_transport_events(self : RelayServer) -> Unit {
  for id in self.connection_ids() {
    guard self.connections.get(id) is Some(conn) else { continue }
    if conn.closing || conn.driver.failed() {
      self.queue_cleanup(id)
      continue
    }
    let mut running = true
    while running {
      let next : @transport.Event? = Some(conn.connection.next_event(0)) catch {
        _ => None
      }
      match next {
        None => {
          self.queue_cleanup(id)
          running = false
        }
        Some(Timeout) => running = false
        Some(Connected) => {
          self.handle_connected(conn)
          if conn.driver.failed() {
            self.queue_cleanup(id)
            running = false
          }
        }
        Some(event) => {
          let terminal = match event {
            Closed(_) | TransportClosed(_) | QueueOverflow => true
            _ => false
          }
          conn.driver.handle_transport_event(event)
          if terminal || conn.driver.failed() {
            self.queue_cleanup(id)
            running = false
          }
        }
      }
    }
  }
}

///|
fn RelayServer::tick_drivers(self : RelayServer) -> Unit {
  for id in self.connection_ids() {
    guard self.connections.get(id) is Some(conn) else { continue }
    if conn.closing {
      continue
    }
    conn.driver.tick()
    if conn.driver.failed() {
      self.queue_cleanup(id)
    }
  }
}

///|
fn RelayServer::drain_driver_outputs(self : RelayServer) -> Unit {
  let mut progress = true
  while progress || !self.cleanup_queue.is_empty() {
    progress = false
    if !self.cleanup_queue.is_empty() {
      progress = true
      self.process_cleanup_queue()
    }
    for id in self.connection_ids() {
      guard self.connections.get(id) is Some(conn) else { continue }
      if conn.closing || conn.driver.failed() {
        self.queue_cleanup(id)
        continue
      }
      let opened = conn.driver.take_opened_streams()
      if !opened.is_empty() {
        progress = true
        for pair in opened {
          if conn.closing || conn.driver.failed() {
            break
          }
          if self.connections.contains(id) {
            self.handle_opened_stream(conn, pair.0, pair.1)
          }
        }
      }
      if conn.closing || conn.driver.failed() {
        self.queue_cleanup(id)
        continue
      }
      let notices = conn.driver.take_notices()
      if !notices.is_empty() {
        progress = true
        for notice in notices {
          if conn.closing ||
            conn.driver.failed() ||
            !self.connections.contains(id) {
            break
          }
          self.handle_notice(conn, notice)
        }
      }
      if conn.driver.failed() {
        self.queue_cleanup(id)
      }
    }
  }
}

///|
fn RelayServer::drain_opened_streams(
  self : RelayServer,
  conn : RelayConnection,
) -> Unit {
  let opened = conn.driver.take_opened_streams()
  for pair in opened {
    if conn.closing || conn.driver.failed() {
      break
    }
    self.handle_opened_stream(conn, pair.0, pair.1)
  }
}

///|
fn RelayServer::handle_opened_stream(
  self : RelayServer,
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
fn RelayServer::process_cleanup_queue(self : RelayServer) -> Unit {
  while !self.cleanup_queue.is_empty() {
    let id = self.cleanup_queue.remove(0)
    self.cleanup_connection(id)
  }
}

///|
fn RelayServer::cleanup_connection(self : RelayServer, id : Int64) -> Unit {
  guard self.connections.remove_and_get(id) is Some(conn) else { return }
  conn.closing = true
  let namespace_request_ids : Array[@session.RequestId] = []
  for (request_id, _) in conn.namespace_publishers {
    namespace_request_ids.push(request_id)
  }
  for request_id in namespace_request_ids {
    match conn.namespace_publishers.remove_and_get(request_id) {
      Some(key) => self.remove_namespace_publisher_ref(id, request_id, key)
      None => ()
    }
  }
  let target_ids : Array[Int64] = []
  for (target_id, _) in conn.targets {
    target_ids.push(target_id)
  }
  for target_id in target_ids {
    match conn.targets.get(target_id) {
      Some(target) => {
        target.dead = true
        target.retired = true
        target.link.active_targets.remove(target.id)
      }
      None => ()
    }
  }
  conn.targets.clear()
  conn.targets_by_stream.clear()
  conn.targets_by_token.clear()
  let upstream_keys : Array[@session.StreamId] = []
  for (stream, _) in conn.upstream_streams {
    upstream_keys.push(stream)
  }
  for stream in upstream_keys {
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
  let track_keys : Array[String] = []
  for (key, _) in self.tracks {
    track_keys.push(key)
  }
  for key in track_keys {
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
  conn.connection.close()
}

///|
fn RelayServer::retire_target(
  self : RelayServer,
  target : OutgoingTarget,
) -> Unit {
  if target.retired {
    return
  }
  target.retired = true
  target.dead = true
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
fn RelayServer::abort_downstream_target(
  self : RelayServer,
  target : OutgoingTarget,
) -> Unit {
  if target.retired {
    return
  }
  match target.stream {
    Some(stream) =>
      match self.connections.get(target.connection_id) {
        Some(target_conn) =>
          if !target_conn.closing && !target_conn.driver.failed() {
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
fn RelayServer::next_deadline_ms(self : RelayServer) -> UInt64? {
  let mut result = self.retry_deadline_ms
  for pending in self.pending_subscriptions {
    result = min_deadline(result, Some(pending.deadline_ms))
  }
  for (_, conn) in self.connections {
    if !conn.closing {
      result = min_deadline(result, conn.driver.next_deadline_ms())
    }
  }
  result
}

///|
fn RelayServer::handle_notice(
  self : RelayServer,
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
