///|
fn relay_setup(config : RelayConfig) -> @protocol.Setup {
  let options : Array[@protocol.SetupOption] = [
    {
      kind: @protocol.setup_option_max_auth_token_cache_size,
      value: Integer(config.max_auth_token_cache_size),
    },
    {
      kind: @protocol.setup_option_max_filter_ranges,
      value: Integer(config.max_filter_ranges),
    },
    {
      kind: @protocol.setup_option_moqt_implementation,
      value: Data(
        @protocol.implementation_name_bytes(@protocol.relay_product_name),
      ),
    },
  ]
  if config.session_config.max_request_updates > 0UL {
    options.push({
      kind: @protocol.setup_option_max_request_updates,
      value: Integer(config.session_config.max_request_updates),
    })
  }
  { options, }
}

///|
/// Create the server-side MoQ session for a relay connection with the relay
/// SETUP options and `config.session_config`.
pub fn relay_session(
  config~ : RelayConfig = RelayConfig::default(),
  version~ : @protocol.Version = Draft22,
) -> Result[@session.Session, @session.SessionError] {
  @session.Session::new(
    Server,
    version,
    relay_setup(config),
    config=config.session_config,
  )
}

///|
#warnings("-missing_doc")
pub fn RelayCore::new(config : RelayConfig) -> RelayCore {
  {
    config,
    closed: false,
    draining: false,
    now_ms: 0UL,
    next_connection_id: 1L,
    next_link_id: 1L,
    next_target_id: 1L,
    next_upstream_fetch_id: 1L,
    next_track_seq: 0UL,
    next_schedule_seq: 0UL,
    connections: {},
    tracks: {},
    namespaces: {},
    upstream_fetches: {},
    pending_subscriptions: [],
    cleanup_queue: [],
    retry_deadline_ms: None,
    retry_links: {},
    buffers: BufferBudget::new(),
    unexpected_session_errors: 0UL,
    stale_session_errors: 0UL,
    driver_failures: 0UL,
    dropped_frames: 0UL,
    dropped_datagrams: 0UL,
    link_overflows: 0UL,
    cache_rejected_objects: 0UL,
    failure_overflows: 0UL,
    failures: [],
  }
}

///|
#warnings("-missing_doc")
pub fn RelayCore::closed(self : RelayCore) -> Bool {
  self.closed
}

///|
/// Whether `drain` has started.
pub fn RelayCore::draining(self : RelayCore) -> Bool {
  self.draining
}

///|
#warnings("-missing_doc")
pub fn RelayCore::stats(self : RelayCore) -> RelayStats {
  {
    unexpected_session_errors: self.unexpected_session_errors,
    stale_session_errors: self.stale_session_errors,
    driver_failures: self.driver_failures,
    dropped_frames: self.dropped_frames,
    dropped_datagrams: self.dropped_datagrams,
    link_overflows: self.link_overflows,
    cache_rejected_objects: self.cache_rejected_objects,
    cache_bytes: self.buffers.cache_bytes(),
    buffered_bytes: self.buffers.buffered_bytes(),
    retained_bytes: self.retained_bytes(),
    failure_overflows: self.failure_overflows,
  }
}

///|
/// Drain recorded unexpected failures in FIFO order.
pub fn RelayCore::take_failures(self : RelayCore) -> Array[RelayFailure] {
  let failures = self.failures
  self.failures = []
  failures
}

///|
fn RelayCore::retained_bytes(self : RelayCore) -> UInt64 {
  self.buffers.retained_bytes()
}

///|
fn RelayCore::push_failure(self : RelayCore, failure : RelayFailure) -> Unit {
  if self.failures.length().to_uint64() >= self.config.max_failures {
    self.failure_overflows = self.failure_overflows + 1UL
    return
  }
  self.failures.push(failure)
}

///|
/// Advance the core's single monotonic clock to `now_ms`, clamped against the
/// previously accepted time, and return the effective time. A closed core
/// keeps its time unchanged.
pub fn RelayCore::advance_time(self : RelayCore, now_ms : UInt64) -> UInt64 {
  if self.closed {
    return self.now_ms
  }
  self.now_ms = @primitives.monotonic_clock_next(self.now_ms, now_ms)
  self.now_ms
}

///|
/// The core's current effective monotonic time in milliseconds.
pub fn RelayCore::current_time_ms(self : RelayCore) -> UInt64 {
  self.now_ms
}

///|
/// Every port callback and session operation goes through one of these
/// wrappers so the driver's clock is stamped with the core's current time
/// before the callback can observe it.
fn RelayCore::stamp_time(self : RelayCore, conn : RelayConnection) -> Unit {
  (conn.port.set_time)(self.now_ms)
}

///|
fn RelayCore::stamp(
  self : RelayCore,
  conn : RelayConnection,
) -> @driver.SessionOperations {
  self.stamp_time(conn)
  conn.operations
}

///|
fn RelayCore::port_failed(self : RelayCore, conn : RelayConnection) -> Bool {
  self.stamp_time(conn)
  (conn.port.failed)()
}

///|
fn RelayCore::port_receive(
  self : RelayCore,
  conn : RelayConnection,
  event : @session.SessionEvent,
) -> Unit {
  self.stamp_time(conn)
  (conn.port.receive)(event)
}

///|
fn RelayCore::port_tick(self : RelayCore, conn : RelayConnection) -> Unit {
  self.stamp_time(conn)
  (conn.port.tick)()
}

///|
fn RelayCore::port_next_deadline_ms(
  self : RelayCore,
  conn : RelayConnection,
) -> UInt64? {
  self.stamp_time(conn)
  (conn.port.next_deadline_ms)()
}

///|
fn RelayCore::port_take_notices(
  self : RelayCore,
  conn : RelayConnection,
) -> Array[@session.SessionNotice] {
  self.stamp_time(conn)
  (conn.port.take_notices)()
}

///|
fn RelayCore::port_take_opened_streams(
  self : RelayCore,
  conn : RelayConnection,
) -> Array[(@session.StreamPurpose, @session.StreamId)] {
  self.stamp_time(conn)
  (conn.port.take_opened_streams)()
}

///|
fn RelayCore::port_close(self : RelayCore, conn : RelayConnection) -> Unit {
  self.stamp_time(conn)
  (conn.port.close)()
}

///|
/// Register a connection port and return the relay-assigned connection ID.
/// If the core is already closed or draining, or the connection limit is
/// reached, the port is closed and `None` is returned. The core delivers its
/// current time to the port before storing it.
pub fn RelayCore::add_connection(
  self : RelayCore,
  port : RelayConnectionPort,
) -> Int64? {
  if self.closed ||
    self.draining ||
    self.connections.length().to_uint64() >= self.config.max_connections {
    (port.set_time)(self.now_ms)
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
    draining: false,
    goaway_sent: false,
    drain_deadline_ms: None,
    peer_drain_deadline_ms: None,
    failure_recorded: false,
    registrations: {},
    publishers: {},
    upstream_subscriptions: {},
    namespace_publishers: {},
    subscribe_tracks: {},
    outgoing_publishes: {},
    links_by_stream: {},
    links_by_id: {},
    stopping_links: {},
    targets: {},
    targets_by_stream: {},
    targets_by_token: {},
    upstream_streams: {},
    fill_request_links: {},
    fill_stream_refs: {},
    upstream_fetch_jobs: {},
    downstream_fetch_jobs: {},
    fetch_responses: {},
    fetch_response_bytes: 0UL,
  }
  Some(id)
}

///|
/// Whether connection `id` exists and is neither closing nor failed.
pub fn RelayCore::connection_active(self : RelayCore, id : Int64) -> Bool {
  match self.connections.get(id) {
    Some(conn) => !conn.closing && !self.port_failed(conn)
    None => false
  }
}

///|
#warnings("-missing_doc")
pub fn RelayCore::connection_exists(self : RelayCore, id : Int64) -> Bool {
  self.connections.contains(id)
}

///|
/// Cleanup runs during the next `cycle`.
pub fn RelayCore::transport_closed(self : RelayCore, id : Int64) -> Unit {
  self.queue_cleanup(id)
}

///|
/// A missing capability or a failed start schedules connection cleanup.
pub fn RelayCore::connected(
  self : RelayCore,
  id : Int64,
  capability : RelayDatagramCapability?,
) -> Unit {
  match self.connections.get(id) {
    None => ()
    Some(conn) => {
      if conn.started || conn.closing || self.port_failed(conn) {
        return
      }
      if self.draining {
        self.queue_cleanup(id)
        return
      }
      conn.started = true
      self.stamp_time(conn)
      match capability {
        None => {
          self.queue_cleanup(id)
          return
        }
        Some(value) =>
          self.port_receive(
            conn,
            DatagramSendCapabilityChanged(
              enabled=value.enabled,
              max_length=value.max_length,
            ),
          )
      }
      match self.stamp(conn).start() {
        Ok(_) => ()
        Err(Driver(_)) => self.note_driver_failed(conn)
        Err(Session(error)) => {
          self.record_session_error(id, error)
          self.queue_cleanup(id)
        }
      }
    }
  }
}

///|
/// Run one relay cycle at `now_ms`. The effective (clamped) time is stored
/// through `advance_time`; the transport adapter must deliver accepted
/// connections and raw transport events with that time before calling this
/// method. A draining core closes once no connections remain.
pub fn RelayCore::cycle(self : RelayCore, now_ms : UInt64) -> Unit {
  if self.closed {
    return
  }
  ignore(self.advance_time(now_ms))
  self.expire_drain_deadlines()
  self.tick_drivers()
  self.expire_stopping_links()
  self.expire_fetch_response_waits()
  self.drain_driver_outputs()
  self.purge_all_expired_caches()
  self.flush_pending_outputs()
  self.drain_driver_outputs()
  self.expire_pending_subscriptions()
  self.drain_driver_outputs()
  self.expire_upstream_subscriptions()
  self.drain_driver_outputs()
  self.expire_upstream_fetches()
  self.drain_driver_outputs()
  self.expire_outgoing_publishes()
  self.drain_driver_outputs()
  self.retry_pending_done()
  self.drain_driver_outputs()
  self.flush_pending_outputs()
  self.drain_driver_outputs()
  self.try_release_registrations()
  self.drain_driver_outputs()
  if self.draining && self.connections.is_empty() {
    self.finish_drain()
  }
}

///|
/// Close every connection and release all relay state. Idempotent and
/// immediate: connections receive `port.close` without a GOAWAY. Use `drain`
/// to advertise GOAWAY and wait for existing work to finish first.
pub fn RelayCore::close(self : RelayCore) -> Unit {
  if self.closed {
    return
  }
  self.closed = true
  self.draining = false
  let ids = self.connection_ids()
  for id in ids {
    match self.connections.remove_and_get(id) {
      Some(conn) => {
        conn.closing = true
        self.port_close(conn)
      }
      None => ()
    }
  }
  self.release_all_relay_state()
}

///|
/// Begin a graceful drain. The core refuses new connections and sends GOAWAY
/// on every started connection whose session has not already sent one, then
/// waits for each session to finish existing work or for
/// `goaway_timeout_ms` to expire. Connections whose session cannot send a
/// GOAWAY (for example a handshake that is not complete) are scheduled for
/// cleanup immediately, and a connection that becomes ready after drain
/// started is cleaned up instead of starting. Idempotent.
pub fn RelayCore::drain(self : RelayCore) -> Unit {
  if self.closed || self.draining {
    return
  }
  self.draining = true
  for id in self.connection_ids() {
    guard self.connections.get(id) is Some(conn) else { continue }
    if conn.closing || self.port_failed(conn) {
      if self.port_failed(conn) {
        self.note_driver_failed(conn)
      }
      self.queue_cleanup(id)
      continue
    }
    if !conn.started {
      self.queue_cleanup(id)
      continue
    }
    if conn.goaway_sent {
      continue
    }
    let message = @protocol.GoAwayMessage::{
      uri: self.config.goaway_uri,
      timeout_ms: self.config.goaway_timeout_ms,
    }
    match self.stamp(conn).send_goaway(message) {
      Ok(_) => {
        conn.goaway_sent = true
        conn.drain_deadline_ms = if self.config.goaway_timeout_ms == 0UL {
          None
        } else {
          Some(
            @primitives.deadline_after(
              self.now_ms,
              self.config.goaway_timeout_ms,
            ),
          )
        }
      }
      Err(Driver(_)) => {
        self.note_driver_failed(conn)
        self.queue_cleanup(id)
      }
      Err(Session(error)) => {
        self.record_session_error(id, error)
        self.queue_cleanup(id)
      }
    }
  }
  if self.connections.is_empty() {
    self.finish_drain()
  }
}

///|
fn RelayCore::finish_drain(self : RelayCore) -> Unit {
  if self.closed {
    return
  }
  self.closed = true
  self.draining = false
  self.release_all_relay_state()
}

///|
fn RelayCore::release_all_relay_state(self : RelayCore) -> Unit {
  self.tracks.clear()
  self.namespaces.clear()
  self.upstream_fetches.clear()
  self.pending_subscriptions = []
  self.cleanup_queue.clear()
  self.retry_deadline_ms = None
  self.retry_links.clear()
  self.buffers.clear()
}

///|
fn RelayCore::expire_drain_deadlines(self : RelayCore) -> Unit {
  let now = self.now_ms
  for id in self.connection_ids() {
    guard self.connections.get(id) is Some(conn) else { continue }
    let deadline = if self.draining { conn.drain_deadline_ms } else { None }
    match @primitives.min_deadline(deadline, conn.peer_drain_deadline_ms) {
      Some(deadline) =>
        if deadline <= now && !conn.closing {
          self.queue_cleanup(id)
        }
      None => ()
    }
  }
}

///|
fn RelayCore::connection_ids(self : RelayCore) -> Array[Int64] {
  let ids : Array[Int64] = []
  for (id, _) in self.connections {
    ids.push(id)
  }
  @primitives.sorted_int64s(ids)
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
    if self.port_failed(conn) {
      self.note_driver_failed(conn)
      self.queue_cleanup(id)
      continue
    }
    self.port_tick(conn)
    if self.port_failed(conn) {
      self.note_driver_failed(conn)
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
      if self.port_failed(conn) {
        self.discard_driver_outputs(conn)
        self.note_driver_failed(conn)
        self.queue_cleanup(id)
        continue
      }
      let opened = self.port_take_opened_streams(conn)
      if !opened.is_empty() {
        drained = true
        if !conn.closing {
          for pair in opened {
            if self.port_failed(conn) || !self.connections.contains(id) {
              break
            }
            if conn.closing {
              break
            }
            self.handle_opened_stream(conn, pair.0, pair.1)
          }
        }
      }
      let notices = self.port_take_notices(conn)
      if !notices.is_empty() {
        drained = true
        for notice in notices {
          if self.port_failed(conn) || !self.connections.contains(id) {
            break
          }
          self.handle_notice(conn, notice)
        }
      }
      if self.port_failed(conn) {
        self.discard_driver_outputs(conn)
        self.note_driver_failed(conn)
        self.queue_cleanup(id)
      }
    }
    if drained {
      continue
    }
    if self.cleanup_queue.is_empty() {
      break
    }
    self.process_cleanup_queue()
  }
}

///|
fn RelayCore::discard_driver_outputs(
  self : RelayCore,
  conn : RelayConnection,
) -> Unit {
  ignore(self)
  ignore(self.port_take_opened_streams(conn))
  ignore(self.port_take_notices(conn))
}

///|
fn RelayCore::note_driver_failed(
  self : RelayCore,
  conn : RelayConnection,
) -> Unit {
  if conn.failure_recorded {
    return
  }
  conn.failure_recorded = true
  self.driver_failures = self.driver_failures + 1UL
  self.push_failure(DriverFailed(conn.id))
}

///|
fn relay_session_error_is_expected(error : @session.SessionError) -> Bool {
  match error {
    SessionClosed
    | SessionDraining
    | HandshakeNotComplete
    | SubscriptionNotAccepted
    | UnknownStream
    | UnknownRequest
    | TrackNotPublished
    | RequestUpdatePending
    | UnexpectedMessage
    | ObjectStreamNotReady
    | AliasInUse
    | ReservedNamespace
    | UnknownMandatoryTrackProperty(_)
    | InvalidTrackProperties => true
    UnexpectedStream => false
    _ => false
  }
}

///|
fn RelayCore::record_session_error(
  self : RelayCore,
  connection_id : Int64,
  error : @session.SessionError,
) -> Unit {
  if relay_session_error_is_expected(error) {
    self.stale_session_errors = self.stale_session_errors + 1UL
  } else {
    self.unexpected_session_errors = self.unexpected_session_errors + 1UL
    self.push_failure(UnexpectedSessionError(connection_id, error))
  }
}

///|
fn RelayCore::record_dropped_datagram(
  self : RelayCore,
  publisher_connection_id : Int64,
  subscriber_connection_id : Int64,
  error : @session.SessionError,
) -> Unit {
  self.dropped_datagrams = self.dropped_datagrams + 1UL
  self.push_failure(
    DroppedDatagram(publisher_connection_id, subscriber_connection_id, error),
  )
}

///|
fn RelayCore::flush_pending_outputs(self : RelayCore) -> Unit {
  for id in self.connection_ids() {
    guard self.connections.get(id) is Some(conn) else { continue }
    if conn.closing || self.port_failed(conn) {
      continue
    }
    self.flush_connection_links(conn)
    if conn.closing || self.port_failed(conn) {
      continue
    }
    for request_id in sorted_request_id_keys(conn.fetch_responses) {
      if conn.closing || self.port_failed(conn) {
        break
      }
      self.flush_fetch_response(conn, request_id)
    }
  }
  for job_id in sorted_int64_keys(self.upstream_fetches) {
    guard self.upstream_fetches.get(job_id) is Some(job) else { continue }
    if !job.closed && !job.finished {
      self.flush_upstream_fetch_job(job)
    }
  }
}

///|
fn RelayCore::drain_opened_streams(
  self : RelayCore,
  conn : RelayConnection,
) -> Unit {
  let opened = self.port_take_opened_streams(conn)
  for pair in opened {
    if conn.closing || self.port_failed(conn) {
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
            match
              self
              .stamp(conn)
              .abort_object_stream(
                stream, @protocol.stream_reset_internal_error,
              ) {
              Ok(_) => ()
              Err(Driver(_)) => self.queue_cleanup(conn.id)
              Err(Session(error)) => self.record_session_error(conn.id, error)
            }
          } else if target.stream is None {
            target.stream = Some(stream)
            target.token = None
            conn.targets_by_stream[stream] = target
            match conn.links_by_id.get(target.link_id) {
              Some(link) => link.scheduler.invalidate()
              None => ()
            }
            self.flush_connection_links(conn)
          }
        None =>
          match
            self
            .stamp(conn)
            .abort_object_stream(stream, @protocol.stream_reset_internal_error) {
            Ok(_) => ()
            Err(Driver(_)) => self.queue_cleanup(conn.id)
            Err(Session(error)) => self.record_session_error(conn.id, error)
          }
      }
    FetchData(request_id) => {
      match conn.fill_request_links.get(request_id) {
        Some(link_id) =>
          conn.fill_stream_refs[stream] = { link_id, request_id, }
        None => ()
      }
      self.handle_downstream_fetch_stream_opened(conn, request_id)
      match conn.fetch_responses.get(request_id) {
        Some(job) => {
          job.stream_open = true
          job.stream_open_deadline_ms = None
          match conn.fill_request_links.get(request_id) {
            Some(link_id) =>
              match conn.links_by_id.get(link_id) {
                Some(link) => link.scheduler.invalidate()
                None => ()
              }
            None => ()
          }
          self.flush_fetch_response(conn, request_id)
        }
        None => ()
      }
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
      Some(key) =>
        self.remove_namespace_publisher_ref(
          conn, request_id, key, @protocol.publish_done_track_ended,
        )
      None => ()
    }
  }
  for target_id in sorted_int64_keys(conn.targets) {
    match conn.targets.get(target_id) {
      Some(target) => {
        target.dead = true
        target.retired = true
        self.release_target_buffer(target)
        match conn.links_by_id.get(target.link_id) {
          Some(link) => {
            link.active_targets.remove(target.id)
            self.clear_publish_done_retry(link)
          }
          None => ()
        }
      }
      None => ()
    }
  }
  conn.targets.clear()
  conn.targets_by_stream.clear()
  conn.targets_by_token.clear()
  conn.stopping_links.clear()
  for stream in sorted_stream_keys(conn.upstream_streams) {
    match conn.upstream_streams.remove_and_get(stream) {
      Some(state) =>
        for entry in state.targets {
          match self.connections.get(entry.0) {
            Some(target_conn) =>
              match target_conn.targets.get(entry.1) {
                Some(target) =>
                  if !target.retired {
                    self.abort_downstream_target(target)
                  }
                None => ()
              }
            None => ()
          }
        }
      None => ()
    }
  }
  self.fail_upstream_fetches_for_publisher(conn)
  self.release_downstream_fetches(conn)
  let affected_keys : Array[String] = []
  if !self.pending_subscriptions.is_empty() {
    let remaining : Array[PendingSubscription] = []
    for pending in self.pending_subscriptions {
      if pending.connection_id != id {
        remaining.push(pending)
      } else {
        affected_keys.push(pending.track_key)
      }
    }
    self.pending_subscriptions = remaining
  }
  for key in sorted_string_keys(self.tracks) {
    guard self.tracks.get(key) is Some(track) else { continue }
    let mut changed = false
    for link_id in sorted_int64_keys(track.links) {
      guard track.links.get(link_id) is Some(link) else { continue }
      if link.connection_id == id {
        changed = true
        link.active = false
        link.done_sent = true
        link.pending_done = None
        link.drain_deadline_ms = None
        link.retry_on_timer = false
        self.clear_publish_done_retry(link)
        self.buffers.release(Connection(conn.id), link.queued_datagram_bytes)
        link.queued_datagram_bytes = 0UL
        link.scheduler.remove_datagrams()
        link.active_targets.clear()
        track.links.remove(link_id)
      }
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
      changed = true
      let had_publishers = !track.publishers.is_empty()
      track.publishers = kept_publishers
      if had_publishers && track.publishers.is_empty() {
        self.end_track_links(track, @protocol.publish_done_track_ended, b"")
      }
    }
    if track.upstream_by_connection.contains(id) {
      changed = true
    }
    track.upstream_by_connection.remove(id)
    if changed {
      affected_keys.push(key)
    }
    self.maybe_remove_empty_track(key)
  }
  for key in sorted_strings(affected_keys) {
    self.cancel_upstream_subscriptions_without_demand(key)
    self.maybe_remove_empty_track(key)
  }
  conn.registrations.clear()
  conn.publishers.clear()
  conn.upstream_subscriptions.clear()
  conn.namespace_publishers.clear()
  conn.subscribe_tracks.clear()
  conn.outgoing_publishes.clear()
  conn.links_by_stream.clear()
  conn.links_by_id.clear()
  conn.fill_request_links.clear()
  conn.fill_stream_refs.clear()
  conn.upstream_fetch_jobs.clear()
  conn.downstream_fetch_jobs.clear()
  for request_id in sorted_request_id_keys(conn.fetch_responses) {
    self.drop_fetch_response(conn, request_id)
  }
  conn.fetch_responses.clear()
  conn.fetch_response_bytes = 0UL
  self.buffers.remove_connection(conn.id)
  self.port_close(conn)
}

///|
fn RelayCore::release_target_buffer(
  self : RelayCore,
  target : OutgoingTarget,
) -> Unit {
  let bytes = target.buffered_bytes
  match self.connections.get(target.connection_id) {
    Some(conn) =>
      match conn.links_by_id.get(target.link_id) {
        Some(link) => link.scheduler.remove_target(target.id)
        None => ()
      }
    None => ()
  }
  target.buffered_bytes = 0UL
  self.buffers.release(Connection(target.connection_id), bytes)
}

///|
fn RelayCore::add_connection_buffered_bytes(
  self : RelayCore,
  connection_id : Int64,
  bytes : UInt64,
) -> Unit {
  self.buffers.add(Connection(connection_id), bytes)
}

///|
fn RelayCore::subtract_connection_buffered_bytes(
  self : RelayCore,
  connection_id : Int64,
  bytes : UInt64,
) -> Unit {
  self.buffers.release(Connection(connection_id), bytes)
}

///|
fn RelayCore::aggregate_buffer_would_exceed(
  self : RelayCore,
  connection_id : Int64,
  bytes : UInt64,
) -> Bool {
  buffer_would_exceed(
    self.buffers.connection_bytes(connection_id),
    bytes,
    self.config.max_buffered_bytes_per_connection,
  ) ||
  buffer_would_exceed(
    self.retained_bytes(),
    bytes,
    self.config.max_buffered_bytes_total,
  )
}

///|
fn RelayCore::buffer_budget_would_exceed(
  self : RelayCore,
  connection_id : Int64,
  destination_bytes : UInt64,
  destination_cap : UInt64,
  bytes : UInt64,
) -> Bool {
  buffer_would_exceed(destination_bytes, bytes, destination_cap) ||
  self.aggregate_buffer_would_exceed(connection_id, bytes)
}

///|
fn RelayCore::retire_target(self : RelayCore, target : OutgoingTarget) -> Unit {
  if target.retired {
    return
  }
  target.retired = true
  target.dead = true
  self.release_target_buffer(target)
  match self.connections.get(target.connection_id) {
    Some(conn) => {
      let link = conn.links_by_id.get(target.link_id)
      match link {
        Some(link) => link.active_targets.remove(target.id)
        None => ()
      }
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
      match link {
        Some(link) =>
          if link.pending_done is Some(_) {
            self.try_complete_link(link)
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
  self.abort_downstream_target_with_code(
    target, @protocol.stream_reset_internal_error,
  )
}

///|
fn RelayCore::abort_downstream_target_with_code(
  self : RelayCore,
  target : OutgoingTarget,
  code : UInt64,
) -> Unit {
  if target.retired {
    return
  }
  match target.stream {
    Some(stream) =>
      match self.connections.get(target.connection_id) {
        Some(target_conn) =>
          if !target_conn.closing && !self.port_failed(target_conn) {
            match self.stamp(target_conn).abort_object_stream(stream, code) {
              Ok(_) => ()
              Err(Driver(_)) => self.queue_cleanup(target_conn.id)
              Err(Session(error)) =>
                self.record_session_error(target_conn.id, error)
            }
          }
        None => ()
      }
    None => ()
  }
  self.retire_target(target)
}

///|
fn RelayCore::request_wait_deadline(self : RelayCore) -> UInt64? {
  if self.config.max_request_wait_ms == 0UL {
    None
  } else {
    Some(
      @primitives.deadline_after(self.now_ms, self.config.max_request_wait_ms),
    )
  }
}

///|
/// Earliest absolute deadline across pending subscriptions, relayed upstream
/// FETCH jobs, outgoing publishes, drain deadlines, retry work, and drivers.
/// Cleanup, closing connections, or a drain ready to finish return the current
/// time; output blocked by driver backpressure is not reported as immediate.
pub fn RelayCore::next_deadline_ms(self : RelayCore) -> UInt64? {
  if self.closed {
    return None
  }
  if !self.cleanup_queue.is_empty() {
    return Some(self.now_ms)
  }
  if self.draining && self.connections.is_empty() {
    return Some(self.now_ms)
  }
  for id in self.connection_ids() {
    guard self.connections.get(id) is Some(conn) else { continue }
    if conn.closing {
      return Some(self.now_ms)
    }
  }
  if self.has_queued_output() {
    return Some(self.now_ms)
  }
  let mut result = self.retry_deadline_ms
  for pending in self.pending_subscriptions {
    result = @primitives.min_deadline(result, Some(pending.deadline_ms))
  }
  for job_id in sorted_int64_keys(self.upstream_fetches) {
    guard self.upstream_fetches.get(job_id) is Some(job) else { continue }
    if !job.closed {
      result = @primitives.min_deadline(result, job.deadline_ms)
      if !job.fill_timed_out {
        result = @primitives.min_deadline(result, job.fill_timeout_deadline_ms)
      }
    }
  }
  for id in self.connection_ids() {
    guard self.connections.get(id) is Some(conn) else { continue }
    for request_id in sorted_request_id_keys(conn.outgoing_publishes) {
      guard conn.outgoing_publishes.get(request_id) is Some(state) else {
        continue
      }
      result = @primitives.min_deadline(result, state.deadline_ms)
    }
    for request_id in sorted_request_id_keys(conn.upstream_subscriptions) {
      guard conn.upstream_subscriptions.get(request_id) is Some(subscription) else {
        continue
      }
      result = @primitives.min_deadline(result, subscription.deadline_ms)
    }
    for request_id in sorted_request_id_keys(conn.fetch_responses) {
      guard conn.fetch_responses.get(request_id) is Some(job) else { continue }
      if !job.stream_open {
        result = @primitives.min_deadline(result, job.stream_open_deadline_ms)
      }
    }
    for link_id in sorted_int64_keys(conn.stopping_links) {
      match conn.links_by_id.get(link_id) {
        Some(link) =>
          result = @primitives.min_deadline(result, link.drain_deadline_ms)
        None => ()
      }
    }
    result = @primitives.min_deadline(result, conn.drain_deadline_ms)
    result = @primitives.min_deadline(result, conn.peer_drain_deadline_ms)
  }
  for id in self.connection_ids() {
    guard self.connections.get(id) is Some(conn) else { continue }
    if !conn.closing {
      result = @primitives.min_deadline(
        result,
        self.port_next_deadline_ms(conn),
      )
    }
  }
  result
}

///|
fn RelayCore::has_queued_output(self : RelayCore) -> Bool {
  let priority_scheduling = self.config.priority_scheduling
  for id in self.connection_ids() {
    guard self.connections.get(id) is Some(conn) else { continue }
    if conn.closing ||
      self.port_failed(conn) ||
      self.stamp(conn).backpressured() {
      continue
    }
    for request_id in sorted_request_id_keys(conn.fetch_responses) {
      guard conn.fetch_responses.get(request_id) is Some(job) else { continue }
      if job.stream_open {
        if job.next < job.emissions.length() {
          return true
        }
        if conn.fill_request_links.contains(request_id) {
          return true
        }
      }
    }
    for link_id in sorted_int64_keys(conn.links_by_id) {
      guard conn.links_by_id.get(link_id) is Some(link) else { continue }
      if link.scheduler.peek_best(conn, priority_scheduling) is Some(_) {
        return true
      }
    }
  }
  for job_id in sorted_int64_keys(self.upstream_fetches) {
    guard self.upstream_fetches.get(job_id) is Some(job) else { continue }
    if !job.closed &&
      !job.finished &&
      job.downstream_accepted &&
      job.downstream_stream_open &&
      !job.buffered.is_empty() {
      match self.connections.get(job.downstream_connection_id) {
        Some(conn) =>
          if !conn.closing &&
            !self.port_failed(conn) &&
            !self.stamp(conn).backpressured() {
            return true
          }
        None => ()
      }
    }
  }
  false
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
        RequestGoAwayReceivedNotice(request_id, stream, _uri, _timeout_ms) =>
          self.handle_request_goaway(conn, request_id, stream)
        @session.LifecycleNotice::.. => ()
      }
    Track(track_notice) => self.handle_track_notice(conn, track_notice)
    @session.SessionNotice::.. => ()
  }
}
