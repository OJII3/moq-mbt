///|
/// Whether a parameter is restricted to the Draft 22 FETCH scope and may be
/// forwarded unchanged on an upstream FETCH. LOCATION_FILTER (0x21) is
/// rebuilt by `Session::fetch_track` from the request bounds, and
/// FILL_PARAMETERS / FORWARD / RENDEZVOUS_TIMEOUT are never valid on FETCH.
fn upstream_fetch_parameter_allowed(kind : UInt64) -> Bool {
  kind == 0x03UL ||
  kind == 0x0aUL ||
  kind == 0x20UL ||
  kind == 0x22UL ||
  (kind >= 0x25UL && kind <= 0x28UL) ||
  kind == 0x35UL
}

///|
/// Keep only FETCH-scope parameters that are safe to relay upstream while
/// preserving their order.
fn upstream_fetch_parameters(
  parameters : Array[@protocol.MessageParameter],
) -> Array[@protocol.MessageParameter] {
  let result : Array[@protocol.MessageParameter] = []
  for parameter in parameters {
    if upstream_fetch_parameter_allowed(parameter.kind) {
      result.push(parameter)
    }
  }
  result
}

///|
/// Whether a relayed FETCH needs an upstream request instead of being served
/// from the track cache alone. The cache keeps no coverage bitmap, so use a
/// conservative predicate: an upstream request is needed when the request
/// starts before the oldest retained Object, ends after the cached tail, or
/// finds no cached Object at all.
fn fetch_request_needs_upstream(
  hub : HubTrack,
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
  has_healthy_publisher : Bool,
) -> Bool {
  if !has_healthy_publisher {
    return false
  }
  match hub.cache.oldest_location() {
    Some((group_id, object_id)) =>
      if start.group < group_id ||
        (start.group == group_id && start.object < object_id) {
        return true
      }
    None => return true
  }
  let requested_end = fetch_inclusive_end(end)
  match hub.cache.tail {
    Some((group_id, object_id)) =>
      if requested_end.group > group_id ||
        (requested_end.group == group_id && requested_end.object > object_id) {
        return true
      }
    None => return true
  }
  hub.cache.range_objects(start, end, false).is_empty()
}

///|
/// Adapt an upstream FETCH_OK for the downstream request. The inclusive end
/// location is preserved, the response properties follow the downstream
/// INCLUDE_PROPERTIES choice, and end-of-track is never claimed while this
/// hub still retains Objects after the reported end location.
fn upstream_fetch_ok_for_downstream(
  response : @protocol.FetchOkMessage,
  parameters : Array[@protocol.MessageParameter],
  hub : HubTrack,
) -> @protocol.FetchOkMessage {
  let end_of_track : Byte = if response.end_of_track != 1 ||
    hub.publishers.length() > 1 {
    0
  } else {
    match hub.cache.tail {
      Some((group_id, object_id)) =>
        if group_id > response.end_location.group ||
          (
            group_id == response.end_location.group &&
            object_id > response.end_location.object
          ) {
          0
        } else {
          1
        }
      None => 1
    }
  }
  {
    end_of_track,
    end_location: response.end_location,
    parameters: response.parameters,
    track_properties: if @protocol.include_properties_requested(parameters) {
      response.track_properties
    } else {
      b""
    },
  }
}

///|
/// The first healthy publisher for a track hub in publication order.
fn RelayCore::healthy_publisher_for_track(
  self : RelayCore,
  hub : HubTrack,
  key : String,
) -> PublisherSource? {
  for source in hub.publishers {
    guard self.connections.get(source.connection_id) is Some(conn) else {
      continue
    }
    if conn.closing || conn.failed() || conn.draining {
      continue
    }
    let valid = match conn.publishers.get(source.request_id) {
      Some(reference) => reference.track_key == key
      None => false
    }
    if valid {
      return Some(source)
    }
  }
  None
}

///|
fn RelayCore::find_upstream_fetch_by_request(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
) -> UpstreamFetchJob? {
  match conn.upstream_fetch_jobs.get(request_id) {
    Some(job_id) => self.upstream_fetches.get(job_id)
    None => None
  }
}

///|
fn RelayCore::find_downstream_fetch_by_request(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
) -> UpstreamFetchJob? {
  match conn.downstream_fetch_jobs.get(request_id) {
    Some(job_id) => self.upstream_fetches.get(job_id)
    None => None
  }
}

///|
/// Issue an upstream FETCH on the first healthy publisher connection. Returns
/// true when a job was created; returns false when no publisher accepted the
/// request so the caller can fall back to the local cache.
fn RelayCore::start_upstream_fetch(
  self : RelayCore,
  conn : RelayConnection,
  token : @session.InboundRequest,
  hub : HubTrack,
  key : String,
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
  parameters : Array[@protocol.MessageParameter],
) -> Bool {
  if self.upstream_fetches.length().to_uint64() >=
    self.config.max_upstream_fetch_jobs {
    return false
  }
  let upstream_parameters = upstream_fetch_parameters(parameters)
  for source in hub.publishers {
    guard self.connections.get(source.connection_id) is Some(publisher) else {
      continue
    }
    if publisher.closing ||
      publisher.failed() ||
      publisher.draining ||
      self.draining {
      continue
    }
    let valid = match publisher.publishers.get(source.request_id) {
      Some(reference) => reference.track_key == key
      None => false
    }
    if !valid {
      continue
    }
    match
      publisher.operations.fetch_track(
        hub.track,
        start,
        end,
        upstream_parameters,
      ) {
      Ok(upstream_request_id) => {
        let job_id = self.next_upstream_fetch_id
        self.next_upstream_fetch_id = job_id + 1L
        let downstream_request_id = token.request_id()
        let job = UpstreamFetchJob::{
          id: job_id,
          track_key: key,
          publisher_connection_id: publisher.id,
          publisher_request_id: source.request_id,
          upstream_request_id,
          downstream_connection_id: conn.id,
          downstream_request_id,
          downstream_token: token,
          downstream_start: start,
          downstream_end: end,
          downstream_parameters: parameters,
          downstream_accepted: false,
          downstream_stream_open: false,
          finish_requested: false,
          finished: false,
          closed: false,
          deadline_ms: self.request_wait_deadline(),
          buffered: [],
          buffered_bytes: 0UL,
        }
        self.upstream_fetches[job_id] = job
        publisher.upstream_fetch_jobs[upstream_request_id] = job_id
        conn.downstream_fetch_jobs[downstream_request_id] = job_id
        return true
      }
      Err(Driver(_)) => {
        self.queue_cleanup(source.connection_id)
        continue
      }
      Err(Session(error)) => {
        self.record_session_error(publisher.id, error)
        continue
      }
    }
  }
  false
}

///|
/// Drop a job's buffered frames and subtract their bytes from the aggregate
/// relay buffer budget and the downstream connection's send-buffer budget.
fn RelayCore::release_upstream_job_buffer(
  self : RelayCore,
  job : UpstreamFetchJob,
) -> Unit {
  let bytes = job.buffered_bytes
  job.buffered.clear()
  job.buffered_bytes = 0UL
  if bytes >= self.buffered_bytes {
    self.buffered_bytes = 0UL
  } else {
    self.buffered_bytes = self.buffered_bytes - bytes
  }
  self.subtract_connection_buffered_bytes(job.downstream_connection_id, bytes)
}

///|
/// Remove every mapping for a job. Idempotent.
fn RelayCore::cleanup_upstream_fetch_job(
  self : RelayCore,
  job_id : Int64,
) -> Unit {
  let job = match self.upstream_fetches.remove_and_get(job_id) {
    Some(value) => value
    None => return
  }
  if job.closed {
    return
  }
  job.closed = true
  self.release_upstream_job_buffer(job)
  match self.connections.get(job.publisher_connection_id) {
    Some(conn) =>
      match conn.upstream_fetch_jobs.get(job.upstream_request_id) {
        Some(owner) =>
          if owner == job_id {
            conn.upstream_fetch_jobs.remove(job.upstream_request_id)
          }
        None => ()
      }
    None => ()
  }
  match self.connections.get(job.downstream_connection_id) {
    Some(conn) =>
      match conn.downstream_fetch_jobs.get(job.downstream_request_id) {
        Some(owner) =>
          if owner == job_id {
            conn.downstream_fetch_jobs.remove(job.downstream_request_id)
          }
        None => ()
      }
    None => ()
  }
  self.maybe_remove_empty_track(job.track_key)
}

///|
fn RelayCore::cancel_upstream_fetch_request(
  self : RelayCore,
  job : UpstreamFetchJob,
) -> Unit {
  if job.closed {
    return
  }
  match self.connections.get(job.publisher_connection_id) {
    Some(conn) =>
      if !conn.closing && !conn.failed() {
        match conn.operations.cancel_fetch(job.upstream_request_id) {
          Ok(_) => ()
          Err(Driver(_)) => self.queue_cleanup(conn.id)
          Err(Session(error)) => self.record_session_error(conn.id, error)
        }
      }
    None => ()
  }
}

///|
fn RelayCore::cancel_downstream_fetch_request(
  self : RelayCore,
  job : UpstreamFetchJob,
) -> Unit {
  if job.closed {
    return
  }
  match self.connections.get(job.downstream_connection_id) {
    Some(conn) =>
      if !conn.closing && !conn.failed() {
        match conn.operations.cancel_request(job.downstream_request_id) {
          Ok(_) => ()
          Err(Driver(_)) => self.queue_cleanup(conn.id)
          Err(Session(error)) => self.record_session_error(conn.id, error)
        }
      }
    None => ()
  }
}

///|
/// End an upstream FETCH job because its upstream side failed, reset, was
/// cancelled, or the publishing request disappeared. Before the downstream
/// FETCH was accepted, serve cached Objects when available instead of
/// rejecting; after acceptance, cancel the downstream request. Idempotent.
fn RelayCore::fail_upstream_fetch_job(
  self : RelayCore,
  job : UpstreamFetchJob,
  error : @protocol.RequestErrorMessage,
) -> Unit {
  if job.closed {
    return
  }
  if job.downstream_accepted {
    self.cancel_downstream_fetch_request(job)
    self.cleanup_upstream_fetch_job(job.id)
    return
  }
  match self.connections.get(job.downstream_connection_id) {
    Some(downstream) =>
      if !downstream.closing && !downstream.failed() {
        let hub = self.tracks.get(job.track_key)
        let serve_cached = match hub {
          Some(value) =>
            !value.cache
            .range_objects(
              job.downstream_start,
              job.downstream_end,
              fetch_group_order_descending(job.downstream_parameters),
            )
            .is_empty()
          None => false
        }
        if serve_cached {
          match hub {
            Some(value) =>
              self.serve_cached_peer_fetch(
                downstream,
                job.downstream_token,
                value,
                job.track_key,
                job.downstream_start,
                job.downstream_end,
                job.downstream_parameters,
              )
            None => ()
          }
        } else {
          self.reject_fetch_with_error(downstream, job.downstream_token, error)
        }
      }
    None => ()
  }
  self.cleanup_upstream_fetch_job(job.id)
}

///|
fn RelayCore::abort_upstream_fetch_job(
  self : RelayCore,
  job : UpstreamFetchJob,
  cancel_upstream : Bool,
) -> Unit {
  if job.closed {
    return
  }
  if cancel_upstream {
    self.cancel_upstream_fetch_request(job)
  }
  self.cleanup_upstream_fetch_job(job.id)
}

///|
fn RelayCore::abort_downstream_relayed_fetch(
  self : RelayCore,
  job : UpstreamFetchJob,
  cancel_upstream : Bool,
) -> Unit {
  if job.closed {
    return
  }
  self.cancel_downstream_fetch_request(job)
  self.abort_upstream_fetch_job(job, cancel_upstream)
}

///|
/// Send buffered upstream frames downstream in order, then finish the FETCH
/// once the upstream FIN was observed and the queue is drained.
fn RelayCore::flush_upstream_fetch_job(
  self : RelayCore,
  job : UpstreamFetchJob,
) -> Unit {
  if job.closed ||
    job.finished ||
    !job.downstream_accepted ||
    !job.downstream_stream_open {
    return
  }
  let conn = match self.connections.get(job.downstream_connection_id) {
    Some(value) => value
    None => {
      self.abort_upstream_fetch_job(job, true)
      return
    }
  }
  if conn.closing || conn.failed() {
    self.queue_cleanup(conn.id)
    return
  }
  while !job.buffered.is_empty() {
    // Stop flushing while the downstream driver holds backpressure; the
    // frames stay queued and are retried from the relay cycle.
    if conn.operations.backpressured() {
      return
    }
    let frame = job.buffered.remove(0)
    let frame_bytes = upstream_fetch_frame_bytes(frame)
    job.buffered_bytes = if frame_bytes >= job.buffered_bytes {
      0UL
    } else {
      job.buffered_bytes - frame_bytes
    }
    self.buffered_bytes = if frame_bytes >= self.buffered_bytes {
      0UL
    } else {
      self.buffered_bytes - frame_bytes
    }
    self.subtract_connection_buffered_bytes(
      job.downstream_connection_id,
      frame_bytes,
    )
    let result = match frame {
      UpstreamFetchObject(object) =>
        conn.operations.send_fetch_object(job.downstream_request_id, object)
      UpstreamFetchRangeEnd(range_end) =>
        conn.operations.send_fetch_range_end(
          job.downstream_request_id,
          range_end,
        )
    }
    match result {
      Ok(_) => ()
      Err(Driver(_)) => {
        self.queue_cleanup(conn.id)
        return
      }
      Err(Session(error)) => {
        self.record_session_error(conn.id, error)
        self.abort_downstream_relayed_fetch(job, true)
        return
      }
    }
  }
  if !job.finish_requested {
    return
  }
  match conn.operations.finish_fetch(job.downstream_request_id) {
    Ok(_) => {
      job.finished = true
      self.cleanup_upstream_fetch_job(job.id)
    }
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(error)) => {
      self.record_session_error(conn.id, error)
      self.abort_downstream_relayed_fetch(job, true)
    }
  }
}

///|
fn upstream_fetch_frame_will_buffer(job : UpstreamFetchJob) -> Bool {
  !job.downstream_accepted || !job.downstream_stream_open
}

///|
/// Abort a relayed FETCH job whose remaining buffered frames would exceed the
/// per-destination cap after a flush that could not drain them.
fn RelayCore::enforce_upstream_fetch_buffer_cap(
  self : RelayCore,
  job : UpstreamFetchJob,
) -> Unit {
  if !job.closed &&
    !job.finished &&
    (
      job.buffered_bytes > self.config.max_buffered_bytes_per_destination ||
      self.connection_buffered_bytes(job.downstream_connection_id) >
      self.config.max_buffered_bytes_per_connection
    ) {
    self.abort_downstream_relayed_fetch(job, true)
  }
}

///|
fn RelayCore::handle_upstream_fetch_response(
  self : RelayCore,
  publisher : RelayConnection,
  request_id : @session.RequestId,
  response : @protocol.FetchOkMessage,
) -> Unit {
  let job = match self.find_upstream_fetch_by_request(publisher, request_id) {
    Some(value) => value
    None => return
  }
  if job.closed || job.downstream_accepted {
    return
  }
  job.deadline_ms = self.request_wait_deadline()
  let downstream = match self.connections.get(job.downstream_connection_id) {
    Some(value) => value
    None => {
      self.abort_upstream_fetch_job(job, true)
      return
    }
  }
  if downstream.closing || downstream.failed() {
    self.queue_cleanup(downstream.id)
    self.abort_upstream_fetch_job(job, true)
    return
  }
  let hub = match self.tracks.get(job.track_key) {
    Some(value) => value
    None => {
      self.abort_upstream_fetch_job(job, true)
      return
    }
  }
  let adjusted = upstream_fetch_ok_for_downstream(
    response,
    job.downstream_parameters,
    hub,
  )
  match downstream.operations.accept_fetch(job.downstream_token, adjusted) {
    Ok(_) => {
      job.downstream_accepted = true
      self.flush_upstream_fetch_job(job)
    }
    Err(Driver(_)) => {
      self.queue_cleanup(downstream.id)
      self.abort_upstream_fetch_job(job, true)
    }
    Err(Session(error)) => {
      self.record_session_error(downstream.id, error)
      let code = match error {
        InvalidFetchRange | InvalidFilter => 0x11UL
        _ => 0x0UL
      }
      self.reject_fetch(downstream, job.downstream_token, code)
      self.abort_upstream_fetch_job(job, true)
    }
  }
}

///|
fn RelayCore::handle_upstream_fetch_object(
  self : RelayCore,
  publisher : RelayConnection,
  request_id : @session.RequestId,
  object : @protocol.FetchObject,
) -> Unit {
  let job = match self.find_upstream_fetch_by_request(publisher, request_id) {
    Some(value) => value
    None => return
  }
  if job.closed || job.finished {
    return
  }
  job.deadline_ms = self.request_wait_deadline()
  let frame = UpstreamFetchObject(object)
  let bytes = upstream_fetch_frame_bytes(frame)
  if (
      upstream_fetch_frame_will_buffer(job) &&
      buffer_would_exceed(
        job.buffered_bytes,
        bytes,
        self.config.max_buffered_bytes_per_destination,
      )
    ) ||
    buffer_would_exceed(
      self.buffered_bytes,
      bytes,
      self.config.max_buffered_bytes_total,
    ) ||
    buffer_would_exceed(
      self.connection_buffered_bytes(job.downstream_connection_id),
      bytes,
      self.config.max_buffered_bytes_per_connection,
    ) {
    self.abort_downstream_relayed_fetch(job, true)
    return
  }
  match self.tracks.get(job.track_key) {
    Some(hub) =>
      self.cache_put(hub, {
        group_id: object.group_id,
        subgroup_id: object.subgroup_id.unwrap_or(0UL),
        object_id: object.object_id,
        publisher_priority: object.publisher_priority,
        properties: object.properties,
        payload: object.payload,
      })
    None => ()
  }
  job.buffered.push(frame)
  job.buffered_bytes = job.buffered_bytes + bytes
  self.buffered_bytes = self.buffered_bytes + bytes
  self.add_connection_buffered_bytes(job.downstream_connection_id, bytes)
  self.flush_upstream_fetch_job(job)
  self.enforce_upstream_fetch_buffer_cap(job)
}

///|
fn RelayCore::handle_upstream_fetch_range_end(
  self : RelayCore,
  publisher : RelayConnection,
  request_id : @session.RequestId,
  range_end : @protocol.FetchRangeEnd,
) -> Unit {
  let job = match self.find_upstream_fetch_by_request(publisher, request_id) {
    Some(value) => value
    None => return
  }
  if job.closed || job.finished {
    return
  }
  job.deadline_ms = self.request_wait_deadline()
  let frame = UpstreamFetchRangeEnd(range_end)
  let bytes = upstream_fetch_frame_bytes(frame)
  if (
      upstream_fetch_frame_will_buffer(job) &&
      buffer_would_exceed(
        job.buffered_bytes,
        bytes,
        self.config.max_buffered_bytes_per_destination,
      )
    ) ||
    buffer_would_exceed(
      self.buffered_bytes,
      bytes,
      self.config.max_buffered_bytes_total,
    ) ||
    buffer_would_exceed(
      self.connection_buffered_bytes(job.downstream_connection_id),
      bytes,
      self.config.max_buffered_bytes_per_connection,
    ) {
    self.abort_downstream_relayed_fetch(job, true)
    return
  }
  job.buffered.push(frame)
  job.buffered_bytes = job.buffered_bytes + bytes
  self.buffered_bytes = self.buffered_bytes + bytes
  self.add_connection_buffered_bytes(job.downstream_connection_id, bytes)
  self.flush_upstream_fetch_job(job)
  self.enforce_upstream_fetch_buffer_cap(job)
}

///|
fn RelayCore::handle_upstream_fetch_finished(
  self : RelayCore,
  publisher : RelayConnection,
  request_id : @session.RequestId,
) -> Unit {
  let job = match self.find_upstream_fetch_by_request(publisher, request_id) {
    Some(value) => value
    None => return
  }
  if job.closed || job.finished {
    return
  }
  job.deadline_ms = self.request_wait_deadline()
  job.finish_requested = true
  self.flush_upstream_fetch_job(job)
}

///|
/// Expire relayed upstream FETCH jobs that have not made progress within
/// `max_request_wait_ms`. Before downstream acceptance the downstream request
/// is served from cache or rejected with TIMEOUT; after acceptance it is
/// cancelled. The upstream request is always cancelled and every mapping and
/// buffered frame is released.
fn RelayCore::expire_upstream_fetches(self : RelayCore) -> Unit {
  if self.upstream_fetches.is_empty() {
    return
  }
  let now = self.now_ms
  let timeout = @protocol.RequestErrorMessage::{
    code: 0x02UL,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  for job_id in sorted_int64_keys(self.upstream_fetches) {
    guard self.upstream_fetches.get(job_id) is Some(job) else { continue }
    if job.closed {
      continue
    }
    match job.deadline_ms {
      Some(deadline) =>
        if deadline <= now {
          self.cancel_upstream_fetch_request(job)
          self.fail_upstream_fetch_job(job, timeout)
        }
      None => ()
    }
  }
}

///|
fn RelayCore::handle_upstream_fetch_failed(
  self : RelayCore,
  publisher : RelayConnection,
  request_id : @session.RequestId,
  error : @protocol.RequestErrorMessage,
) -> Unit {
  let job = match self.find_upstream_fetch_by_request(publisher, request_id) {
    Some(value) => value
    None => return
  }
  self.fail_upstream_fetch_job(job, error)
}

///|
fn RelayCore::handle_upstream_fetch_reset(
  self : RelayCore,
  publisher : RelayConnection,
  request_id : @session.RequestId,
  code : UInt64,
) -> Unit {
  let job = match self.find_upstream_fetch_by_request(publisher, request_id) {
    Some(value) => value
    None => return
  }
  let error = @protocol.RequestErrorMessage::{
    code,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  self.fail_upstream_fetch_job(job, error)
}

///|
fn RelayCore::handle_upstream_fetch_cancelled(
  self : RelayCore,
  publisher : RelayConnection,
  request_id : @session.RequestId,
  code : UInt64,
) -> Unit {
  let job = match self.find_upstream_fetch_by_request(publisher, request_id) {
    Some(value) => value
    None => return
  }
  let error = @protocol.RequestErrorMessage::{
    code,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  self.fail_upstream_fetch_job(job, error)
}

///|
/// Clean up a relayed FETCH when the downstream request is cancelled or its
/// response stream is reset.
fn RelayCore::handle_downstream_fetch_cancelled(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
) -> Unit {
  let job = match self.find_downstream_fetch_by_request(conn, request_id) {
    Some(value) => value
    None => return
  }
  if job.closed {
    return
  }
  self.cancel_upstream_fetch_request(job)
  self.cleanup_upstream_fetch_job(job.id)
}

///|
fn RelayCore::handle_downstream_fetch_finished(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
) -> Unit {
  match self.find_downstream_fetch_by_request(conn, request_id) {
    Some(job) => if !job.closed { self.cleanup_upstream_fetch_job(job.id) }
    None => ()
  }
}

///|
/// Flush buffered upstream FETCH frames once the downstream FETCH_DATA stream
/// has been opened by the driver.
fn RelayCore::handle_downstream_fetch_stream_opened(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
) -> Unit {
  let job = match self.find_downstream_fetch_by_request(conn, request_id) {
    Some(value) => value
    None => return
  }
  if job.closed ||
    job.downstream_stream_open ||
    job.downstream_connection_id != conn.id {
    return
  }
  job.downstream_stream_open = true
  self.flush_upstream_fetch_job(job)
}

///|
/// Fail relayed FETCH jobs whose publisher connection is being cleaned up.
fn RelayCore::fail_upstream_fetches_for_publisher(
  self : RelayCore,
  conn : RelayConnection,
) -> Unit {
  let job_ids : Array[Int64] = []
  for (_, job_id) in conn.upstream_fetch_jobs {
    job_ids.push(job_id)
  }
  let error = @protocol.RequestErrorMessage::{
    code: 0x0UL,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  for job_id in @moq_core.sorted_int64s(job_ids) {
    match self.upstream_fetches.get(job_id) {
      Some(job) => self.fail_upstream_fetch_job(job, error)
      None => ()
    }
  }
}

///|
/// Fail upstream FETCH jobs issued on one publisher request that is being
/// removed, so the downstream side is not left pending and no Objects from the
/// stale upstream job can be cached after this returns.
fn RelayCore::fail_upstream_fetches_for_publisher_ref(
  self : RelayCore,
  conn : RelayConnection,
  publisher_request_id : @session.RequestId,
  code : UInt64,
  reason : Bytes,
) -> Unit {
  let job_ids : Array[Int64] = []
  for (_, job) in self.upstream_fetches {
    if !job.closed &&
      job.publisher_connection_id == conn.id &&
      job.publisher_request_id == publisher_request_id {
      job_ids.push(job.id)
    }
  }
  let error = @protocol.RequestErrorMessage::{
    code,
    retry_interval: 0UL,
    reason,
    redirect: b"",
  }
  for job_id in @moq_core.sorted_int64s(job_ids) {
    match self.upstream_fetches.get(job_id) {
      Some(job) => self.fail_upstream_fetch_job(job, error)
      None => ()
    }
  }
}

///|
/// Cancel upstream FETCH requests when their downstream connection is being
/// cleaned up.
fn RelayCore::release_downstream_fetches(
  self : RelayCore,
  conn : RelayConnection,
) -> Unit {
  let job_ids : Array[Int64] = []
  for (_, job_id) in conn.downstream_fetch_jobs {
    job_ids.push(job_id)
  }
  for job_id in @moq_core.sorted_int64s(job_ids) {
    match self.upstream_fetches.get(job_id) {
      Some(job) =>
        if !job.closed {
          self.cancel_upstream_fetch_request(job)
          self.cleanup_upstream_fetch_job(job.id)
        }
      None => ()
    }
  }
}
