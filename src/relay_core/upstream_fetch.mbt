///|
/// Whether a parameter is restricted to the Draft 22 FETCH scope and may be
/// forwarded unchanged on an upstream FETCH. LOCATION_FILTER (0x21) is
/// rebuilt by `Session::fetch_track` from the request bounds, and
/// FILL_PARAMETERS / FORWARD / RENDEZVOUS_TIMEOUT are never valid on FETCH.
fn upstream_fetch_parameter_allowed(
  parameter : @protocol.MessageParameter,
) -> Bool {
  match parameter {
    AuthorizationToken(_)
    | FillTimeout(_)
    | SubscriberPriority(_)
    | GroupOrder(_)
    | SubgroupFilter(_)
    | ObjectIdFilter(_)
    | PriorityFilter(_)
    | ObjectPropertyFilter(_)
    | IncludeProperties(_) => true
    _ => false
  }
}

///|
fn upstream_fetch_parameters(
  parameters : Array[@protocol.MessageParameter],
) -> Array[@protocol.MessageParameter] {
  let result : Array[@protocol.MessageParameter] = []
  for parameter in parameters {
    match parameter {
      AuthorizationToken(token) =>
        match forwardable_auth_token(token) {
          Some(value) => result.push(value)
          None => ()
        }
      _ =>
        if upstream_fetch_parameter_allowed(parameter) {
          result.push(parameter)
        }
    }
  }
  result
}

///|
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
  match hub.largest_object {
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
fn upstream_fetch_ok_for_downstream(
  response : @protocol.FetchOkMessage,
  parameters : Array[@protocol.MessageParameter],
  hub : HubTrack,
) -> @protocol.FetchOkMessage {
  let end_of_track : Byte = if response.end_of_track != 1 ||
    hub.publishers.length() > 1 {
    0
  } else {
    match hub.largest_object {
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
    let valid = match publisher_source_for_request(conn, source.request_id) {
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
fn RelayCore::start_upstream_fetch(
  self : RelayCore,
  conn : RelayConnection,
  token : @session.InboundRequest,
  hub : HubTrack,
  key : String,
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
  parameters : Array[@protocol.MessageParameter],
  fill_timeout_ms : UInt64?,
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
    let source_info = match
      publisher_source_for_request(publisher, source.request_id) {
      Some(reference) =>
        if reference.track_key == key {
          Some(reference)
        } else {
          None
        }
      None => None
    }
    let source_info = match source_info {
      Some(value) => value
      None => continue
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
        let fill_timeout_deadline_ms = match fill_timeout_ms {
          Some(milliseconds) => {
            let effective = if self.config.max_request_wait_ms > 0UL &&
              milliseconds > self.config.max_request_wait_ms {
              self.config.max_request_wait_ms
            } else {
              milliseconds
            }
            Some(@primitives.deadline_after(self.now_ms, effective))
          }
          None => None
        }
        let cache_duration_ms = source_info.cache_duration_ms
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
          fill_timeout_deadline_ms,
          fill_timed_out: false,
          cache_duration_ms,
          downstream_end_location: None,
          last_sent_location: None,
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
          Some(value) => {
            self.purge_expired_cache(value)
            !value.cache
            .range_objects(
              job.downstream_start,
              job.downstream_end,
              fetch_group_order_descending(job.downstream_parameters),
            )
            .is_empty()
          }
          None => false
        }
        if serve_cached {
          let gap_kind : @protocol.FetchRangeKind = match
            fill_timeout_ms_parameter(job.downstream_parameters) {
            Some(_) => EndOfTimedOutRange
            None => EndOfUnknownRange
          }
          match hub {
            Some(value) =>
              self.serve_cached_peer_fetch(
                downstream,
                job.downstream_token,
                value,
                job.track_key,
                { start: job.downstream_start, end: job.downstream_end, },
                job.downstream_parameters,
                gap_kind~,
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
fn RelayCore::release_upstream_fetch_bytes(
  self : RelayCore,
  job : UpstreamFetchJob,
  bytes : UInt64,
) -> Unit {
  job.buffered_bytes = if bytes >= job.buffered_bytes {
    0UL
  } else {
    job.buffered_bytes - bytes
  }
  self.buffered_bytes = if bytes >= self.buffered_bytes {
    0UL
  } else {
    self.buffered_bytes - bytes
  }
  self.subtract_connection_buffered_bytes(job.downstream_connection_id, bytes)
}

///|
/// Removes the next buffered upstream frame. Upstream Objects whose
/// MAX_CACHE_DURATION elapsed become one Unknown range marker at the last
/// expired Object's location.
fn RelayCore::next_upstream_fetch_frame(
  self : RelayCore,
  job : UpstreamFetchJob,
) -> UpstreamFetchFrame? {
  if job.buffered.is_empty() {
    return None
  }
  let now = self.now_ms
  let first = job.buffered[0]
  match first {
    UpstreamFetchObject(object, expires_at) =>
      match expires_at {
        Some(deadline) =>
          if deadline <= now {
            let mut last_group = object.group_id
            let mut last_object = object.object_id
            let mut bytes = 0UL
            while !job.buffered.is_empty() {
              match job.buffered[0] {
                UpstreamFetchObject(candidate, candidate_expires) =>
                  match candidate_expires {
                    Some(candidate_deadline) =>
                      if candidate_deadline <= now {
                        bytes = bytes +
                          upstream_fetch_frame_bytes(job.buffered[0])
                        last_group = candidate.group_id
                        last_object = candidate.object_id
                        ignore(job.buffered.remove(0))
                      } else {
                        break
                      }
                    None => break
                  }
                _ => break
              }
            }
            self.release_upstream_fetch_bytes(job, bytes)
            Some(
              UpstreamFetchRangeEnd({
                group_id: last_group,
                object_id: last_object,
                kind: EndOfUnknownRange,
              }),
            )
          } else {
            let frame = job.buffered.remove(0)
            self.release_upstream_fetch_bytes(
              job,
              upstream_fetch_frame_bytes(frame),
            )
            Some(frame)
          }
        None => {
          let frame = job.buffered.remove(0)
          self.release_upstream_fetch_bytes(
            job,
            upstream_fetch_frame_bytes(frame),
          )
          Some(frame)
        }
      }
    _ => {
      let frame = job.buffered.remove(0)
      self.release_upstream_fetch_bytes(job, upstream_fetch_frame_bytes(frame))
      Some(frame)
    }
  }
}

///|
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
    if conn.operations.backpressured() {
      return
    }
    let frame = match self.next_upstream_fetch_frame(job) {
      Some(value) => value
      None => break
    }
    match frame {
      UpstreamFetchObject(object, _) =>
        job.last_sent_location = Some((object.group_id, object.object_id))
      UpstreamFetchRangeEnd(range_end) =>
        job.last_sent_location = Some((range_end.group_id, range_end.object_id))
    }
    let result = match frame {
      UpstreamFetchObject(object, _) =>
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
  if job.fill_timed_out {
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
  if relay_has_unknown_mandatory_track_property(response.track_properties) ||
    relay_has_unknown_mandatory_track_property(hub.properties) {
    self.reject_fetch_with_error(
      downstream,
      job.downstream_token,
      @protocol.RequestErrorMessage::unsupported_extension(),
    )
    self.cancel_upstream_fetch_request(job)
    self.cleanup_upstream_fetch_job(job.id)
    return
  }
  let adjusted = upstream_fetch_ok_for_downstream(
    response,
    job.downstream_parameters,
    hub,
  )
  if !response.track_properties.is_empty() {
    job.cache_duration_ms = max_cache_duration_ms(response.track_properties)
  }
  match downstream.operations.accept_fetch(job.downstream_token, adjusted) {
    Ok(_) => {
      job.downstream_accepted = true
      job.downstream_end_location = Some(adjusted.end_location)
      self.flush_upstream_fetch_job(job)
    }
    Err(Driver(_)) => {
      self.queue_cleanup(downstream.id)
      self.abort_upstream_fetch_job(job, true)
    }
    Err(Session(error)) => {
      self.record_session_error(downstream.id, error)
      let code = match error {
        InvalidFetchRange | InvalidFilter =>
          @protocol.request_error_invalid_range
        _ => @protocol.request_error_internal_error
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
  if job.fill_timed_out {
    return
  }
  job.deadline_ms = self.request_wait_deadline()
  let expires_at_ms = match job.cache_duration_ms {
    Some(ms) => Some(@primitives.deadline_after(self.now_ms, ms))
    None => None
  }
  let frame = UpstreamFetchObject(object, expires_at_ms)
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
    Some(hub) => {
      let outcome = self.cache_put(
        hub,
        {
          group_id: object.group_id,
          subgroup_id: object.subgroup_id,
          object_id: object.object_id,
          publisher_priority: object.publisher_priority,
          properties: object.properties,
          payload: object.payload,
          expires_at_ms: None,
          datagram: object.datagram_forwarding,
        },
        job.cache_duration_ms,
      )
      match outcome {
        Malformed => {
          self.handle_malformed_track_for_job(job)
          return
        }
        Stored | Rejected => ()
      }
    }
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
  if job.fill_timed_out {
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
  if job.fill_timed_out {
    return
  }
  job.deadline_ms = self.request_wait_deadline()
  job.finish_requested = true
  self.flush_upstream_fetch_job(job)
}

///|
fn fetch_location_later_in_traversal(
  left : (UInt64, UInt64),
  right : (UInt64, UInt64),
  descending_groups : Bool,
) -> Bool {
  if left.0 != right.0 {
    if descending_groups {
      left.0 < right.0
    } else {
      left.0 > right.0
    }
  } else {
    left.1 > right.1
  }
}

///|
fn fetch_location_before_in_traversal(
  left : (UInt64, UInt64),
  right : (UInt64, UInt64),
  descending_groups : Bool,
) -> Bool {
  if left.0 != right.0 {
    if descending_groups {
      left.0 > right.0
    } else {
      left.0 < right.0
    }
  } else {
    left.1 < right.1
  }
}

///|
fn upstream_fetch_last_location(
  job : UpstreamFetchJob,
  descending_groups : Bool,
) -> (UInt64, UInt64)? {
  let mut result = job.last_sent_location
  for frame in job.buffered {
    let location = match frame {
      UpstreamFetchObject(object, _) => (object.group_id, object.object_id)
      UpstreamFetchRangeEnd(range_end) =>
        (range_end.group_id, range_end.object_id)
    }
    result = match result {
      None => Some(location)
      Some(current) =>
        if fetch_location_later_in_traversal(
            location, current, descending_groups,
          ) {
          Some(location)
        } else {
          Some(current)
        }
    }
  }
  result
}

///|
/// Ends a relayed FETCH whose FILL_TIMEOUT elapsed. Already accepted response
/// streams finish with a Timed-Out range marker for the remaining range; a
/// response not yet accepted is served from cache with Timed-Out gaps when the
/// Largest Object permits, otherwise rejected as TIMEOUT.
fn RelayCore::expire_upstream_fetch_fill_timeout(
  self : RelayCore,
  job : UpstreamFetchJob,
) -> Unit {
  if job.closed {
    return
  }
  job.fill_timed_out = true
  self.cancel_upstream_fetch_request(job)
  if job.downstream_accepted {
    let hub = self.tracks.get(job.track_key)
    let end_location = match job.downstream_end_location {
      Some(value) => Some(value)
      None =>
        match hub {
          Some(value) =>
            clamp_fetch_end_location(
              job.downstream_start,
              job.downstream_end,
              value.largest_object,
            )
          None => None
        }
    }
    match end_location {
      Some(end) => {
        let descending = fetch_group_order_descending(job.downstream_parameters)
        let descending_groups = descending &&
          end.group > job.downstream_start.group
        let last = upstream_fetch_last_location(job, descending_groups)
        let exclusive_end = fetch_internal_end(end)
        let (_, traversal_last) = fetch_traversal_bounds(
          job.downstream_start,
          exclusive_end,
          descending,
        )
        let target = (traversal_last.group, traversal_last.object)
        let need_marker = match last {
          None => true
          Some(location) =>
            fetch_location_before_in_traversal(
              location, target, descending_groups,
            )
        }
        if need_marker {
          let frame = UpstreamFetchRangeEnd({
            group_id: traversal_last.group,
            object_id: traversal_last.object,
            kind: EndOfTimedOutRange,
          })
          let bytes = upstream_fetch_frame_bytes(frame)
          job.buffered.push(frame)
          job.buffered_bytes = job.buffered_bytes + bytes
          self.buffered_bytes = self.buffered_bytes + bytes
          self.add_connection_buffered_bytes(
            job.downstream_connection_id,
            bytes,
          )
        }
      }
      None => ()
    }
    job.finish_requested = true
    self.flush_upstream_fetch_job(job)
    return
  }
  let hub = self.tracks.get(job.track_key)
  let can_serve = match hub {
    Some(value) => {
      self.purge_expired_cache(value)
      clamp_fetch_end_location(
        job.downstream_start,
        job.downstream_end,
        value.largest_object,
      )
      is Some(_)
    }
    None => false
  }
  if can_serve {
    match self.connections.get(job.downstream_connection_id) {
      Some(downstream) =>
        if !downstream.closing && !downstream.failed() {
          match hub {
            Some(value) =>
              self.serve_cached_peer_fetch(
                downstream,
                job.downstream_token,
                value,
                job.track_key,
                { start: job.downstream_start, end: job.downstream_end, },
                job.downstream_parameters,
                gap_kind=EndOfTimedOutRange,
              )
            None => ()
          }
        }
      None => ()
    }
    self.cleanup_upstream_fetch_job(job.id)
  } else {
    let error = @protocol.RequestErrorMessage::new(
      @protocol.request_error_timeout,
    )
    self.fail_upstream_fetch_job(job, error)
  }
}

///|
fn RelayCore::expire_upstream_fetches(self : RelayCore) -> Unit {
  if self.upstream_fetches.is_empty() {
    return
  }
  let now = self.now_ms
  for job_id in sorted_int64_keys(self.upstream_fetches) {
    guard self.upstream_fetches.get(job_id) is Some(job) else { continue }
    if job.closed {
      continue
    }
    if job.fill_timed_out {
      continue
    }
    match job.fill_timeout_deadline_ms {
      Some(deadline) =>
        if deadline <= now {
          self.expire_upstream_fetch_fill_timeout(job)
          continue
        }
      None => ()
    }
    match job.deadline_ms {
      Some(deadline) =>
        if deadline <= now {
          self.expire_upstream_fetch_fill_timeout(job)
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
  if job.fill_timed_out {
    return
  }
  if error.code == @protocol.request_error_malformed_track {
    self.handle_malformed_track_for_job(job)
    return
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
  if job.fill_timed_out {
    return
  }
  if code == @protocol.stream_reset_malformed_track {
    self.handle_malformed_track_for_job(job)
    return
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
  if job.fill_timed_out {
    return
  }
  if code == @protocol.stream_reset_malformed_track {
    self.handle_malformed_track_for_job(job)
    return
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
fn RelayCore::fail_upstream_fetches_for_publisher(
  self : RelayCore,
  conn : RelayConnection,
) -> Unit {
  let job_ids : Array[Int64] = []
  for (_, job_id) in conn.upstream_fetch_jobs {
    job_ids.push(job_id)
  }
  let error = @protocol.RequestErrorMessage::internal_error()
  for job_id in @primitives.sorted_int64s(job_ids) {
    match self.upstream_fetches.get(job_id) {
      Some(job) => self.fail_upstream_fetch_job(job, error)
      None => ()
    }
  }
}

///|
/// Draft 22 §12.4 PUBLISH_DONE codes and §12.3 REQUEST_ERROR codes are
/// different code spaces. A relayed FETCH job failed because its upstream
/// publisher/subscription ended must not forward the PUBLISH_DONE code as a
/// REQUEST_ERROR code.
fn request_error_code_for_publish_done(code : UInt64) -> UInt64 {
  if code == @protocol.publish_done_internal_error {
    @protocol.request_error_internal_error
  } else if code == @protocol.publish_done_unauthorized {
    @protocol.request_error_unauthorized
  } else if code == @protocol.publish_done_track_ended {
    @protocol.request_error_does_not_exist
  } else if code == @protocol.publish_done_going_away {
    @protocol.request_error_going_away
  } else if code == @protocol.publish_done_too_far_behind {
    @protocol.request_error_does_not_exist
  } else if code == @protocol.publish_done_expired {
    @protocol.request_error_expired_auth_token
  } else if code == @protocol.publish_done_update_failed {
    @protocol.request_error_internal_error
  } else if code == @protocol.publish_done_excessive_load {
    @protocol.request_error_excessive_load
  } else if code == @protocol.publish_done_malformed_track {
    @protocol.request_error_malformed_track
  } else {
    @protocol.request_error_internal_error
  }
}

///|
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
    code: request_error_code_for_publish_done(code),
    retry_interval: 0UL,
    reason,
    redirect: b"",
  }
  for job_id in @primitives.sorted_int64s(job_ids) {
    match self.upstream_fetches.get(job_id) {
      Some(job) => self.fail_upstream_fetch_job(job, error)
      None => ()
    }
  }
}

///|
fn RelayCore::release_downstream_fetches(
  self : RelayCore,
  conn : RelayConnection,
) -> Unit {
  let job_ids : Array[Int64] = []
  for (_, job_id) in conn.downstream_fetch_jobs {
    job_ids.push(job_id)
  }
  for job_id in @primitives.sorted_int64s(job_ids) {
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
