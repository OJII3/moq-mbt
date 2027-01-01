///|
priv enum FetchEmission {
  FetchEmissionObject(CachedObject)
  FetchEmissionRangeEnd(@protocol.FetchRangeEnd)
}

///|
priv struct FetchResponseJob {
  emissions : Array[FetchEmission]
  mut next : Int32
  mut buffered_bytes : UInt64
  mut stream_open : Bool
  mut stream_open_deadline_ms : UInt64?
  order : @protocol.FetchGroupOrder
}

///|
fn fetch_emission_bytes(emission : FetchEmission) -> UInt64 {
  match emission {
    FetchEmissionObject(object) =>
      frame_buffer_overhead_bytes +
      object.properties.length().to_uint64() +
      object.payload.length().to_uint64()
    FetchEmissionRangeEnd(_) => frame_buffer_overhead_bytes
  }
}

///|
fn fetch_emissions_bytes(emissions : Array[FetchEmission]) -> UInt64 {
  let mut total = 0UL
  for emission in emissions {
    total = total + fetch_emission_bytes(emission)
  }
  total
}

///|
fn RelayCore::release_fetch_emission_bytes(
  self : RelayCore,
  conn : RelayConnection,
  job : FetchResponseJob,
  bytes : UInt64,
) -> Unit {
  job.buffered_bytes = if bytes >= job.buffered_bytes {
    0UL
  } else {
    job.buffered_bytes - bytes
  }
  conn.fetch_response_bytes = if bytes >= conn.fetch_response_bytes {
    0UL
  } else {
    conn.fetch_response_bytes - bytes
  }
  self.subtract_connection_buffered_bytes(conn.id, bytes)
  self.subtract_buffered_bytes(bytes)
}

///|
/// Consumes the next queued emission. Objects whose MAX_CACHE_DURATION has
/// elapsed become one Unknown range marker at the last expired Object's
/// location instead of being sent.
fn RelayCore::consume_next_fetch_emission(
  self : RelayCore,
  conn : RelayConnection,
  job : FetchResponseJob,
) -> FetchEmission? {
  if job.next >= job.emissions.length() {
    return None
  }
  let now = self.now_ms
  let first = job.emissions[job.next]
  match first {
    FetchEmissionObject(object) =>
      match object.expires_at_ms {
        Some(deadline) =>
          if deadline <= now {
            let mut last_group = object.group_id
            let mut last_object = object.object_id
            let mut bytes = 0UL
            while job.next < job.emissions.length() {
              match job.emissions[job.next] {
                FetchEmissionObject(candidate) =>
                  match candidate.expires_at_ms {
                    Some(candidate_deadline) =>
                      if candidate_deadline <= now {
                        bytes = bytes +
                          fetch_emission_bytes(job.emissions[job.next])
                        last_group = candidate.group_id
                        last_object = candidate.object_id
                        job.next = job.next + 1
                      } else {
                        break
                      }
                    None => break
                  }
                _ => break
              }
            }
            self.release_fetch_emission_bytes(conn, job, bytes)
            Some(
              FetchEmissionRangeEnd({
                group_id: last_group,
                object_id: last_object,
                kind: EndOfUnknownRange,
              }),
            )
          } else {
            job.next = job.next + 1
            let bytes = fetch_emission_bytes(first)
            self.release_fetch_emission_bytes(conn, job, bytes)
            Some(first)
          }
        None => {
          job.next = job.next + 1
          let bytes = fetch_emission_bytes(first)
          self.release_fetch_emission_bytes(conn, job, bytes)
          Some(first)
        }
      }
    _ => {
      job.next = job.next + 1
      let bytes = fetch_emission_bytes(first)
      self.release_fetch_emission_bytes(conn, job, bytes)
      Some(first)
    }
  }
}

///|
fn RelayCore::drop_fetch_response(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
) -> Unit {
  match conn.fill_request_links.get(request_id) {
    Some(link_id) =>
      match conn.links_by_id.get(link_id) {
        Some(link) => link.scheduler.remove_request(request_id)
        None => ()
      }
    None => ()
  }
  match conn.fetch_responses.remove_and_get(request_id) {
    Some(job) => {
      let bytes = job.buffered_bytes
      conn.fetch_response_bytes = if bytes >= conn.fetch_response_bytes {
        0UL
      } else {
        conn.fetch_response_bytes - bytes
      }
      self.subtract_connection_buffered_bytes(conn.id, bytes)
      self.subtract_buffered_bytes(bytes)
      job.buffered_bytes = 0UL
    }
    None => ()
  }
}

///|
fn RelayCore::fetch_response_would_exceed(
  self : RelayCore,
  conn : RelayConnection,
  bytes : UInt64,
) -> Bool {
  buffer_would_exceed(
    conn.fetch_response_bytes,
    bytes,
    self.config.max_fetch_response_bytes,
  ) ||
  buffer_would_exceed(
    conn.buffered_bytes,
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
fn RelayCore::enqueue_fetch_response(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
  emissions : Array[FetchEmission],
  order : @protocol.FetchGroupOrder,
) -> Bool {
  let bytes = fetch_emissions_bytes(emissions)
  self.drop_fetch_response(conn, request_id)
  if self.fetch_response_would_exceed(conn, bytes) {
    return false
  }
  conn.fetch_responses[request_id] = {
    emissions,
    next: 0,
    buffered_bytes: bytes,
    stream_open: false,
    stream_open_deadline_ms: self.request_wait_deadline(),
    order,
  }
  conn.fetch_response_bytes = conn.fetch_response_bytes + bytes
  conn.buffered_bytes = conn.buffered_bytes + bytes
  self.buffered_bytes = self.buffered_bytes + bytes
  if conn.fill_request_links.contains(request_id) {
    self.schedule_fill_emissions(conn, request_id)
  } else {
    self.flush_fetch_response(conn, request_id)
  }
  true
}

///|
fn fetch_emission_schedule_keys(
  emission : FetchEmission,
) -> (UInt64, UInt64?, UInt64, Byte) {
  match emission {
    FetchEmissionObject(object) =>
      (
        object.group_id,
        object.subgroup_id,
        object.object_id,
        object.publisher_priority,
      )
    FetchEmissionRangeEnd(range_end) =>
      (
        range_end.group_id,
        None,
        range_end.object_id,
        @protocol.default_priority,
      )
  }
}

///|
fn RelayCore::push_next_fill_emission_item(
  self : RelayCore,
  conn : RelayConnection,
  link : SubscriberLink,
  request_id : @session.RequestId,
) -> Unit {
  ignore(self)
  let job = match conn.fetch_responses.get(request_id) {
    Some(job) => job
    None => return
  }
  if job.next >= job.emissions.length() {
    return
  }
  let (group_id, subgroup_id, object_id, publisher_priority) = fetch_emission_schedule_keys(
    job.emissions[job.next],
  )
  let expires_at_ms = match job.emissions[job.next] {
    FetchEmissionObject(object) => object.expires_at_ms
    _ => None
  }
  self.push_schedule_item(link, {
    kind: FillEmissionItem,
    link_id: link.id,
    target_id: 0L,
    request_id: Some(request_id),
    source_connection_id: conn.id,
    subscriber_priority: link.subscriber_priority,
    publisher_priority,
    group_id,
    subgroup_id,
    object_id,
    fill: true,
    fill_order_differs: job.order != link.group_order,
    order: job.order,
    frame: None,
    datagram: None,
    bytes: 0UL,
    expires_at_ms,
    seq: 0UL,
    order_seq: 0UL,
  })
}

///|
fn RelayCore::schedule_fill_emissions(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
) -> Unit {
  match conn.fill_request_links.get(request_id) {
    Some(link_id) =>
      match conn.links_by_id.get(link_id) {
        Some(link) => {
          self.push_next_fill_emission_item(conn, link, request_id)
          self.flush_connection_links(conn)
        }
        None => ()
      }
    None => ()
  }
}

///|
priv enum FetchEmissionSendResult {
  SentMore
  SentLast
  Failed
  Idle
}

///|
fn RelayCore::send_next_fetch_emission(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
) -> FetchEmissionSendResult {
  let job = match conn.fetch_responses.get(request_id) {
    Some(job) => job
    None => return Failed
  }
  if !job.stream_open || job.next >= job.emissions.length() {
    return Idle
  }
  let emission = match self.consume_next_fetch_emission(conn, job) {
    Some(value) => value
    None => return Idle
  }
  let result = match emission {
    FetchEmissionObject(object) =>
      conn.operations.send_fetch_object(request_id, {
        group_id: object.group_id,
        subgroup_id: object.subgroup_id,
        object_id: object.object_id,
        publisher_priority: object.publisher_priority,
        datagram_forwarding: object.datagram,
        properties: object.properties,
        payload: object.payload,
      })
    FetchEmissionRangeEnd(range_end) =>
      conn.operations.send_fetch_range_end(request_id, range_end)
  }
  match result {
    Ok(_) => ()
    Err(Driver(_)) => {
      self.drop_fetch_response(conn, request_id)
      self.queue_cleanup(conn.id)
      return Failed
    }
    Err(Session(error)) => self.record_session_error(conn.id, error)
  }
  if conn.closing || conn.failed() {
    return Failed
  }
  if job.next < job.emissions.length() {
    SentMore
  } else {
    SentLast
  }
}

///|
fn RelayCore::complete_fill_fetch_response(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
) -> Unit {
  let job = match conn.fetch_responses.get(request_id) {
    Some(job) => job
    None => return
  }
  if !job.stream_open || job.next < job.emissions.length() {
    return
  }
  if conn.operations.backpressured() {
    return
  }
  match conn.operations.finish_fetch(request_id) {
    Ok(_) => self.drop_fetch_response(conn, request_id)
    Err(Driver(_)) => {
      self.drop_fetch_response(conn, request_id)
      self.queue_cleanup(conn.id)
    }
    Err(Session(error)) => {
      self.record_session_error(conn.id, error)
      self.drop_fetch_response(conn, request_id)
    }
  }
}

///|
fn RelayCore::flush_fetch_response(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
) -> Unit {
  if conn.closing || conn.failed() {
    return
  }
  if conn.fill_request_links.contains(request_id) {
    self.flush_connection_links(conn)
    self.complete_fill_fetch_response(conn, request_id)
    return
  }
  let job = match conn.fetch_responses.get(request_id) {
    Some(job) => job
    None => return
  }
  if !job.stream_open {
    return
  }
  while job.next < job.emissions.length() {
    if conn.operations.backpressured() {
      return
    }
    let emission = match self.consume_next_fetch_emission(conn, job) {
      Some(value) => value
      None => break
    }
    let result = match emission {
      FetchEmissionObject(object) =>
        conn.operations.send_fetch_object(request_id, {
          group_id: object.group_id,
          subgroup_id: object.subgroup_id,
          object_id: object.object_id,
          publisher_priority: object.publisher_priority,
          datagram_forwarding: object.datagram,
          properties: object.properties,
          payload: object.payload,
        })
      FetchEmissionRangeEnd(range_end) =>
        conn.operations.send_fetch_range_end(request_id, range_end)
    }
    match result {
      Ok(_) => ()
      Err(Driver(_)) => {
        self.drop_fetch_response(conn, request_id)
        self.queue_cleanup(conn.id)
        return
      }
      Err(Session(error)) => self.record_session_error(conn.id, error)
    }
    if conn.closing || conn.failed() {
      return
    }
  }
  if conn.operations.backpressured() {
    return
  }
  match conn.operations.finish_fetch(request_id) {
    Ok(_) => self.drop_fetch_response(conn, request_id)
    Err(Driver(_)) => {
      self.drop_fetch_response(conn, request_id)
      self.queue_cleanup(conn.id)
    }
    Err(Session(error)) => {
      self.record_session_error(conn.id, error)
      self.drop_fetch_response(conn, request_id)
      self.finish_fill_for_request(conn, request_id)
    }
  }
}

///|
fn RelayCore::finish_fetch_without_response(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
) -> Unit {
  match conn.operations.finish_fetch(request_id) {
    Ok(_) => ()
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(error)) => {
      self.record_session_error(conn.id, error)
      self.finish_fill_for_request(conn, request_id)
    }
  }
}

///|
/// Draft 22 §3.4.1 signals a fill failure by resetting the stream; an empty
/// FIN would report the range as complete. Resetting a fill fetch stream
/// leaves its subscription alive.
fn RelayCore::abort_fill_fetch(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
  code : UInt64,
) -> Unit {
  match conn.operations.abort_fetch(request_id, code) {
    Ok(_) => self.finish_fill_for_request(conn, request_id)
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(error)) => {
      self.record_session_error(conn.id, error)
      self.finish_fetch_without_response(conn, request_id)
    }
  }
}

///|
fn fetch_inclusive_end(
  end : @protocol.FetchLocation,
) -> @protocol.FetchLocation {
  {
    group: end.group,
    object: if end.object == 0UL {
      0xffffffffffffffffUL
    } else {
      end.object - 1UL
    },
  }
}

///|
fn fetch_internal_end(
  inclusive : @protocol.FetchLocation,
) -> @protocol.FetchLocation {
  {
    group: inclusive.group,
    object: if inclusive.object == 0xffffffffffffffffUL {
      0UL
    } else {
      inclusive.object + 1UL
    },
  }
}

///|
fn fetch_range_valid(
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
) -> Bool {
  if end.group < start.group {
    return false
  }
  if end.group == start.group && end.object != 0UL && start.object >= end.object {
    return false
  }
  true
}

///|
fn clamp_fetch_end_location(
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
  largest : (UInt64, UInt64)?,
) -> @protocol.FetchLocation? {
  let requested = fetch_inclusive_end(end)
  let largest = match largest {
    Some((group, object)) => (group, object)
    None => return None
  }
  let largest_group = largest.0
  let largest_object = largest.1
  if largest_group < start.group ||
    (largest_group == start.group && largest_object < start.object) {
    return None
  }
  if largest_group < requested.group ||
    (largest_group == requested.group && largest_object < requested.object) {
    return Some({ group: largest_group, object: largest_object, })
  }
  Some(requested)
}

///|
fn fetch_traversal_bounds(
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
  descending : Bool,
) -> (@protocol.FetchLocation, @protocol.FetchLocation) {
  let end_last = if end.object == 0UL {
    0xffffffffffffffffUL
  } else {
    end.object - 1UL
  }
  if descending && end.group > start.group {
    (
      { group: end.group, object: 0UL, },
      { group: start.group, object: 0xffffffffffffffffUL, },
    )
  } else {
    (start, { group: end.group, object: end_last, })
  }
}

///|
fn fetch_predecessor(
  location : @protocol.FetchLocation,
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
  descending : Bool,
) -> @protocol.FetchLocation? {
  let end_last = if end.object == 0UL {
    0xffffffffffffffffUL
  } else {
    end.object - 1UL
  }
  if descending && end.group > start.group {
    if location.group == end.group {
      if location.object == 0UL {
        return None
      }
      return Some({ group: location.group, object: location.object - 1UL, })
    }
    if location.group == start.group && location.object == start.object {
      let next_group = location.group + 1UL
      if next_group == end.group {
        return Some({ group: end.group, object: end_last, })
      }
      return Some({ group: next_group, object: 0xffffffffffffffffUL, })
    }
    if location.object > 0UL {
      return Some({ group: location.group, object: location.object - 1UL, })
    }
    let previous_group = location.group + 1UL
    if previous_group == end.group {
      return Some({ group: end.group, object: end_last, })
    }
    return Some({ group: previous_group, object: 0xffffffffffffffffUL, })
  }
  if location.group == start.group && location.object == start.object {
    return None
  }
  if location.object > 0UL {
    return Some({ group: location.group, object: location.object - 1UL, })
  }
  if location.group == 0UL {
    return None
  }
  Some({ group: location.group - 1UL, object: 0xffffffffffffffffUL, })
}

///|
fn plan_fetch_range(
  objects : Array[CachedObject],
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
  descending : Bool,
  gap_kind : @protocol.FetchRangeKind,
) -> Array[FetchEmission] {
  let result : Array[FetchEmission] = []
  if !fetch_range_valid(start, end) {
    return result
  }
  if objects.is_empty() {
    let (_, last) = fetch_traversal_bounds(start, end, descending)
    result.push(
      FetchEmissionRangeEnd({
        group_id: last.group,
        object_id: last.object,
        kind: gap_kind,
      }),
    )
    return result
  }
  let ordered = objects.copy()
  sort_objects_for_fetch(ordered, descending)
  let (first, last) = fetch_traversal_bounds(start, end, descending)
  let mut previous : @protocol.FetchLocation? = None
  let mut first_object = true
  for object in ordered {
    let location = @protocol.FetchLocation::{
      group: object.group_id,
      object: object.object_id,
    }
    let marker = if first_object {
      if location.group != first.group || location.object != first.object {
        fetch_predecessor(location, start, end, descending)
      } else {
        None
      }
    } else {
      match fetch_predecessor(location, start, end, descending) {
        Some(pred) =>
          match previous {
            Some(prev) =>
              if pred.group != prev.group || pred.object != prev.object {
                Some(pred)
              } else {
                None
              }
            None => None
          }
        None => None
      }
    }
    match marker {
      Some(location) =>
        result.push(
          FetchEmissionRangeEnd({
            group_id: location.group,
            object_id: location.object,
            kind: gap_kind,
          }),
        )
      None => ()
    }
    result.push(FetchEmissionObject(object))
    previous = Some(location)
    first_object = false
  }
  match previous {
    None =>
      result.push(
        FetchEmissionRangeEnd({
          group_id: last.group,
          object_id: last.object,
          kind: gap_kind,
        }),
      )
    Some(location) =>
      if location.group != last.group || location.object != last.object {
        result.push(
          FetchEmissionRangeEnd({
            group_id: last.group,
            object_id: last.object,
            kind: gap_kind,
          }),
        )
      }
  }
  result
}

///|
fn fetch_track_properties(
  hub : HubTrack,
  parameters : Array[@protocol.MessageParameter],
) -> Bytes {
  if @protocol.include_properties_requested(parameters) {
    hub.properties
  } else {
    b""
  }
}

///|
fn fetch_location_filter(
  parameters : Array[@protocol.MessageParameter],
) -> @protocol.LocationFilter {
  for parameter in parameters {
    if parameter is LocationFilter(filter) {
      return filter
    }
  }
  Unfiltered
}

///|
fn largest_object_parameter(
  parameters : Array[@protocol.MessageParameter],
) -> (UInt64, UInt64)? {
  for parameter in parameters {
    if parameter is LargestObject(group_id, object_id) {
      return Some((group_id, object_id))
    }
  }
  None
}

///|
priv struct ResolvedFetchBounds {
  start : @protocol.FetchLocation
  end : @protocol.FetchLocation
}

///|
fn resolve_peer_fetch_bounds(
  parameters : Array[@protocol.MessageParameter],
  bounds : @session.PeerFetchBounds,
  tail : (UInt64, UInt64)?,
  publish_parameters : Array[@protocol.MessageParameter],
) -> ResolvedFetchBounds? {
  match bounds {
    Resolved(start, end) => Some({ start, end, })
    Unresolved =>
      match fetch_location_filter(parameters) {
        RelativeStart(groups_back) => {
          let largest = match tail {
            Some(value) => Some(value)
            None => largest_object_parameter(publish_parameters)
          }
          match largest {
            Some((group_id, object_id)) => {
              let start_group = @primitives.relative_start_group(
                group_id, groups_back,
              )
              if start_group > group_id {
                None
              } else {
                Some({
                  start: { group: start_group, object: 0UL, },
                  end: fetch_internal_end({
                    group: group_id,
                    object: object_id,
                  }),
                })
              }
            }
            None => None
          }
        }
        _ => None
      }
    @session.PeerFetchBounds::.. => None
  }
}

///|
fn RelayCore::serve_cached_peer_fetch(
  self : RelayCore,
  conn : RelayConnection,
  token : @session.InboundRequest,
  hub : HubTrack,
  _key : String,
  bounds : ResolvedFetchBounds,
  parameters : Array[@protocol.MessageParameter],
  gap_kind~ : @protocol.FetchRangeKind,
) -> Unit {
  self.purge_expired_cache(hub)
  let descending = fetch_group_order_descending(parameters)
  let end_location = match
    clamp_fetch_end_location(bounds.start, bounds.end, hub.largest_object) {
    Some(value) => value
    None => {
      self.reject_fetch(conn, token, @protocol.request_error_invalid_range)
      return
    }
  }
  let exclusive_end = fetch_internal_end(end_location)
  let objects = hub.cache.range_objects(bounds.start, exclusive_end, descending)
  let is_tail = match hub.largest_object {
    Some((group_id, object_id)) =>
      group_id == end_location.group && object_id == end_location.object
    None => false
  }
  let end_of_track : Byte = if hub.publishers.is_empty() && is_tail {
    1
  } else {
    0
  }
  let plan = plan_fetch_range(
    objects,
    bounds.start,
    exclusive_end,
    descending,
    gap_kind,
  )
  let plan_bytes = fetch_emissions_bytes(plan)
  if self.fetch_response_would_exceed(conn, plan_bytes) {
    self.reject_fetch(conn, token, @protocol.request_error_excessive_load)
    return
  }
  let response = @protocol.FetchOkMessage::{
    end_of_track,
    end_location,
    parameters: [],
    track_properties: fetch_track_properties(hub, parameters),
  }
  let request_id = token.request_id()
  match conn.operations.accept_fetch(token, response) {
    Ok(_) => ()
    Err(Driver(_)) => {
      self.queue_cleanup(conn.id)
      return
    }
    Err(Session(error)) => {
      self.record_session_error(conn.id, error)
      self.reject_fetch(conn, token, @protocol.request_error_invalid_range)
      return
    }
  }
  ignore(
    self.enqueue_fetch_response(
      conn,
      request_id,
      plan,
      if descending {
        Descending
      } else {
        Ascending
      },
    ),
  )
}

///|
fn RelayCore::handle_peer_fetch(
  self : RelayCore,
  conn : RelayConnection,
  token : @session.InboundRequest,
  track : @protocol.TrackName,
  bounds : @session.PeerFetchBounds,
  parameters : Array[@protocol.MessageParameter],
) -> Unit {
  if track.is_reserved_namespace() ||
    @protocol.parameters_reference_reserved_namespace(parameters) {
    self.reject_fetch(conn, token, @protocol.request_error_does_not_exist)
    return
  }
  let key = track_key(track)
  let hub = match self.tracks.get(key) {
    Some(value) => value
    None => {
      self.reject_fetch(conn, token, @protocol.request_error_invalid_range)
      return
    }
  }
  if relay_has_unknown_mandatory_track_property(hub.properties) {
    self.reject_fetch(
      conn, token, @protocol.request_error_unsupported_extension,
    )
    return
  }
  self.purge_expired_cache(hub)
  let fill_timeout = fill_timeout_ms_parameter(parameters)
  let resolved = match
    resolve_peer_fetch_bounds(
      parameters,
      bounds,
      hub.largest_object,
      hub.parameters,
    ) {
    Some(value) => value
    None => {
      self.reject_fetch(conn, token, @protocol.request_error_invalid_range)
      return
    }
  }
  let healthy_publisher = self.healthy_publisher_for_track(hub, key)
  let skip_upstream = match fill_timeout {
    Some(0UL) => true
    _ => false
  }
  if !skip_upstream &&
    healthy_publisher is Some(_) &&
    fetch_request_needs_upstream(hub, resolved.start, resolved.end, true) {
    if self.upstream_fetches.length().to_uint64() >=
      self.config.max_upstream_fetch_jobs {
      self.reject_fetch(conn, token, @protocol.request_error_excessive_load)
      return
    }
    if self.start_upstream_fetch(
        conn,
        token,
        hub,
        key,
        resolved.start,
        resolved.end,
        parameters,
        fill_timeout,
      ) {
      return
    }
  }
  let gap_kind : @protocol.FetchRangeKind = match fill_timeout {
    Some(_) => EndOfTimedOutRange
    None => EndOfUnknownRange
  }
  self.serve_cached_peer_fetch(
    conn,
    token,
    hub,
    key,
    resolved,
    parameters,
    gap_kind~,
  )
}

///|
fn RelayCore::reject_fetch(
  self : RelayCore,
  conn : RelayConnection,
  token : @session.InboundRequest,
  code : UInt64,
) -> Unit {
  let error = @protocol.RequestErrorMessage::{
    code,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  self.reject_fetch_with_error(conn, token, error)
}

///|
fn RelayCore::reject_fetch_with_error(
  self : RelayCore,
  conn : RelayConnection,
  token : @session.InboundRequest,
  error : @protocol.RequestErrorMessage,
) -> Unit {
  match conn.operations.reject_fetch(token, error) {
    Ok(_) => ()
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(error)) => self.record_session_error(conn.id, error)
  }
}

///|
fn RelayCore::handle_peer_fetch_reset(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
  stream : @session.StreamId,
) -> Unit {
  self.drop_fetch_response(conn, request_id)
  match conn.fill_stream_refs.remove_and_get(stream) {
    Some(entry) => {
      self.drop_fetch_response(conn, entry.request_id)
      match conn.fill_request_links.get(entry.request_id) {
        Some(owner) =>
          if owner == entry.link_id {
            conn.fill_request_links.remove(entry.request_id)
          }
        None => ()
      }
      self.finish_fill_for_link(conn, entry.link_id)
    }
    None =>
      match conn.fill_request_links.remove_and_get(request_id) {
        Some(link_id) => self.finish_fill_for_link(conn, link_id)
        None => ()
      }
  }
}

///|
fn fetch_update_parameters_supported(
  parameters : Array[@protocol.MessageParameter],
) -> Bool {
  for parameter in parameters {
    if !(parameter is AuthorizationToken(_)) &&
      !(parameter is SubscriberPriority(_)) {
      return false
    }
  }
  true
}

///|
fn RelayCore::reject_fetch_update_request(
  self : RelayCore,
  conn : RelayConnection,
  update : @session.InboundRequestUpdate,
  code : UInt64,
) -> Unit {
  let error = @protocol.RequestErrorMessage::{
    code,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  match conn.operations.reject_fetch_update(update, error) {
    Ok(_) => ()
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(error)) => self.record_session_error(conn.id, error)
  }
}

///|
fn RelayCore::handle_fetch_update(
  self : RelayCore,
  conn : RelayConnection,
  update : @session.InboundRequestUpdate,
  parameters : Array[@protocol.MessageParameter],
) -> Unit {
  if !fetch_update_parameters_supported(parameters) {
    self.reject_fetch_update_request(
      conn, update, @protocol.request_error_not_supported,
    )
    self.handle_downstream_fetch_cancelled(conn, update.request_id())
    return
  }
  match conn.operations.accept_fetch_update(update) {
    Ok(_) => ()
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(error)) => {
      self.record_session_error(conn.id, error)
      self.reject_fetch_update_request(
        conn, update, @protocol.request_error_internal_error,
      )
      self.handle_downstream_fetch_cancelled(conn, update.request_id())
    }
  }
}

///|
fn RelayCore::serve_fill_objects(
  self : RelayCore,
  conn : RelayConnection,
  link : SubscriberLink,
  request_id : @session.RequestId,
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
  descending : Bool,
) -> Unit {
  let hub = match self.tracks.get(link.track_key) {
    Some(value) => value
    None => return
  }
  self.purge_expired_cache(hub)
  let gap_kind : @protocol.FetchRangeKind = match
    conn.operations.fill_fetch_timeout_ms(request_id) {
    Some(_) => EndOfTimedOutRange
    None => EndOfUnknownRange
  }
  let objects = hub.cache.range_objects(start, end, descending)
  let plan = plan_fetch_range(objects, start, end, descending, gap_kind)
  let plan_bytes = fetch_emissions_bytes(plan)
  if self.fetch_response_would_exceed(conn, plan_bytes) {
    self.abort_fill_fetch(
      conn, request_id, @protocol.stream_reset_excessive_load,
    )
    return
  }
  ignore(
    self.enqueue_fetch_response(
      conn,
      request_id,
      plan,
      if descending {
        Descending
      } else {
        Ascending
      },
    ),
  )
}

///|
fn RelayCore::finish_fill_for_request(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
) -> Unit {
  self.drop_fetch_response(conn, request_id)
  let streams : Array[@session.StreamId] = []
  let mut link_id : Int64? = None
  for (stream, entry) in conn.fill_stream_refs {
    if entry.request_id == request_id {
      streams.push(stream)
      link_id = Some(entry.link_id)
    }
  }
  for stream in streams {
    conn.fill_stream_refs.remove(stream)
  }
  match conn.fill_request_links.remove_and_get(request_id) {
    Some(value) => link_id = Some(value)
    None => ()
  }
  match link_id {
    Some(id) => self.finish_fill_for_link(conn, id)
    None => ()
  }
}

///|
fn RelayCore::expire_fetch_response_waits(self : RelayCore) -> Unit {
  let now = self.now_ms
  for id in self.connection_ids() {
    guard self.connections.get(id) is Some(conn) else { continue }
    if conn.closing || conn.failed() {
      continue
    }
    let expired : Array[@session.RequestId] = []
    for (request_id, job) in conn.fetch_responses {
      if !job.stream_open {
        match job.stream_open_deadline_ms {
          Some(deadline) => if deadline <= now { expired.push(request_id) }
          None => ()
        }
      }
    }
    for request_id in sorted_request_ids(expired) {
      self.drop_fetch_response(conn, request_id)
      if conn.fill_request_links.contains(request_id) {
        self.finish_fill_for_request(conn, request_id)
      } else {
        match conn.operations.cancel_request(request_id) {
          Ok(_) => ()
          Err(Driver(_)) => self.queue_cleanup(conn.id)
          Err(Session(error)) => self.record_session_error(conn.id, error)
        }
      }
    }
  }
}
