///|
fn RelayCore::handle_subscribe_notice(
  self : RelayCore,
  conn : RelayConnection,
  notice : @session.SubscribeNotice,
) -> Unit {
  match notice {
    PeerSubscriptionRequestedNotice(token, track, parameters) =>
      self.handle_subscription(conn, token, track, parameters)
    PeerSubscriptionUpdateRequestedNotice(
      update,
      update_parameters,
      merged_parameters,
    ) =>
      self.handle_subscription_update(
        conn, update, update_parameters, merged_parameters,
      )
    PeerSubscriptionEndedNotice(token, _track) =>
      self.handle_subscription_ended(conn, token)
    LocalSubscribeEstablishedNotice(request_id, _track_alias) =>
      self.handle_local_subscribe_established(conn, request_id)
    LocalSubscribeRejectedNotice(request_id, error) =>
      self.handle_local_subscribe_rejected(conn, request_id, error)
    LocalSubscriptionUpdateAcceptedNotice(request_id, _update_id, response) =>
      self.handle_local_subscription_update_accepted(conn, request_id, response)
    LocalSubscriptionUpdateRejectedNotice(request_id, _update_id, _error) =>
      self.handle_local_subscription_update_rejected(conn, request_id)
    LocalSubscriptionEndedNotice(request_id, stream, _track) =>
      self.handle_local_subscription_ended(conn, request_id, stream)
    _ => ()
  }
}

///|
fn RelayCore::handle_subscription(
  self : RelayCore,
  conn : RelayConnection,
  token : @session.InboundRequest,
  track : @protocol.TrackName,
  parameters : Array[@protocol.MessageParameter],
) -> Unit {
  if track.is_reserved_namespace() ||
    @protocol.parameters_reference_reserved_namespace(parameters) {
    self.reject_subscription(
      conn, token, @protocol.request_error_does_not_exist,
    )
    return
  }
  let key = track_key(track)
  let has_publisher = match self.tracks.get(key) {
    Some(hub) => !hub.publishers.is_empty()
    None => false
  }
  if has_publisher {
    if self.accept_subscription_for(conn, token, track, key, parameters) {
      match self.tracks.get(key) {
        Some(hub) =>
          self.ensure_upstream_subscriptions_for_track(hub, parameters)
        None => ()
      }
    }
    return
  }
  let namespace_publishers = self.matching_namespace_publishers_for_track(track)
  if !namespace_publishers.is_empty() {
    if self.pending_subscriptions.length().to_uint64() >=
      self.config.max_pending_subscriptions {
      self.reject_subscription(
        conn, token, @protocol.request_error_excessive_load,
      )
      return
    }
    let hub = match self.tracks.get(key) {
      Some(existing) => existing
      None =>
        if self.tracks.length().to_uint64() >= self.config.max_tracks {
          self.reject_subscription(
            conn, token, @protocol.request_error_excessive_load,
          )
          return
        } else {
          self.ensure_hub_track(track)
        }
    }
    self.ensure_upstream_subscriptions_for_track(hub, parameters)
    let deadline = self.upstream_pending_deadline(parameters)
    self.pending_subscriptions.push({
      connection_id: conn.id,
      token,
      track,
      track_key: key,
      deadline_ms: deadline,
      parameters,
    })
    return
  }
  match rendezvous_timeout_ms(parameters) {
    Some(milliseconds) if milliseconds > 0UL => {
      if self.pending_subscriptions.length().to_uint64() >=
        self.config.max_pending_subscriptions {
        self.reject_subscription(
          conn, token, @protocol.request_error_excessive_load,
        )
        return
      }
      let capped = if milliseconds > self.config.max_rendezvous_timeout_ms {
        self.config.max_rendezvous_timeout_ms
      } else {
        milliseconds
      }
      let deadline = @primitives.deadline_after(self.now_ms, capped)
      self.pending_subscriptions.push({
        connection_id: conn.id,
        token,
        track,
        track_key: key,
        deadline_ms: deadline,
        parameters,
      })
    }
    _ =>
      self.reject_subscription(
        conn, token, @protocol.request_error_does_not_exist,
      )
  }
}

///|
fn RelayCore::reject_subscription(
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
  match self.stamp(conn).reject_subscription(token, error) {
    Ok(_) => ()
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(error)) => self.record_session_error(conn.id, error)
  }
}

///|
fn RelayCore::expire_pending_subscriptions(self : RelayCore) -> Unit {
  if self.pending_subscriptions.is_empty() {
    return
  }
  let now = self.now_ms
  let remaining : Array[PendingSubscription] = []
  let expired : Array[PendingSubscription] = []
  for pending in self.pending_subscriptions {
    if pending.deadline_ms <= now {
      expired.push(pending)
    } else {
      remaining.push(pending)
    }
  }
  if expired.is_empty() {
    return
  }
  self.pending_subscriptions = remaining
  let pending_keys : Array[String] = []
  for pending in expired {
    pending_keys.push(pending.track_key)
    match self.connections.get(pending.connection_id) {
      Some(conn) =>
        if !conn.closing && !self.port_failed(conn) {
          self.reject_subscription(
            conn,
            pending.token,
            @protocol.request_error_timeout,
          )
        }
      None => ()
    }
  }
  for key in sorted_strings(pending_keys) {
    self.cancel_upstream_subscriptions_without_demand(key)
  }
}

///|
fn RelayCore::accept_subscription_for(
  self : RelayCore,
  conn : RelayConnection,
  token : @session.InboundRequest,
  track : @protocol.TrackName,
  key : String,
  parameters : Array[@protocol.MessageParameter],
) -> Bool {
  let hub = match self.tracks.get(key) {
    Some(value) => value
    None => {
      self.reject_subscription(
        conn, token, @protocol.request_error_does_not_exist,
      )
      return false
    }
  }
  if hub.publishers.is_empty() {
    self.reject_subscription(
      conn, token, @protocol.request_error_does_not_exist,
    )
    return false
  }
  if relay_has_unknown_mandatory_track_property(hub.properties) {
    self.reject_subscription(
      conn, token, @protocol.request_error_unsupported_extension,
    )
    return false
  }
  let subscriber_priority = subscriber_priority_from_parameters(parameters)
  let group_order = link_group_order(parameters, hub.properties)
  let publisher_priority = @protocol.default_publisher_priority(hub.properties).unwrap_or(
    @protocol.default_priority,
  )
  let fill_descending = fill_descending_from_parameters(
    parameters,
    hub.properties,
  )
  let reg = match
    self
    .stamp(conn)
    .register_published_track(
      track,
      properties=hub.properties,
      parameters=effective_subscription_parameters(hub.parameters, parameters),
    ) {
    Ok(pair) => {
      let created = LocalTrackRegistration::{
        request_id: pair.0,
        track_alias: pair.1,
      }
      created
    }
    Err(Driver(_)) => {
      self.queue_cleanup(conn.id)
      return false
    }
    Err(Session(error)) => {
      self.record_session_error(conn.id, error)
      self.reject_subscription(
        conn, token, @protocol.request_error_unauthorized,
      )
      return false
    }
  }
  let link_id = self.next_link_id
  self.next_link_id = link_id + 1L
  conn.registrations[link_id] = reg
  match hub.largest_object {
    Some((group_id, object_id)) =>
      match
        self
        .stamp(conn)
        .set_largest_published_location(reg.request_id, group_id, object_id) {
        Ok(_) => ()
        Err(Driver(_)) => {
          self.queue_cleanup(conn.id)
          return false
        }
        Err(Session(error)) => {
          self.record_session_error(conn.id, error)
          self.reject_subscription(
            conn, token, @protocol.request_error_unauthorized,
          )
          self.try_remove_registration(conn, link_id)
          return false
        }
      }
    None => ()
  }
  match
    self.stamp(conn).accept_subscription(token, publisher=Some(reg.request_id)) {
    Ok(_) => ()
    Err(Driver(_)) => {
      self.queue_cleanup(conn.id)
      return false
    }
    Err(Session(error)) => {
      self.record_session_error(conn.id, error)
      self.reject_subscription(
        conn, token, @protocol.request_error_unauthorized,
      )
      self.try_remove_registration(conn, link_id)
      return false
    }
  }
  let link = SubscriberLink::{
    id: link_id,
    connection_id: conn.id,
    subscription_stream: token.stream(),
    track_key: key,
    track_alias: reg.track_alias,
    kind: RegisteredSubscription,
    subscriber_priority,
    publisher_priority,
    group_order,
    forward: @protocol.forward_requested(parameters),
    subscription_parameters: parameters.copy(),
    scheduler: LinkScheduler::new(link_id),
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
  hub.links[link.id] = link
  hub.invalidate_sorted_link_ids()
  conn.links_by_stream[link.subscription_stream] = link
  conn.links_by_id[link.id] = link
  let outgoing_request_ids : Array[@session.RequestId] = []
  for request_id in sorted_request_id_keys(conn.outgoing_publishes) {
    guard conn.outgoing_publishes.get(request_id) is Some(state) else {
      continue
    }
    if state.track_key == key {
      outgoing_request_ids.push(request_id)
    }
  }
  for request_id in outgoing_request_ids {
    self.stop_outgoing_publish(conn, request_id)
  }
  match self.stamp(conn).fill_fetch_bounds(token.request_id()) {
    Some((start, end)) => {
      link.fill_pending = link.fill_pending + 1
      conn.fill_request_links[token.request_id()] = link.id
      self.serve_fill_objects(
        conn,
        link,
        token.request_id(),
        start,
        end,
        fill_descending,
      )
    }
    None => ()
  }
  if link.forward {
    self.maybe_resume_upstream_subscriptions(hub)
  }
  match new_group_request_parameter(parameters) {
    Some(value) => self.forward_new_group_request(hub, value)
    None => ()
  }
  true
}

///|
fn RelayCore::handle_subscription_update(
  self : RelayCore,
  conn : RelayConnection,
  update : @session.InboundRequestUpdate,
  update_parameters : Array[@protocol.MessageParameter],
  merged_parameters : Array[@protocol.MessageParameter],
) -> Unit {
  let link = match conn.links_by_stream.get(update.stream()) {
    Some(value) => value
    None => return
  }
  if !link.active || link.done_sent {
    return
  }
  if link.stopping {
    let error = @protocol.RequestErrorMessage::internal_error()
    match self.stamp(conn).reject_subscription_update(update, error) {
      Ok(_) => self.retire_subscription_link(conn, link)
      Err(Driver(_)) => self.queue_cleanup(conn.id)
      Err(Session(error)) => {
        self.record_session_error(conn.id, error)
        self.retire_subscription_link(conn, link)
      }
    }
    return
  }
  let hub = match self.tracks.get(link.track_key) {
    Some(value) => value
    None => return
  }
  let subscriber_priority = subscriber_priority_from_parameters(
    merged_parameters,
  )
  let group_order = link_group_order(merged_parameters, hub.properties)
  let old_forward = link.forward
  let new_forward = @protocol.forward_requested(merged_parameters)
  let new_group = new_group_request_parameter(update_parameters)
  link.subscriber_priority = subscriber_priority
  link.group_order = group_order
  link.forward = new_forward
  link.subscription_parameters = merged_parameters.copy()
  link.publisher_priority = @protocol.default_publisher_priority(hub.properties).unwrap_or(
    @protocol.default_priority,
  )
  link.scheduler.update_priority(subscriber_priority, group_order)
  let response_parameters : Array[@protocol.MessageParameter] = match
    hub.largest_object {
    Some((group_id, object_id)) => [LargestObject(group_id, object_id)]
    None => []
  }
  let response = @protocol.RequestOkMessage::{
    parameters: response_parameters,
    properties: b"",
  }
  match self.stamp(conn).accept_subscription_update(update, response) {
    Ok(_) => ()
    Err(Driver(_)) => {
      self.queue_cleanup(conn.id)
      return
    }
    Err(Session(error)) => {
      self.record_session_error(conn.id, error)
      let error = @protocol.RequestErrorMessage::internal_error()
      match self.stamp(conn).reject_subscription_update(update, error) {
        Ok(_) => self.retire_subscription_link(conn, link)
        Err(Driver(_)) => self.queue_cleanup(conn.id)
        Err(Session(error)) => {
          self.record_session_error(conn.id, error)
          self.retire_subscription_link(conn, link)
        }
      }
      return
    }
  }
  if old_forward && !new_forward {
    self.drop_paused_link_forward_output(conn, link)
  }
  match new_group {
    Some(value) => self.forward_new_group_request(hub, value)
    None => ()
  }
  if new_forward && !old_forward {
    self.maybe_resume_upstream_subscriptions(hub)
  }
  let update_id = update.update_id()
  match self.stamp(conn).fill_fetch_bounds(update_id) {
    Some((start, end)) => {
      link.fill_pending = link.fill_pending + 1
      conn.fill_request_links[update_id] = link.id
      self.serve_fill_objects(
        conn,
        link,
        update_id,
        start,
        end,
        fill_descending_for_subscription_update(
          update_parameters,
          merged_parameters,
          hub.properties,
        ),
      )
    }
    None => ()
  }
  if link.pending_done is Some(_) {
    self.try_complete_link(link)
  }
}

///|
fn RelayCore::remove_pending_subscription_by_request(
  self : RelayCore,
  connection_id : Int64,
  request_id : @session.RequestId,
) -> Unit {
  if self.pending_subscriptions.is_empty() {
    return
  }
  let remaining : Array[PendingSubscription] = []
  let removed_keys : Array[String] = []
  for pending in self.pending_subscriptions {
    if pending.connection_id == connection_id &&
      pending.token.request_id() == request_id {
      removed_keys.push(pending.track_key)
      continue
    }
    remaining.push(pending)
  }
  self.pending_subscriptions = remaining
  for key in sorted_strings(removed_keys) {
    self.cancel_upstream_subscriptions_without_demand(key)
  }
}

///|
fn RelayCore::remove_pending_subscription(
  self : RelayCore,
  connection_id : Int64,
  token : @session.InboundRequest,
) -> Unit {
  if self.pending_subscriptions.is_empty() {
    return
  }
  let remaining : Array[PendingSubscription] = []
  let removed_keys : Array[String] = []
  for pending in self.pending_subscriptions {
    if pending.connection_id == connection_id &&
      (
        pending.token.request_id() == token.request_id() ||
        pending.token.stream() == token.stream()
      ) {
      removed_keys.push(pending.track_key)
      continue
    }
    remaining.push(pending)
  }
  self.pending_subscriptions = remaining
  for key in sorted_strings(removed_keys) {
    self.cancel_upstream_subscriptions_without_demand(key)
  }
}

///|
fn RelayCore::restart_stopped_outgoing_publish(
  self : RelayCore,
  conn : RelayConnection,
  track_key : String,
  subscribe_tracks_request_id : @session.RequestId?,
) -> Unit {
  match subscribe_tracks_request_id {
    Some(id) =>
      if !conn.closing && !self.port_failed(conn) {
        match conn.subscribe_tracks.get(id) {
          Some(registration) =>
            match self.tracks.get(track_key) {
              Some(hub) =>
                self.push_track_to_subscribe_tracks_registration(
                  conn, registration, track_key, hub,
                )
              None => ()
            }
          None => ()
        }
      }
    None => ()
  }
}

///|
fn RelayCore::retire_subscription_link(
  self : RelayCore,
  conn : RelayConnection,
  link : SubscriberLink,
) -> Unit {
  link.active = false
  link.done_sent = true
  link.pending_done = None
  link.drain_deadline_ms = None
  conn.stopping_links.remove(link.id)
  self.clear_publish_done_retry(link)
  self.drop_link_targets(conn, link)
  self.release_link_datagrams(conn, link)
  self.remove_link_from_track_and_conn(conn, link)
  self.cancel_upstream_subscriptions_without_demand(link.track_key)
  for request_id in remove_fill_mappings_for_link(conn, link.id) {
    self.drop_fetch_response(conn, request_id)
  }
  link.fill_pending = 0
  let mut restart_subscribe_tracks : @session.RequestId? = None
  let was_registered = match link.kind {
    RegisteredSubscription => {
      self.release_local_track(conn, link.id)
      true
    }
    OutgoingPublishSubscription(request_id) => {
      if link.stopping {
        match conn.outgoing_publishes.get(request_id) {
          Some(state) =>
            restart_subscribe_tracks = Some(state.subscribe_tracks_request_id)
          None => ()
        }
      }
      conn.outgoing_publishes.remove(request_id)
      false
    }
  }
  self.maybe_remove_empty_track(link.track_key)
  if was_registered {
    self.publish_track_to_subscribe_tracks(link.track_key)
  }
  self.restart_stopped_outgoing_publish(
    conn,
    link.track_key,
    restart_subscribe_tracks,
  )
}

///|
fn RelayCore::release_link_datagrams(
  self : RelayCore,
  conn : RelayConnection,
  link : SubscriberLink,
) -> Unit {
  let bytes = link.queued_datagram_bytes
  link.queued_datagram_bytes = 0UL
  link.scheduler.remove_datagrams()
  if bytes == 0UL {
    return
  }
  self.subtract_connection_buffered_bytes(conn.id, bytes)
}

///|
/// Draft 22 §3.1.1: after a downstream REQUEST_UPDATE pauses the subscription
/// (FORWARD=0), queued Objects and Datagrams for that link must not be sent.
/// Fill fetch emissions belong to separate fetch streams and are kept.
fn RelayCore::drop_paused_link_forward_output(
  self : RelayCore,
  conn : RelayConnection,
  link : SubscriberLink,
) -> Unit {
  for target_id in sorted_int64_keys(link.active_targets) {
    match conn.targets.get(target_id) {
      Some(target) =>
        if !target.retired && !target.dead {
          self.release_target_buffer(target)
        }
      None => ()
    }
  }
  self.release_link_datagrams(conn, link)
  link.scheduler.invalidate()
}

///|
fn RelayCore::begin_link_stop(
  self : RelayCore,
  conn : RelayConnection,
  link : SubscriberLink,
) -> Unit {
  if !link.active || link.done_sent {
    return
  }
  if !link.stopping {
    link.stopping = true
    link.drain_deadline_ms = self.request_wait_deadline()
    conn.stopping_links[link.id] = true
  }
  if link.pending_done is None {
    link.pending_done = Some({
      code: @protocol.publish_done_track_ended,
      reason: b"",
    })
  }
  self.try_complete_link(link)
}

///|
fn RelayCore::expire_stopping_links(self : RelayCore) -> Unit {
  let now = self.now_ms
  for id in self.connection_ids() {
    guard self.connections.get(id) is Some(conn) else { continue }
    if conn.closing || self.port_failed(conn) {
      continue
    }
    let expired : Array[Int64] = []
    for link_id in sorted_int64_keys(conn.stopping_links) {
      match conn.links_by_id.get(link_id) {
        Some(link) =>
          match link.drain_deadline_ms {
            Some(deadline) => if deadline <= now { expired.push(link_id) }
            None => ()
          }
        None => conn.stopping_links.remove(link_id)
      }
    }
    for link_id in expired {
      guard conn.links_by_id.get(link_id) is Some(link) else { continue }
      if link.active && !link.done_sent {
        self.retire_subscription_link(conn, link)
      } else {
        conn.stopping_links.remove(link_id)
      }
    }
  }
}

///|
fn RelayCore::handle_subscription_ended(
  self : RelayCore,
  conn : RelayConnection,
  token : @session.InboundRequest,
) -> Unit {
  self.remove_pending_subscription(conn.id, token)
  let link = match conn.links_by_stream.get(token.stream()) {
    Some(value) => value
    None => return
  }
  self.retire_subscription_link(conn, link)
}

///|
fn remove_link_maps(conn : RelayConnection, link : SubscriberLink) -> Unit {
  match conn.links_by_stream.get(link.subscription_stream) {
    Some(entry) =>
      if entry.id == link.id {
        conn.links_by_stream.remove(link.subscription_stream)
      }
    None => ()
  }
  match conn.links_by_id.get(link.id) {
    Some(entry) => if entry.id == link.id { conn.links_by_id.remove(link.id) }
    None => ()
  }
}

///|
fn RelayCore::remove_link_from_track_and_conn(
  self : RelayCore,
  conn : RelayConnection,
  link : SubscriberLink,
) -> Unit {
  match self.tracks.get(link.track_key) {
    Some(track) => {
      track.links.remove(link.id)
      track.invalidate_sorted_link_ids()
    }
    None => ()
  }
  remove_link_maps(conn, link)
}

///|
fn RelayCore::drop_link_targets(
  self : RelayCore,
  conn : RelayConnection,
  link : SubscriberLink,
) -> Unit {
  self.drop_link_targets_with_code(
    conn, link, @protocol.stream_reset_internal_error,
  )
}

///|
fn RelayCore::drop_link_targets_with_code(
  self : RelayCore,
  conn : RelayConnection,
  link : SubscriberLink,
  code : UInt64,
) -> Unit {
  for id in sorted_int64_keys(link.active_targets) {
    match conn.targets.get(id) {
      Some(target) => self.abort_downstream_target_with_code(target, code)
      None => ()
    }
  }
  link.active_targets.clear()
}

///|
fn remove_fill_mappings_for_link(
  conn : RelayConnection,
  link_id : Int64,
) -> Array[@session.RequestId] {
  let stream_keys : Array[@session.StreamId] = []
  for stream in sorted_stream_keys(conn.fill_stream_refs) {
    guard conn.fill_stream_refs.get(stream) is Some(entry) else { continue }
    if entry.link_id == link_id {
      stream_keys.push(stream)
    }
  }
  for stream in stream_keys {
    conn.fill_stream_refs.remove(stream)
  }
  let request_keys : Array[@session.RequestId] = []
  for request_id in sorted_request_id_keys(conn.fill_request_links) {
    guard conn.fill_request_links.get(request_id) is Some(owner) else {
      continue
    }
    if owner == link_id {
      request_keys.push(request_id)
    }
  }
  for request_id in request_keys {
    conn.fill_request_links.remove(request_id)
  }
  request_keys
}

///|
fn RelayCore::finish_fill_for_link(
  self : RelayCore,
  conn : RelayConnection,
  link_id : Int64,
) -> Unit {
  match conn.links_by_id.get(link_id) {
    Some(link) => {
      if link.fill_pending > 0 {
        link.fill_pending = link.fill_pending - 1
      }
      if link.pending_done is Some(_) {
        self.try_complete_link(link)
      }
    }
    None => ()
  }
}

///|
fn RelayCore::release_local_track(
  self : RelayCore,
  conn : RelayConnection,
  link_id : Int64,
) -> Unit {
  self.try_remove_registration(conn, link_id)
}

///|
fn RelayCore::try_remove_registration(
  self : RelayCore,
  conn : RelayConnection,
  link_id : Int64,
) -> Unit {
  match conn.registrations.get(link_id) {
    Some(reg) => {
      if conn.closing ||
        self.port_failed(conn) ||
        conn.links_by_id.get(link_id) is Some(_) {
        return
      }
      match self.stamp(conn).remove_published_track(reg.request_id) {
        Ok(_) => conn.registrations.remove(link_id)
        Err(Session(UnknownRequest)) => conn.registrations.remove(link_id)
        Err(Session(error)) => self.record_session_error(conn.id, error)
        Err(Driver(_)) => self.queue_cleanup(conn.id)
      }
    }
    None => ()
  }
}

///|
fn RelayCore::try_release_registrations(self : RelayCore) -> Unit {
  for id in self.connection_ids() {
    guard self.connections.get(id) is Some(conn) else { continue }
    if conn.closing || self.port_failed(conn) {
      continue
    }
    for link_id in sorted_int64_keys(conn.registrations) {
      if conn.closing || self.port_failed(conn) {
        break
      }
      self.try_remove_registration(conn, link_id)
    }
  }
}

///|
fn RelayCore::schedule_publish_done_retry(
  self : RelayCore,
  connection_id : Int64,
  link : SubscriberLink,
) -> Unit {
  if !link.active || link.done_sent {
    return
  }
  let base = if self.config.publish_done_retry_ms == 0UL {
    1UL
  } else {
    self.config.publish_done_retry_ms
  }
  let max = if self.config.publish_done_retry_max_ms < base {
    base
  } else {
    self.config.publish_done_retry_max_ms
  }
  let delay = if link.retry_delay_ms == 0UL {
    base
  } else if link.retry_delay_ms > max / 2UL {
    max
  } else {
    let doubled = link.retry_delay_ms * 2UL
    if doubled > max {
      max
    } else {
      doubled
    }
  }
  link.retry_on_timer = true
  link.retry_delay_ms = delay
  let due = @primitives.deadline_after(self.now_ms, delay)
  link.retry_due_ms = due
  self.retry_links[link.id] = connection_id
  self.retry_deadline_ms = @primitives.min_deadline(
    self.retry_deadline_ms,
    Some(due),
  )
}

///|
fn RelayCore::clear_publish_done_retry(
  self : RelayCore,
  link : SubscriberLink,
) -> Unit {
  link.retry_on_timer = false
  link.retry_delay_ms = 0UL
  link.retry_due_ms = 0UL
  self.retry_links.remove(link.id)
  self.recompute_retry_deadline()
}

///|
fn RelayCore::recompute_retry_deadline(self : RelayCore) -> Unit {
  let mut earliest : UInt64? = None
  let stale : Array[Int64] = []
  for link_id in sorted_int64_keys(self.retry_links) {
    guard self.retry_links.get(link_id) is Some(connection_id) else { continue }
    guard self.connections.get(connection_id) is Some(conn) else {
      stale.push(link_id)
      continue
    }
    match conn.links_by_id.get(link_id) {
      Some(link) =>
        if link.retry_on_timer && link.active && !link.done_sent {
          earliest = @primitives.min_deadline(earliest, Some(link.retry_due_ms))
        } else {
          stale.push(link_id)
        }
      None => stale.push(link_id)
    }
  }
  for link_id in stale {
    self.retry_links.remove(link_id)
  }
  self.retry_deadline_ms = earliest
}

///|
fn RelayCore::retry_pending_done(self : RelayCore) -> Unit {
  if self.retry_links.is_empty() {
    self.retry_deadline_ms = None
    return
  }
  match self.retry_deadline_ms {
    Some(deadline) => if deadline > self.now_ms { return }
    None => ()
  }
  let now = self.now_ms
  let due : Array[Int64] = []
  for link_id in sorted_int64_keys(self.retry_links) {
    guard self.retry_links.get(link_id) is Some(connection_id) else { continue }
    guard self.connections.get(connection_id) is Some(conn) else { continue }
    match conn.links_by_id.get(link_id) {
      Some(link) => if link.retry_due_ms <= now { due.push(link_id) }
      None => ()
    }
  }
  for link_id in due {
    guard self.retry_links.get(link_id) is Some(connection_id) else { continue }
    guard self.connections.get(connection_id) is Some(conn) else { continue }
    match conn.links_by_id.get(link_id) {
      Some(link) =>
        if link.active && !link.done_sent && link.pending_done is Some(_) {
          self.try_complete_link(link)
          if link.active &&
            !link.done_sent &&
            link.pending_done is Some(_) &&
            link.retry_on_timer &&
            link.retry_due_ms <= now {
            self.schedule_publish_done_retry(connection_id, link)
          }
        } else {
          self.clear_publish_done_retry(link)
        }
      None => ()
    }
  }
  self.recompute_retry_deadline()
}
