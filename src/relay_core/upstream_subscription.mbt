///|
fn RelayCore::ensure_hub_track(
  self : RelayCore,
  track : @protocol.TrackName,
) -> HubTrack {
  let key = track_key(track)
  match self.tracks.get(key) {
    Some(existing) => existing
    None => {
      let cache = TrackCache::with_limits(
        self.config.max_cache_bytes_per_track,
        self.config.max_cached_objects_per_track,
      )
      let created = HubTrack::{
        track,
        creation_seq: 0UL,
        properties: b"",
        parameters: [],
        publishers: [],
        upstream_by_connection: {},
        largest_object: None,
        links: {},
        cache,
      }
      self.tracks[key] = created
      created
    }
  }
}

///|
fn RelayCore::matching_namespace_publishers_for_track(
  self : RelayCore,
  track : @protocol.TrackName,
) -> Array[(Int64, @session.RequestId)] {
  let result : Array[(Int64, @session.RequestId)] = []
  for key in sorted_string_keys(self.namespaces) {
    guard self.namespaces.get(key) is Some(ns_hub) else { continue }
    if !track_has_namespace_prefix(track, ns_hub.track_namespace) {
      continue
    }
    for source in ns_hub.publishers {
      match self.connections.get(source.connection_id) {
        Some(conn) =>
          if !conn.closing && !conn.failed() && !conn.draining && !self.draining {
            result.push((source.connection_id, source.request_id))
          }
        None => ()
      }
    }
  }
  result
}

///|
fn RelayCore::ensure_upstream_subscription(
  self : RelayCore,
  conn : RelayConnection,
  namespace_publisher_request_id : @session.RequestId?,
  track : @protocol.TrackName,
  hub : HubTrack,
  downstream_parameters : Array[@protocol.MessageParameter],
) -> Unit {
  if conn.closing || conn.failed() || conn.draining || self.draining {
    return
  }
  let key = track_key(track)
  if connection_has_inbound_publisher_for_track(conn, key) ||
    hub.upstream_by_connection.contains(conn.id) ||
    connection_has_upstream_subscription_for_track(conn, key) {
    return
  }
  let parameters = upstream_subscribe_parameters(track, downstream_parameters)
  let largest_group = match hub.largest_object {
    Some((group, _)) => group
    None => 0UL
  }
  let outstanding_new_group = match
    new_group_request_parameter(downstream_parameters) {
    Some(value) => Some((value, largest_group))
    None => None
  }
  match conn.operations.subscribe_track(track, parameters~) {
    Ok(request_id) => {
      let subscription = UpstreamSubscription::{
        request_id,
        track_key: key,
        track,
        namespace_publisher_request_id,
        accepted: false,
        dynamic_groups: false,
        paused: false,
        outstanding_new_group,
        pending_forward: None,
        pending_new_group: None,
        cache_duration_ms: None,
        deadline_ms: self.request_wait_deadline(),
        rollback: None,
      }
      conn.upstream_subscriptions[request_id] = subscription
      hub.upstream_by_connection[conn.id] = request_id
    }
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(error)) => self.record_session_error(conn.id, error)
  }
}

///|
fn RelayCore::ensure_upstream_subscriptions_for_track(
  self : RelayCore,
  hub : HubTrack,
  downstream_parameters : Array[@protocol.MessageParameter],
) -> Unit {
  let publishers = self.matching_namespace_publishers_for_track(hub.track)
  for entry in publishers {
    guard self.connections.get(entry.0) is Some(conn) else { continue }
    self.ensure_upstream_subscription(
      conn,
      Some(entry.1),
      hub.track,
      hub,
      downstream_parameters,
    )
  }
}

///|
fn RelayCore::has_pending_subscription_for_track(
  self : RelayCore,
  key : String,
) -> Bool {
  for pending in self.pending_subscriptions {
    if pending.track_key == key {
      return true
    }
  }
  false
}

///|
fn RelayCore::downstream_parameters_for_track(
  self : RelayCore,
  key : String,
) -> Array[@protocol.MessageParameter] {
  for pending in self.pending_subscriptions {
    if pending.track_key == key {
      return pending.parameters
    }
  }
  match self.tracks.get(key) {
    Some(hub) =>
      for link_id in sorted_int64_keys(hub.links) {
        guard hub.links.get(link_id) is Some(link) else { continue }
        if link.active && !link.done_sent {
          return link.subscription_parameters
        }
      }
    None => ()
  }
  []
}

///|
fn RelayCore::upstream_pending_deadline(
  self : RelayCore,
  parameters : Array[@protocol.MessageParameter],
) -> UInt64 {
  let mut duration : UInt64? = None
  match rendezvous_timeout_ms(parameters) {
    Some(milliseconds) =>
      duration = Some(
        if milliseconds > self.config.max_rendezvous_timeout_ms {
          self.config.max_rendezvous_timeout_ms
        } else {
          milliseconds
        },
      )
    None => ()
  }
  if self.config.max_request_wait_ms > 0UL {
    duration = @primitives.min_deadline(
      duration,
      Some(self.config.max_request_wait_ms),
    )
  }
  let wait = match duration {
    Some(value) => value
    None => self.config.max_rendezvous_timeout_ms
  }
  @primitives.deadline_after(self.now_ms, wait)
}

///|
fn RelayCore::route_namespace_publisher(
  self : RelayCore,
  conn : RelayConnection,
  namespace_publisher_request_id : @session.RequestId,
  track_namespace : @protocol.TrackNamespace,
) -> Unit {
  for key in sorted_string_keys(self.tracks) {
    guard self.tracks.get(key) is Some(hub) else { continue }
    if hub.track.is_reserved_namespace() {
      continue
    }
    if !track_has_namespace_prefix(hub.track, track_namespace) {
      continue
    }
    if hub.links.is_empty() && !self.has_pending_subscription_for_track(key) {
      continue
    }
    let parameters = self.downstream_parameters_for_track(key)
    self.ensure_upstream_subscription(
      conn,
      Some(namespace_publisher_request_id),
      hub.track,
      hub,
      parameters,
    )
  }
  let pending_keys : Array[String] = []
  for pending in self.pending_subscriptions {
    if !self.tracks.contains(pending.track_key) &&
      track_has_namespace_prefix(pending.track, track_namespace) {
      pending_keys.push(pending.track_key)
    }
  }
  for key in sorted_strings(pending_keys) {
    let mut track : @protocol.TrackName? = None
    let mut parameters : Array[@protocol.MessageParameter] = []
    for pending in self.pending_subscriptions {
      if pending.track_key == key {
        track = Some(pending.track)
        parameters = pending.parameters
        break
      }
    }
    match track {
      Some(value) =>
        if self.tracks.length().to_uint64() < self.config.max_tracks {
          let hub = self.ensure_hub_track(value)
          self.ensure_upstream_subscription(
            conn,
            Some(namespace_publisher_request_id),
            value,
            hub,
            parameters,
          )
        }
      None => ()
    }
  }
}

///|
fn RelayCore::has_pending_upstream_subscription_for_track(
  self : RelayCore,
  key : String,
) -> Bool {
  for id in self.connection_ids() {
    guard self.connections.get(id) is Some(conn) else { continue }
    for (_, subscription) in conn.upstream_subscriptions {
      if subscription.track_key == key && !subscription.accepted {
        return true
      }
    }
  }
  false
}

///|
fn RelayCore::reject_pending_subscriptions_for_track(
  self : RelayCore,
  key : String,
  code : UInt64,
) -> Unit {
  let remaining : Array[PendingSubscription] = []
  let rejected : Array[PendingSubscription] = []
  for pending in self.pending_subscriptions {
    if pending.track_key == key {
      rejected.push(pending)
    } else {
      remaining.push(pending)
    }
  }
  if rejected.is_empty() {
    return
  }
  self.pending_subscriptions = remaining
  for pending in rejected {
    match self.connections.get(pending.connection_id) {
      Some(conn) =>
        if !conn.closing && !conn.failed() {
          self.reject_subscription(conn, pending.token, code)
        }
      None => ()
    }
  }
}

///|
fn RelayCore::track_has_demand(self : RelayCore, key : String) -> Bool {
  match self.tracks.get(key) {
    Some(hub) => {
      for (_, link) in hub.links {
        if link.active && !link.done_sent {
          return true
        }
      }
      for pending in self.pending_subscriptions {
        if pending.track_key == key {
          return true
        }
      }
      for id in self.connection_ids() {
        guard self.connections.get(id) is Some(conn) else { continue }
        for (_, registration) in conn.subscribe_tracks {
          if track_has_namespace_prefix(hub.track, registration.prefix) {
            return true
          }
        }
      }
      for (_, job) in self.upstream_fetches {
        if !job.closed && job.track_key == key {
          return true
        }
      }
      false
    }
    None => false
  }
}

///|
fn RelayCore::remove_source_from_track(
  self : RelayCore,
  key : String,
  connection_id : Int64,
  request_id : @session.RequestId,
  code : UInt64,
  end_links : Bool,
) -> Unit {
  match self.tracks.get(key) {
    Some(track) => {
      match track.upstream_by_connection.get(connection_id) {
        Some(owner) =>
          if owner == request_id {
            track.upstream_by_connection.remove(connection_id)
          }
        None => ()
      }
      let kept : Array[PublisherSource] = []
      for source in track.publishers {
        if !(source.connection_id == connection_id &&
          source.request_id == request_id) {
          kept.push(source)
        }
      }
      let had_publishers = !track.publishers.is_empty()
      track.publishers = kept
      if end_links && had_publishers && track.publishers.is_empty() {
        self.end_track_links(track, code, b"")
      }
    }
    None => ()
  }
}

///|
fn RelayCore::cancel_upstream_subscriptions_without_demand(
  self : RelayCore,
  key : String,
) -> Unit {
  if self.track_has_demand(key) {
    return
  }
  let targets : Array[(Int64, @session.RequestId)] = []
  for id in self.connection_ids() {
    guard self.connections.get(id) is Some(conn) else { continue }
    for (request_id, subscription) in conn.upstream_subscriptions {
      if subscription.track_key == key {
        targets.push((id, request_id))
      }
    }
  }
  for entry in targets {
    let connection_id = entry.0
    let request_id = entry.1
    guard self.connections.get(connection_id) is Some(conn) else { continue }
    if !conn.upstream_subscriptions.contains(request_id) {
      continue
    }
    if !conn.closing && !conn.failed() {
      match conn.operations.cancel_request(request_id) {
        Ok(_) => ()
        Err(Driver(_)) => self.queue_cleanup(conn.id)
        Err(Session(error)) => self.record_session_error(conn.id, error)
      }
    }
    conn.upstream_subscriptions.remove(request_id)
    self.remove_source_from_track(
      key, connection_id, request_id, @protocol.publish_done_track_ended, true,
    )
    self.fail_upstream_fetches_for_publisher_ref(
      conn, request_id, @protocol.publish_done_track_ended, b"",
    )
  }
  self.maybe_remove_empty_track(key)
}

///|
fn RelayCore::cancel_upstream_subscriptions_for_namespace_publisher(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
  code : UInt64,
) -> Unit {
  let keys : Array[String] = []
  let request_ids : Array[@session.RequestId] = []
  for (subscription_id, subscription) in conn.upstream_subscriptions {
    match subscription.namespace_publisher_request_id {
      Some(owner) =>
        if owner == request_id {
          request_ids.push(subscription_id)
        }
      None => ()
    }
  }
  for subscription_id in sorted_request_ids(request_ids) {
    guard conn.upstream_subscriptions.get(subscription_id) is Some(subscription) else {
      continue
    }
    let key = subscription.track_key
    keys.push(key)
    if !conn.closing && !conn.failed() {
      match conn.operations.cancel_request(subscription_id) {
        Ok(_) => ()
        Err(Driver(_)) => self.queue_cleanup(conn.id)
        Err(Session(error)) => self.record_session_error(conn.id, error)
      }
    }
    conn.upstream_subscriptions.remove(subscription_id)
    self.remove_source_from_track(key, conn.id, subscription_id, code, true)
    self.fail_upstream_fetches_for_publisher_ref(
      conn, subscription_id, code, b"",
    )
  }
  for key in sorted_strings(keys) {
    let has_publishers = match self.tracks.get(key) {
      Some(hub) => !hub.publishers.is_empty()
      None => false
    }
    if !has_publishers && !self.has_pending_upstream_subscription_for_track(key) {
      self.reject_pending_subscriptions_for_track(
        key, @protocol.request_error_does_not_exist,
      )
    }
    self.cancel_upstream_subscriptions_without_demand(key)
  }
}

///|
fn RelayCore::cancel_upstream_subscription_for_inbound_publish(
  self : RelayCore,
  conn : RelayConnection,
  key : String,
) -> Unit {
  let target : @session.RequestId? = {
    let mut found : @session.RequestId? = None
    for (request_id, subscription) in conn.upstream_subscriptions {
      if subscription.track_key == key {
        found = Some(request_id)
        break
      }
    }
    found
  }
  match target {
    Some(request_id) => {
      if !conn.closing && !conn.failed() {
        match conn.operations.cancel_request(request_id) {
          Ok(_) => ()
          Err(Driver(_)) => self.queue_cleanup(conn.id)
          Err(Session(error)) => self.record_session_error(conn.id, error)
        }
      }
      conn.upstream_subscriptions.remove(request_id)
      self.remove_source_from_track(
        key,
        conn.id,
        request_id,
        @protocol.publish_done_track_ended,
        false,
      )
      self.fail_upstream_fetches_for_publisher_ref(
        conn, request_id, @protocol.publish_done_track_ended, b"",
      )
    }
    None => ()
  }
}

///|
fn RelayCore::expire_upstream_subscriptions(self : RelayCore) -> Unit {
  let now = self.now_ms
  let targets : Array[(Int64, @session.RequestId)] = []
  for id in self.connection_ids() {
    guard self.connections.get(id) is Some(conn) else { continue }
    for (request_id, subscription) in conn.upstream_subscriptions {
      match subscription.deadline_ms {
        Some(deadline) => if deadline <= now { targets.push((id, request_id)) }
        None => ()
      }
    }
  }
  for entry in targets {
    guard self.connections.get(entry.0) is Some(conn) else { continue }
    guard conn.upstream_subscriptions.get(entry.1) is Some(subscription) else {
      continue
    }
    let key = subscription.track_key
    if !conn.closing && !conn.failed() {
      match conn.operations.cancel_request(entry.1) {
        Ok(_) => ()
        Err(Driver(_)) => self.queue_cleanup(conn.id)
        Err(Session(error)) => self.record_session_error(conn.id, error)
      }
    }
    conn.upstream_subscriptions.remove(entry.1)
    self.remove_source_from_track(
      key,
      conn.id,
      entry.1,
      @protocol.publish_done_track_ended,
      true,
    )
    self.fail_upstream_fetches_for_publisher_ref(
      conn,
      entry.1,
      @protocol.publish_done_track_ended,
      b"",
    )
    let has_publishers = match self.tracks.get(key) {
      Some(hub) => !hub.publishers.is_empty()
      None => false
    }
    if !has_publishers && !self.has_pending_upstream_subscription_for_track(key) {
      self.reject_pending_subscriptions_for_track(
        key, @protocol.request_error_timeout,
      )
    }
    self.cancel_upstream_subscriptions_without_demand(key)
    self.maybe_remove_empty_track(key)
  }
}

///|
fn hub_any_downstream_unpaused(hub : HubTrack) -> Bool {
  for (_, link) in hub.links {
    if link.active && !link.done_sent && !link.stopping && link.forward {
      return true
    }
  }
  false
}

///|
fn RelayCore::send_upstream_update(
  self : RelayCore,
  conn : RelayConnection,
  subscription : UpstreamSubscription,
  hub : HubTrack,
  parameters : Array[@protocol.MessageParameter],
) -> Unit {
  let forward_value = forward_parameter_value(parameters)
  let new_group = new_group_request_parameter(parameters)
  let largest_group = match hub.largest_object {
    Some((group, _)) => group
    None => 0UL
  }
  match
    conn.operations.update_subscription(subscription.request_id, parameters) {
    Ok(_) => {
      subscription.rollback = Some(
        (subscription.paused, subscription.outstanding_new_group),
      )
      match forward_value {
        Some(enabled) => subscription.paused = !enabled
        None => ()
      }
      match new_group {
        Some(value) =>
          subscription.outstanding_new_group = Some((value, largest_group))
        None => ()
      }
    }
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(error)) =>
      match error {
        RequestUpdatePending => {
          match forward_value {
            Some(enabled) => subscription.pending_forward = Some(enabled)
            None => ()
          }
          match new_group {
            Some(value) => subscription.pending_new_group = Some(value)
            None => ()
          }
        }
        SubscriptionNotAccepted | UnknownRequest =>
          self.remove_publisher_ref(
            conn,
            subscription.request_id,
            @protocol.publish_done_track_ended,
            b"",
          )
        _ => self.record_session_error(conn.id, error)
      }
  }
}

///|
fn RelayCore::send_publish_source_update(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
  publisher : PublisherRef,
  hub : HubTrack,
  parameters : Array[@protocol.MessageParameter],
) -> Unit {
  let forward_value = forward_parameter_value(parameters)
  let new_group = new_group_request_parameter(parameters)
  let largest_group = match hub.largest_object {
    Some((group, _)) => group
    None => 0UL
  }
  match conn.operations.update_subscription(request_id, parameters) {
    Ok(_) => {
      publisher.rollback = Some(
        (publisher.forward, publisher.outstanding_new_group),
      )
      match forward_value {
        Some(enabled) => publisher.forward = enabled
        None => ()
      }
      match new_group {
        Some(value) =>
          publisher.outstanding_new_group = Some((value, largest_group))
        None => ()
      }
    }
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(error)) =>
      match error {
        RequestUpdatePending => {
          match forward_value {
            Some(enabled) => publisher.pending_forward = Some(enabled)
            None => ()
          }
          match new_group {
            Some(value) => publisher.pending_new_group = Some(value)
            None => ()
          }
        }
        SubscriptionNotAccepted | UnknownRequest => {
          publisher.pending_forward = None
          publisher.pending_new_group = None
          publisher.rollback = None
          self.record_session_error(conn.id, error)
        }
        _ => self.record_session_error(conn.id, error)
      }
  }
}

///|
fn RelayCore::maybe_resume_upstream_subscriptions(
  self : RelayCore,
  hub : HubTrack,
) -> Unit {
  if !hub_any_downstream_unpaused(hub) {
    return
  }
  let connection_ids = sorted_int64_keys(hub.upstream_by_connection)
  for connection_id in connection_ids {
    guard self.connections.get(connection_id) is Some(conn) else { continue }
    guard hub.upstream_by_connection.get(connection_id) is Some(request_id) else {
      continue
    }
    match conn.upstream_subscriptions.get(request_id) {
      Some(subscription) =>
        if subscription.accepted && subscription.paused {
          self.send_upstream_update(conn, subscription, hub, [Forward(true)])
        }
      None => ()
    }
  }
  for source in hub.publishers {
    guard self.connections.get(source.connection_id) is Some(conn) else {
      continue
    }
    match conn.publishers.get(source.request_id) {
      Some(publisher) =>
        if !publisher.forward {
          self.send_publish_source_update(
            conn,
            source.request_id,
            publisher,
            hub,
            [Forward(true)],
          )
        }
      None => ()
    }
  }
}

///|
fn RelayCore::forward_new_group_request(
  self : RelayCore,
  hub : HubTrack,
  value : UInt64,
) -> Unit {
  match hub.largest_object {
    Some((group, _)) => if value != 0UL && value <= group { return }
    None => ()
  }
  let connection_ids = sorted_int64_keys(hub.upstream_by_connection)
  for connection_id in connection_ids {
    guard self.connections.get(connection_id) is Some(conn) else { continue }
    guard hub.upstream_by_connection.get(connection_id) is Some(request_id) else {
      continue
    }
    match conn.upstream_subscriptions.get(request_id) {
      Some(subscription) =>
        if subscription.accepted && subscription.dynamic_groups {
          let suppressed = (match subscription.outstanding_new_group {
              Some((outstanding, _)) => outstanding >= value
              None => false
            }) ||
            (match subscription.pending_new_group {
              Some(pending) => pending >= value
              None => false
            })
          if !suppressed {
            let parameters : Array[@protocol.MessageParameter] = []
            match subscription.pending_forward {
              Some(forward) => parameters.push(Forward(forward))
              None => ()
            }
            subscription.pending_forward = None
            subscription.pending_new_group = None
            parameters.push(NewGroupRequest(value))
            self.send_upstream_update(conn, subscription, hub, parameters)
          }
        }
      None => ()
    }
  }
  for source in hub.publishers {
    guard self.connections.get(source.connection_id) is Some(conn) else {
      continue
    }
    match conn.publishers.get(source.request_id) {
      Some(publisher) =>
        if publisher.dynamic_groups {
          let suppressed = (match publisher.outstanding_new_group {
              Some((outstanding, _)) => outstanding >= value
              None => false
            }) ||
            (match publisher.pending_new_group {
              Some(pending) => pending >= value
              None => false
            })
          if !suppressed {
            let parameters : Array[@protocol.MessageParameter] = []
            match publisher.pending_forward {
              Some(forward) => parameters.push(Forward(forward))
              None => ()
            }
            publisher.pending_forward = None
            publisher.pending_new_group = None
            parameters.push(NewGroupRequest(value))
            self.send_publish_source_update(
              conn,
              source.request_id,
              publisher,
              hub,
              parameters,
            )
          }
        }
      None => ()
    }
  }
}

///|
fn RelayCore::handle_publish_state_notify(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
  notify : @protocol.PublishStateNotifyMessage,
) -> Unit {
  let key = match publisher_source_for_request(conn, request_id) {
    Some(source) => source.track_key
    None => return
  }
  let hub = match self.tracks.get(key) {
    Some(value) => value
    None => return
  }
  match largest_object_parameter(notify.parameters) {
    Some((group_id, object_id)) =>
      self.note_hub_largest_object(hub, group_id, object_id)
    None => ()
  }
  match forward_parameter_value(notify.parameters) {
    Some(enabled) => {
      let mut paused = false
      match conn.publishers.get(request_id) {
        Some(publisher) => {
          publisher.forward = enabled
          paused = !enabled
        }
        None =>
          match conn.upstream_subscriptions.get(request_id) {
            Some(subscription) => {
              subscription.paused = !enabled
              paused = !enabled
            }
            None => ()
          }
      }
      if paused {
        self.maybe_resume_upstream_subscriptions(hub)
      }
    }
    None => ()
  }
}

///|
fn RelayCore::handle_local_subscribe_established(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
) -> Unit {
  let subscription = match conn.upstream_subscriptions.get(request_id) {
    Some(value) => value
    None => return
  }
  if !self.tracks.contains(subscription.track_key) &&
    self.tracks.length().to_uint64() >= self.config.max_tracks {
    if !conn.closing && !conn.failed() {
      match conn.operations.cancel_request(request_id) {
        Ok(_) => ()
        Err(Driver(_)) => self.queue_cleanup(conn.id)
        Err(Session(error)) => self.record_session_error(conn.id, error)
      }
    }
    conn.upstream_subscriptions.remove(request_id)
    self.reject_pending_subscriptions_for_track(
      subscription.track_key,
      @protocol.request_error_excessive_load,
    )
    return
  }
  subscription.accepted = true
  subscription.deadline_ms = None
  let response_parameters = match
    conn.operations.subscription_parameters(request_id) {
    Some(value) => value
    None => []
  }
  let properties = match conn.operations.subscription_properties(request_id) {
    Some(value) => value
    None => b""
  }
  subscription.dynamic_groups = track_properties_dynamic_groups(properties)
  subscription.cache_duration_ms = max_cache_duration_ms(properties)
  let forward = match forward_parameter_value(response_parameters) {
    Some(value) => value
    None => true
  }
  subscription.paused = !forward
  let hub = self.ensure_hub_track(subscription.track)
  hub.upstream_by_connection[conn.id] = request_id
  if hub.publishers.is_empty() {
    self.clear_track_cache(hub)
    hub.set_published_metadata_and_clear_cache(properties, response_parameters)
    hub.creation_seq = self.next_track_seq
    self.next_track_seq = self.next_track_seq + 1UL
  }
  let mut present = false
  for source in hub.publishers {
    if source.connection_id == conn.id && source.request_id == request_id {
      present = true
    }
  }
  if !present {
    hub.publishers.push({ connection_id: conn.id, request_id, })
  }
  match largest_object_parameter(response_parameters) {
    Some((group_id, object_id)) =>
      self.note_hub_largest_object(hub, group_id, object_id)
    None => ()
  }
  for (_, link) in hub.links {
    if link.active && !link.done_sent && !link.stopping {
      link.pending_done = None
      self.clear_publish_done_retry(link)
    }
  }
  self.fulfill_pending_for_track(subscription.track_key)
  if subscription.paused {
    self.maybe_resume_upstream_subscriptions(hub)
  }
  self.publish_track_to_subscribe_tracks(subscription.track_key)
}

///|
fn RelayCore::handle_local_subscribe_rejected(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
  error : @protocol.RequestErrorMessage,
) -> Unit {
  let subscription = match
    conn.upstream_subscriptions.remove_and_get(request_id) {
    Some(value) => value
    None => return
  }
  let key = subscription.track_key
  self.remove_source_from_track(
    key,
    conn.id,
    request_id,
    @protocol.publish_done_track_ended,
    true,
  )
  self.fail_upstream_fetches_for_publisher_ref(
    conn, request_id, @protocol.publish_done_track_ended, b"",
  )
  let has_publishers = match self.tracks.get(key) {
    Some(hub) => !hub.publishers.is_empty()
    None => false
  }
  if !has_publishers && !self.has_pending_upstream_subscription_for_track(key) {
    self.reject_pending_subscriptions_for_track(key, error.code)
  }
  self.cancel_upstream_subscriptions_without_demand(key)
  self.maybe_remove_empty_track(key)
}

///|
fn RelayCore::flush_pending_upstream_update(
  self : RelayCore,
  conn : RelayConnection,
  subscription : UpstreamSubscription,
  hub : HubTrack,
) -> Unit {
  let forward = subscription.pending_forward
  let new_group = subscription.pending_new_group
  subscription.pending_forward = None
  subscription.pending_new_group = None
  let effective_new_group = match new_group {
    Some(value) =>
      if new_group_request_suppressed(
          hub,
          subscription.outstanding_new_group,
          None,
          value,
        ) {
        None
      } else {
        Some(value)
      }
    None => None
  }
  if forward is Some(_) || effective_new_group is Some(_) {
    let parameters : Array[@protocol.MessageParameter] = []
    match forward {
      Some(enabled) => parameters.push(Forward(enabled))
      None => ()
    }
    match effective_new_group {
      Some(value) => parameters.push(NewGroupRequest(value))
      None => ()
    }
    self.send_upstream_update(conn, subscription, hub, parameters)
  }
}

///|
fn RelayCore::flush_pending_publish_source_update(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
  publisher : PublisherRef,
  hub : HubTrack,
) -> Unit {
  let forward = publisher.pending_forward
  let new_group = publisher.pending_new_group
  publisher.pending_forward = None
  publisher.pending_new_group = None
  let effective_new_group = match new_group {
    Some(value) =>
      if new_group_request_suppressed(
          hub,
          publisher.outstanding_new_group,
          None,
          value,
        ) {
        None
      } else {
        Some(value)
      }
    None => None
  }
  if forward is Some(_) || effective_new_group is Some(_) {
    let parameters : Array[@protocol.MessageParameter] = []
    match forward {
      Some(enabled) => parameters.push(Forward(enabled))
      None => ()
    }
    match effective_new_group {
      Some(value) => parameters.push(NewGroupRequest(value))
      None => ()
    }
    self.send_publish_source_update(
      conn, request_id, publisher, hub, parameters,
    )
  }
}

///|
fn RelayCore::handle_local_subscription_update_accepted(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
  response : @protocol.RequestOkMessage,
) -> Unit {
  let key = match publisher_source_for_request(conn, request_id) {
    Some(source) => source.track_key
    None => return
  }
  let hub = match self.tracks.get(key) {
    Some(value) => value
    None => return
  }
  match largest_object_parameter(response.parameters) {
    Some((group_id, object_id)) =>
      self.note_hub_largest_object(hub, group_id, object_id)
    None => ()
  }
  match conn.upstream_subscriptions.get(request_id) {
    Some(subscription) => {
      match forward_parameter_value(response.parameters) {
        Some(enabled) => subscription.paused = !enabled
        None => ()
      }
      subscription.rollback = None
      self.flush_pending_upstream_update(conn, subscription, hub)
    }
    None =>
      match conn.publishers.get(request_id) {
        Some(publisher) => {
          match forward_parameter_value(response.parameters) {
            Some(enabled) => publisher.forward = enabled
            None => ()
          }
          publisher.rollback = None
          self.flush_pending_publish_source_update(
            conn, request_id, publisher, hub,
          )
        }
        None => ()
      }
  }
}

///|
fn RelayCore::handle_local_subscription_update_rejected(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
) -> Unit {
  ignore(self)
  match conn.upstream_subscriptions.get(request_id) {
    Some(subscription) => {
      match subscription.rollback {
        Some((previous_paused, previous_outstanding)) => {
          subscription.paused = previous_paused
          subscription.outstanding_new_group = previous_outstanding
        }
        None => ()
      }
      subscription.rollback = None
      subscription.pending_forward = None
      subscription.pending_new_group = None
    }
    None =>
      match conn.publishers.get(request_id) {
        Some(publisher) => {
          match publisher.rollback {
            Some((previous_forward, previous_outstanding)) => {
              publisher.forward = previous_forward
              publisher.outstanding_new_group = previous_outstanding
            }
            None => ()
          }
          publisher.rollback = None
          publisher.pending_forward = None
          publisher.pending_new_group = None
        }
        None => ()
      }
  }
}
