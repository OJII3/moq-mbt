///|
fn relay_track_can_be_pushed_to(hub : HubTrack, connection_id : Int64) -> Bool {
  if hub.publishers.is_empty() {
    return false
  }
  for source in hub.publishers {
    if source.connection_id == connection_id {
      return false
    }
  }
  true
}

///|
fn link_holds_direct_subscription(
  link : SubscriberLink,
  track_key : String,
) -> Bool {
  if link.track_key != track_key || !link.active || link.done_sent {
    return false
  }
  match link.kind {
    RegisteredSubscription => true
    OutgoingPublishSubscription(_) => false
  }
}

///|
fn links_hold_direct_subscription(
  links : Map[Int64, SubscriberLink],
  track_key : String,
) -> Bool {
  for link_id in sorted_int64_keys(links) {
    guard links.get(link_id) is Some(link) else { continue }
    if link_holds_direct_subscription(link, track_key) {
      return true
    }
  }
  false
}

///|
fn pending_subscriptions_hold_track(
  pending : Array[PendingSubscription],
  connection_id : Int64,
  track_key : String,
) -> Bool {
  for entry in pending {
    if entry.connection_id == connection_id && entry.track_key == track_key {
      return true
    }
  }
  false
}

///|
fn RelayCore::connection_has_direct_subscription(
  self : RelayCore,
  conn : RelayConnection,
  track_key : String,
) -> Bool {
  if links_hold_direct_subscription(conn.links_by_id, track_key) {
    return true
  }
  pending_subscriptions_hold_track(
    self.pending_subscriptions,
    conn.id,
    track_key,
  )
}

///|
fn connection_other_subscription_overlaps(
  conn : RelayConnection,
  request_id : @session.RequestId,
  prefix : @protocol.TrackNamespace,
) -> Bool {
  for other_id in sorted_request_id_keys(conn.subscribe_tracks) {
    guard conn.subscribe_tracks.get(other_id) is Some(registration) else {
      continue
    }
    if other_id != request_id &&
      namespace_prefixes_overlap(registration.prefix, prefix) {
      return true
    }
  }
  false
}

///|
fn subscribe_tracks_registration(
  request_id : @session.RequestId,
  stream : @session.StreamId,
  prefix : @protocol.TrackNamespace,
  parameters : Array[@protocol.MessageParameter],
) -> SubscribeTracksRegistration {
  {
    request_id,
    stream,
    prefix,
    parameters,
    include_properties: @protocol.include_properties_requested(parameters),
    skipped: {},
  }
}

///|
fn outgoing_publish_properties(
  registration : SubscribeTracksRegistration,
  hub : HubTrack,
) -> Bytes {
  if registration.include_properties {
    hub.properties
  } else {
    b""
  }
}

///|
fn outgoing_publish_parameters(
  registration : SubscribeTracksRegistration,
) -> Array[@protocol.MessageParameter] {
  subscribe_tracks_publish_parameters(registration.parameters)
}

///|
fn RelayCore::handle_subscribe_tracks_notice(
  self : RelayCore,
  conn : RelayConnection,
  notice : @session.SubscribeTracksNotice,
) -> Unit {
  match notice {
    PeerSubscribeTracksRequestedNotice(token, prefix, parameters) =>
      self.handle_subscribe_tracks_requested(conn, token, prefix, parameters)
    PeerSubscribeTracksUpdateRequestedNotice(update, prefix, _parameters) =>
      self.handle_subscribe_tracks_update_requested(conn, update, prefix)
    PeerSubscribeTracksRejectedNotice(token, _error) =>
      self.remove_subscribe_tracks_registration(conn, token.request_id())
    PeerSubscribeTracksUpdateRejectedNotice(update, _error) =>
      self.remove_subscribe_tracks_registration(conn, update.request_id())
    PeerSubscribeTracksEndedNotice(token) =>
      self.remove_subscribe_tracks_registration(conn, token.request_id())
    _ => ()
  }
}

///|
fn RelayCore::handle_subscribe_tracks_requested(
  self : RelayCore,
  conn : RelayConnection,
  token : @session.InboundRequest,
  prefix : @protocol.TrackNamespace,
  parameters : Array[@protocol.MessageParameter],
) -> Unit {
  if prefix.is_reserved() ||
    @protocol.parameters_reference_reserved_namespace(parameters) {
    match
      self
      .stamp(conn)
      .reject_subscribe_tracks(
        token,
        @protocol.RequestErrorMessage::does_not_exist(),
      ) {
      Ok(_) => ()
      Err(Driver(_)) => self.queue_cleanup(conn.id)
      Err(Session(error)) => self.record_session_error(conn.id, error)
    }
    return
  }
  if connection_other_subscription_overlaps(conn, token.request_id(), prefix) {
    match
      self
      .stamp(conn)
      .reject_subscribe_tracks(
        token,
        @protocol.RequestErrorMessage::prefix_overlap(),
      ) {
      Ok(_) => ()
      Err(Driver(_)) => self.queue_cleanup(conn.id)
      Err(Session(error)) => self.record_session_error(conn.id, error)
    }
    return
  }
  match self.stamp(conn).accept_subscribe_tracks(token) {
    Ok(_) => ()
    Err(Driver(_)) => {
      self.queue_cleanup(conn.id)
      return
    }
    Err(Session(error)) => {
      self.record_session_error(conn.id, error)
      return
    }
  }
  let request_id = token.request_id()
  let registration = subscribe_tracks_registration(
    request_id,
    token.stream(),
    prefix,
    parameters,
  )
  conn.subscribe_tracks[request_id] = registration
  self.push_matching_tracks_to_registration(conn, registration)
}

///|
fn RelayCore::handle_subscribe_tracks_update_requested(
  self : RelayCore,
  conn : RelayConnection,
  update : @session.InboundRequestUpdate,
  prefix : @protocol.TrackNamespace,
) -> Unit {
  let request_id = update.request_id()
  if prefix.is_reserved() {
    match
      self
      .stamp(conn)
      .reject_subscribe_tracks_update(
        update,
        @protocol.RequestErrorMessage::does_not_exist(),
      ) {
      Ok(_) => self.remove_subscribe_tracks_registration(conn, request_id)
      Err(Driver(_)) => self.queue_cleanup(conn.id)
      Err(Session(error)) => self.record_session_error(conn.id, error)
    }
    return
  }
  if connection_other_subscription_overlaps(conn, request_id, prefix) {
    match
      self
      .stamp(conn)
      .reject_subscribe_tracks_update(
        update,
        @protocol.RequestErrorMessage::prefix_overlap(),
      ) {
      Ok(_) => self.remove_subscribe_tracks_registration(conn, request_id)
      Err(Driver(_)) => self.queue_cleanup(conn.id)
      Err(Session(error)) => self.record_session_error(conn.id, error)
    }
    return
  }
  let response = @protocol.RequestOkMessage::{
    parameters: [],
    properties: b"",
  }
  match self.stamp(conn).accept_subscribe_tracks_update(update, response) {
    Ok(_) =>
      match conn.subscribe_tracks.get(request_id) {
        Some(registration) if registration.stream == update.stream() => {
          registration.prefix = prefix
          registration.skipped.clear()
          self.stop_outgoing_publishes_for_registration(
            conn,
            request_id,
            Some(prefix),
          )
          self.push_matching_tracks_to_registration(conn, registration)
        }
        _ => ()
      }
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(error)) => {
      self.record_session_error(conn.id, error)
      let error = @protocol.RequestErrorMessage::internal_error()
      match self.stamp(conn).reject_subscribe_tracks_update(update, error) {
        Ok(_) => self.remove_subscribe_tracks_registration(conn, request_id)
        Err(Driver(_)) => self.queue_cleanup(conn.id)
        Err(Session(error)) => self.record_session_error(conn.id, error)
      }
    }
  }
}

///|
fn RelayCore::remove_subscribe_tracks_registration(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
) -> Unit {
  conn.subscribe_tracks.remove(request_id)
  self.stop_outgoing_publishes_for_registration(conn, request_id, None)
}

///|
fn RelayCore::stop_outgoing_publishes_for_registration(
  self : RelayCore,
  conn : RelayConnection,
  subscribe_tracks_request_id : @session.RequestId,
  keep_prefix : @protocol.TrackNamespace?,
) -> Unit {
  let request_ids : Array[@session.RequestId] = []
  for request_id in sorted_request_id_keys(conn.outgoing_publishes) {
    guard conn.outgoing_publishes.get(request_id) is Some(state) else {
      continue
    }
    if state.subscribe_tracks_request_id != subscribe_tracks_request_id {
      continue
    }
    let keep = match keep_prefix {
      Some(prefix) => track_has_namespace_prefix(state.track, prefix)
      None => false
    }
    if !keep {
      request_ids.push(request_id)
    }
  }
  for request_id in request_ids {
    if conn.closing || self.port_failed(conn) {
      break
    }
    self.stop_outgoing_publish(conn, request_id)
  }
}

///|
fn RelayCore::stop_outgoing_publish(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
) -> Unit {
  let state = match conn.outgoing_publishes.get(request_id) {
    Some(value) => value
    None => return
  }
  if !state.accepted || !state.link_created {
    conn.outgoing_publishes.remove(request_id)
    match self.stamp(conn).cancel_request(request_id) {
      Ok(_) => ()
      Err(Driver(_)) => self.queue_cleanup(conn.id)
      Err(Session(error)) => self.record_session_error(conn.id, error)
    }
    return
  }
  let link = match state.link_id {
    Some(link_id) => conn.links_by_id.get(link_id)
    None => None
  }
  match link {
    Some(value) if value.active && !value.done_sent =>
      self.begin_link_stop(conn, value)
    _ => conn.outgoing_publishes.remove(request_id)
  }
}

///|
fn RelayCore::expire_outgoing_publishes(self : RelayCore) -> Unit {
  let now = self.now_ms
  for id in self.connection_ids() {
    guard self.connections.get(id) is Some(conn) else { continue }
    if conn.closing || self.port_failed(conn) {
      continue
    }
    let expired : Array[@session.RequestId] = []
    for request_id in sorted_request_id_keys(conn.outgoing_publishes) {
      guard conn.outgoing_publishes.get(request_id) is Some(state) else {
        continue
      }
      match state.deadline_ms {
        Some(deadline) => if deadline <= now { expired.push(request_id) }
        None => ()
      }
    }
    for request_id in expired {
      if conn.closing || self.port_failed(conn) {
        break
      }
      guard conn.outgoing_publishes.get(request_id) is Some(state) else {
        continue
      }
      let has_link = match state.link_id {
        Some(link_id) => conn.links_by_id.get(link_id) is Some(_)
        None => false
      }
      if has_link {
        state.deadline_ms = None
        self.stop_outgoing_publish(conn, request_id)
      } else {
        conn.outgoing_publishes.remove(request_id)
        if !(state.accepted && state.link_created) {
          match self.stamp(conn).cancel_request(request_id) {
            Ok(_) => ()
            Err(Driver(_)) => self.queue_cleanup(conn.id)
            Err(Session(error)) => self.record_session_error(conn.id, error)
          }
        }
      }
    }
  }
}

///|
fn RelayCore::push_matching_tracks_to_registration(
  self : RelayCore,
  conn : RelayConnection,
  registration : SubscribeTracksRegistration,
) -> Unit {
  for key in sorted_string_keys(self.tracks) {
    if conn.closing || self.port_failed(conn) || conn.draining {
      break
    }
    guard self.tracks.get(key) is Some(hub) else { continue }
    self.push_track_to_subscribe_tracks_registration(
      conn, registration, key, hub,
    )
  }
}

///|
fn RelayCore::push_track_to_subscribe_tracks_registration(
  self : RelayCore,
  conn : RelayConnection,
  registration : SubscribeTracksRegistration,
  key : String,
  hub : HubTrack,
) -> Unit {
  if !track_has_namespace_prefix(hub.track, registration.prefix) {
    return
  }
  if hub.track.is_reserved_namespace() {
    return
  }
  if !relay_track_can_be_pushed_to(hub, conn.id) {
    return
  }
  if relay_has_unknown_mandatory_track_property(hub.properties) {
    self.send_publish_skipped(conn, registration, key, hub.track)
    return
  }
  if outgoing_publish_map_has_track(conn.outgoing_publishes, key) {
    return
  }
  if self.connection_has_direct_subscription(conn, key) {
    return
  }
  let allows = if registration.parameters.is_empty() {
    true
  } else {
    match
      self
      .stamp(conn)
      .subscribe_tracks_allows_track(registration.request_id, hub.properties) {
      Ok(value) => value
      Err(Driver(_)) => {
        self.queue_cleanup(conn.id)
        return
      }
      Err(Session(error)) => {
        self.record_session_error(conn.id, error)
        return
      }
    }
  }
  if allows {
    self.start_outgoing_publish(conn, registration, key, hub)
  } else {
    self.send_publish_skipped(conn, registration, key, hub.track)
  }
}

///|
fn RelayCore::send_publish_skipped(
  self : RelayCore,
  conn : RelayConnection,
  registration : SubscribeTracksRegistration,
  key : String,
  track : @protocol.TrackName,
) -> Unit {
  if registration.skipped.contains(key) {
    return
  }
  match self.stamp(conn).publish_skipped(registration.request_id, track) {
    Ok(_) => registration.skipped[key] = true
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(error)) => self.record_session_error(conn.id, error)
  }
}

///|
fn RelayCore::start_outgoing_publish(
  self : RelayCore,
  conn : RelayConnection,
  registration : SubscribeTracksRegistration,
  key : String,
  hub : HubTrack,
) -> Unit {
  if conn.draining || self.draining {
    return
  }
  let track_alias = match self.stamp(conn).allocate_track_alias() {
    Ok(value) => value
    Err(Driver(_)) => {
      self.queue_cleanup(conn.id)
      return
    }
    Err(Session(error)) => {
      self.record_session_error(conn.id, error)
      return
    }
  }
  let request_id = match
    self
    .stamp(conn)
    .publish_track(
      hub.track,
      track_alias,
      properties=outgoing_publish_properties(registration, hub),
      parameters=outgoing_publish_parameters(registration),
    ) {
    Ok(value) => value
    Err(Driver(_)) => {
      self.queue_cleanup(conn.id)
      return
    }
    Err(Session(error)) => {
      self.record_session_error(conn.id, error)
      return
    }
  }
  conn.outgoing_publishes[request_id] = {
    track_key: key,
    track: hub.track,
    track_alias,
    subscribe_tracks_request_id: registration.request_id,
    subscriber_priority: subscriber_priority_from_parameters(
      registration.parameters,
    ),
    group_order: link_group_order(registration.parameters, hub.properties),
    forward: @protocol.forward_requested(registration.parameters),
    request_stream: None,
    accepted: false,
    link_created: false,
    link_id: None,
    deadline_ms: self.request_wait_deadline(),
    malformed: false,
  }
}

///|
fn RelayCore::publish_track_to_subscribe_tracks(
  self : RelayCore,
  key : String,
) -> Unit {
  let hub = match self.tracks.get(key) {
    Some(value) => value
    None => return
  }
  if hub.publishers.is_empty() {
    return
  }
  for id in self.connection_ids() {
    guard self.connections.get(id) is Some(conn) else { continue }
    if conn.closing || self.port_failed(conn) || conn.draining {
      continue
    }
    for request_id in sorted_request_id_keys(conn.subscribe_tracks) {
      if conn.closing || self.port_failed(conn) || conn.draining {
        break
      }
      guard conn.subscribe_tracks.get(request_id) is Some(registration) else {
        continue
      }
      self.push_track_to_subscribe_tracks_registration(
        conn, registration, key, hub,
      )
    }
  }
}

///|
fn RelayCore::handle_outgoing_request_opened(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
  stream : @session.StreamId,
) -> Unit {
  match conn.outgoing_publishes.get(request_id) {
    Some(state) => {
      state.request_stream = Some(stream)
      self.maybe_create_outgoing_publish_link(conn, request_id, state)
    }
    None => ()
  }
}

///|
fn RelayCore::handle_local_publish_accepted(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
  _track : @protocol.TrackName,
  _track_alias : @session.TrackAlias,
) -> Unit {
  match conn.outgoing_publishes.get(request_id) {
    Some(state) => {
      state.accepted = true
      self.maybe_create_outgoing_publish_link(conn, request_id, state)
    }
    None => ()
  }
}

///|
fn RelayCore::finish_unlinked_outgoing_publish(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
  stream : @session.StreamId,
  code : UInt64,
) -> Unit {
  match conn.outgoing_publishes.remove_and_get(request_id) {
    Some(_) => ()
    None => return
  }
  if conn.closing || self.port_failed(conn) {
    return
  }
  match self.stamp(conn).publish_done(stream, code, b"") {
    Ok(_) => ()
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(error)) => self.record_session_error(conn.id, error)
  }
}

///|
fn RelayCore::maybe_create_outgoing_publish_link(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
  state : OutgoingPublish,
) -> Unit {
  if state.link_created || !state.accepted {
    return
  }
  guard state.request_stream is Some(stream) else { return }
  let hub = match self.tracks.get(state.track_key) {
    Some(value) => value
    None => {
      self.finish_unlinked_outgoing_publish(
        conn,
        request_id,
        stream,
        if state.malformed {
          @protocol.publish_done_malformed_track
        } else {
          @protocol.publish_done_track_ended
        },
      )
      return
    }
  }
  if state.malformed || !relay_track_can_be_pushed_to(hub, conn.id) {
    self.finish_unlinked_outgoing_publish(
      conn,
      request_id,
      stream,
      if state.malformed {
        @protocol.publish_done_malformed_track
      } else {
        @protocol.publish_done_track_ended
      },
    )
    return
  }
  state.link_created = true
  state.deadline_ms = None
  let link_id = self.next_link_id
  self.next_link_id = link_id + 1L
  state.link_id = Some(link_id)
  let link = SubscriberLink::{
    id: link_id,
    connection_id: conn.id,
    subscription_stream: stream,
    track_key: state.track_key,
    track_alias: state.track_alias,
    kind: OutgoingPublishSubscription(request_id),
    subscriber_priority: state.subscriber_priority,
    publisher_priority: @protocol.default_publisher_priority(hub.properties).unwrap_or(
      @protocol.default_priority,
    ),
    group_order: state.group_order,
    forward: state.forward,
    subscription_parameters: [],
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
  hub.links[link_id] = link
  hub.invalidate_sorted_link_ids()
  conn.links_by_stream[stream] = link
  conn.links_by_id[link_id] = link
  match hub.largest_object {
    Some((group_id, object_id)) =>
      match
        self
        .stamp(conn)
        .set_largest_published_location(request_id, group_id, object_id) {
        Ok(_) => ()
        Err(Driver(_)) => self.queue_cleanup(conn.id)
        Err(Session(error)) => self.record_session_error(conn.id, error)
      }
    None => ()
  }
}

///|
fn RelayCore::handle_local_subscription_ended(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
  stream : @session.StreamId,
) -> Unit {
  if conn.upstream_subscriptions.contains(request_id) {
    self.remove_publisher_ref(
      conn, request_id, @protocol.publish_done_track_ended, b"",
    )
  }
  let outgoing = match conn.outgoing_publishes.get(request_id) {
    Some(value) => value
    None => return
  }
  conn.outgoing_publishes.remove(request_id)
  guard conn.links_by_stream.get(stream) is Some(link) else { return }
  let matches = match link.kind {
    OutgoingPublishSubscription(link_request_id) =>
      link_request_id == request_id
    _ => false
  }
  if !matches {
    return
  }
  let mut restart_subscribe_tracks : @session.RequestId? = None
  if link.stopping {
    restart_subscribe_tracks = Some(outgoing.subscribe_tracks_request_id)
  }
  if link.active {
    link.active = false
    link.done_sent = true
    link.pending_done = None
    link.drain_deadline_ms = None
    conn.stopping_links.remove(link.id)
    link.retry_on_timer = false
    self.drop_link_targets(conn, link)
    match self.tracks.get(link.track_key) {
      Some(track) => {
        track.links.remove(link.id)
        track.invalidate_sorted_link_ids()
      }
      None => ()
    }
    remove_link_maps(conn, link)
    for fill_request_id in remove_fill_mappings_for_link(conn, link.id) {
      self.drop_fetch_response(conn, fill_request_id)
    }
    link.fill_pending = 0
  } else {
    remove_link_maps(conn, link)
  }
  self.maybe_remove_empty_track(link.track_key)
  self.restart_stopped_outgoing_publish(
    conn,
    link.track_key,
    restart_subscribe_tracks,
  )
}
