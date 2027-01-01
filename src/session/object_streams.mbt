///|
/// The subscription may come from an accepted inbound SUBSCRIBE or a local
/// PUBLISH.
/// @effects-api
fn Session::open_object_stream(
  self : Session,
  subscription_stream : StreamId,
  header : @protocol.SubgroupHeader,
) -> Result[(ObjectStreamToken, Array[SessionAction]), SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let publisher_request_id = match
    self.active_subscription_publisher(subscription_stream) {
    Ok(publisher) => publisher.publisher_request_id
    Err(error) => return Err(error)
  }
  let publisher_request = match
    self.requests.track_request(publisher_request_id) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  if !self.subscription_is_active(subscription_stream) {
    return Err(SubscriptionNotAccepted)
  }
  let publisher_alias = match publisher_request.track_alias {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  if TrackAlias(header.track_alias) != publisher_alias {
    return Err(Track(AliasMismatch))
  }
  match
    self.require_delivery_timeout_capability(
      subscription_stream, @protocol.track_property_subgroup_delivery_timeout,
    ) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let token = self.objects.open_pending(subscription_stream, header)
  self.link_pending_object_stream(subscription_stream, token)
  let actions = self.finish_actions([OpenStream(Unidirectional, Object(token))])
  self.observe_group_id(publisher_request_id, header.group_id)
  Ok((token, actions))
}

///|
/// Timed operations use the latest `Clock` event; raw Sans-I/O sessions need a
/// fresh `Clock` event immediately before this operation.
/// @effects-api
fn Session::send_object(
  self : Session,
  stream : StreamId,
  frame : @protocol.SubgroupFrame,
) -> Result[Array[SessionAction], SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  guard self.streams.outgoing(stream) is Some(outgoing) else {
    return Err(UnknownStream)
  }
  let subscription = match
    self.active_published_subscription(outgoing.subscription_stream) {
    Some(value) => value
    None => return Err(SubscriptionNotAccepted)
  }
  if !subscription.forward {
    return Err(SubscriptionNotAccepted)
  }
  if outgoing.finishing || outgoing.partial_object is Some(_) {
    return Err(UnexpectedMessage)
  }
  let subgroup_id = outgoing_subgroup_id(
    outgoing.header,
    outgoing.resolved_subgroup_id,
    frame.object_id,
  )
  if !subscription_allows_object(
      subscription.resolved_filter,
      subscription.resolved_range_filters,
      outgoing.header.group_id,
      frame.object_id,
      subgroup_id,
      outgoing.header.publisher_priority,
      frame.properties,
    ) {
    return Err(SubscriptionNotAccepted)
  }
  if outgoing.resolved_subgroup_id is None {
    outgoing.resolved_subgroup_id = subgroup_id
  }
  match
    self.ensure_delivery_clock_timeouts(
      subscription.object_timeout,
      subscription.subgroup_timeout,
    ) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let now_ms = self.current_time()
  let bytes = match encode_outgoing_object(outgoing, frame) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  self.note_published_location(
    subscription.publisher_request_id,
    outgoing.header.group_id,
    frame.object_id,
  )
  Ok(
    self.finish_actions([
      object_chunk_action_with_timeout(
        stream,
        bytes,
        now_ms,
        subscription.object_timeout,
      ),
    ]),
  )
}

///|
fn Session::add_pending_joining_location(
  self : Session,
  publisher_request_id : RequestId,
  stream : StreamId,
) -> Unit {
  self.requests.add_pending_joining_location(publisher_request_id, stream)
}

///|
fn Session::remove_pending_joining_location(
  self : Session,
  publisher_request_id : RequestId,
  stream : StreamId,
) -> Unit {
  self.requests.remove_pending_joining_location(publisher_request_id, stream)
}

///|
fn Session::subscription_matches_publisher(
  self : Session,
  stream : StreamId,
  subscription : PublishedSubscription,
  publisher_request_id : RequestId,
) -> Bool {
  match self.subscription_stream_publisher(stream) {
    Some(publisher) if !publisher.local_publish() =>
      publisher.publisher_request_id == publisher_request_id
    _ => subscription.request_id == publisher_request_id
  }
}

///|
fn Session::inbound_subscription_for_stream(
  self : Session,
  stream : StreamId,
) -> InboundSubscription? {
  match self.streams.owner(stream) {
    Some(owner) if owner.family() == InboundSubscriptionFamily =>
      self.requests.inbound_subscription(stream)
    _ => None
  }
}

///|
fn Session::note_published_location(
  self : Session,
  publisher_request_id : RequestId,
  group_id : UInt64,
  object_id : UInt64,
) -> Unit {
  match self.requests.largest_published_location(publisher_request_id) {
    Some((previous_group, previous_object)) if previous_group > group_id ||
      (previous_group == group_id && previous_object >= object_id) => ()
    _ =>
      self.requests.set_largest_published_location(
        publisher_request_id,
        (group_id, object_id),
      )
  }
  self.observe_group_id(publisher_request_id, group_id)
  let streams = self.requests.pending_joining_locations(publisher_request_id)
  let mut index = 0
  while index < streams.length() {
    let stream = streams[index]
    let mut remove = false
    match self.requests.published_subscription(stream) {
      Some(subscription) =>
        if subscription.joining_location is None && subscription.forward {
          if self.subscription_matches_publisher(
              stream, subscription, publisher_request_id,
            ) {
            subscription.joining_location = Some({
              group: group_id,
              object: object_id,
            })
            remove = true
          }
        } else {
          remove = true
        }
      None => remove = true
    }
    if remove {
      ignore(streams.remove(index))
    } else {
      index = index + 1
    }
  }
}

///|
/// Advances the largest published location of a locally initiated, accepted,
/// nonterminal publishing request monotonically and resolves pending joining
/// subscriptions from the new tail. A location at or before the existing tail
/// leaves all state unchanged.
/// @effects-api
fn Session::set_largest_published_location(
  self : Session,
  request_id : RequestId,
  group_id : UInt64,
  object_id : UInt64,
) -> Result[Unit, SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let request = match self.requests.track_request(request_id) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  if request.kind != Publishing ||
    !request.locally_initiated ||
    !request.is_accepted() ||
    request.is_terminal() {
    return Err(UnexpectedMessage)
  }
  let advances = match self.requests.largest_published_location(request_id) {
    None => true
    Some((group, object)) =>
      group_id > group || (group_id == group && object_id > object)
  }
  if advances {
    self.note_published_location(request_id, group_id, object_id)
  }
  Ok(())
}

///|
/// The Subgroup timer starts at the latest `Clock` event; raw Sans-I/O sessions
/// need a fresh `Clock` immediately beforehand.
/// @effects-api
fn Session::finish_object_stream(
  self : Session,
  stream : StreamId,
) -> Result[Array[SessionAction], SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  guard self.streams.outgoing(stream) is Some(outgoing) else {
    return Err(UnknownStream)
  }
  if outgoing.finishing || outgoing.partial_object is Some(_) {
    return Err(UnexpectedMessage)
  }
  match
    self.require_delivery_timeout_capability(
      outgoing.subscription_stream,
      @protocol.track_property_subgroup_delivery_timeout,
    ) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match self.ensure_delivery_clock(outgoing.subscription_stream) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let now_ms = self.current_time()
  outgoing.finishing = true
  let delivery_deadline_ms = self.subgroup_deadline(
    outgoing.subscription_stream,
    now_ms,
  )
  self.deadlines.set(OutgoingObjectDelivery(stream), delivery_deadline_ms)
  Ok(self.finish_actions([SendFin(stream, b"")]))
}

///|
/// If the owning subscription has a pending failure and no Object streams
/// remain, the subscription finishes with PUBLISH_DONE.
/// @effects-api
fn Session::abort_object_stream(
  self : Session,
  stream : StreamId,
  code : UInt64,
) -> Result[Array[SessionAction], SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  self.abort_outgoing_object_stream(stream, code)
}

///|
/// Requires all object streams for this subscription to be finished.
/// @effects-api
fn Session::publish_done(
  self : Session,
  subscription_stream : StreamId,
  code : UInt64,
  reason : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let publisher = match
    self.active_subscription_publisher(subscription_stream) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  let request_id = publisher.subscription_request_id
  let local_publish = publisher.local_publish()
  guard self.requests.published_subscription(subscription_stream)
    is Some(subscription) else {
    return Err(UnexpectedMessage)
  }
  if !subscription.pending_updates.is_empty() {
    return Err(RequestUpdatePending)
  }
  let mut fill_open = false
  for (_, fetch) in self.requests.all_fetches() {
    if fetch.fill &&
      fetch.fill_owner == Some(subscription.request_id) &&
      !fetch.core.state.is_terminal() {
      fill_open = true
    }
  }
  if subscription.open_stream_count != 0UL ||
    fill_open ||
    self.has_pending_object_streams(subscription_stream) {
    return Err(Track(ObjectStreamsStillOpen))
  }
  let message = @protocol.PublishDoneMessage::{
    code,
    stream_count: subscription.opened_stream_count,
    reason,
  }
  let bytes = match @protocol.encode_publish_done(message) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  if local_publish {
    let request = match self.requests.track_request(request_id) {
      Some(value) => value
      None => return Err(UnknownRequest)
    }
    request.mark_terminal()
  } else {
    let inbound = match
      self.requests.inbound_subscription(subscription_stream) {
      Some(value) => value
      None => return Err(UnknownRequest)
    }
    inbound.core.state = Terminal
    self.requests.relink_inbound_subscription(
      subscription_stream,
      inbound.publisher_request_id,
    )
  }
  self.note_request_local_fin(subscription_stream)
  self.emit_notice(Publish(PublishDoneNotice(request_id, message)))
  let fill_actions = self.remove_fill_fetches(subscription.request_id, 0UL)
  Ok(self.finish_actions(fill_actions + [SendFin(subscription_stream, bytes)]))
}
