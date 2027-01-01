///|
fn Session::receive_object_datagram(
  self : Session,
  bytes : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  let datagram = match @protocol.decode_datagram(bytes) {
    Complete(Object(value), consumed) =>
      if consumed == bytes.length() {
        value
      } else {
        return Err(UnexpectedPeerMessage)
      }
    Complete(Padding, consumed) =>
      if consumed == bytes.length() {
        return Ok([])
      } else {
        return Err(UnexpectedPeerMessage)
      }
    Invalid(error) => {
      if error.field == ObjectPropertiesField {
        match @protocol.peek_object_datagram_track_alias(bytes) {
          Some(datagram_alias) =>
            match
              self.requests.track_alias_request(TrackAlias(datagram_alias)) {
              Some(request_id) =>
                match self.requests.track_request(request_id) {
                  Some(request) if request.kind == Subscribing &&
                    !request.core.lifetime.cancelled =>
                    if !request.is_accepted() && !request.is_terminal() {
                      self.hold_early_datagram(
                        TrackAlias(datagram_alias),
                        bytes,
                      )
                    } else {
                      let reason = malformed_reason_for_object_property_cause(
                        error.cause(),
                      )
                      return Ok(
                        self.handle_malformed_track(
                          request.track,
                          reason,
                          Some(request_id),
                          false,
                        ),
                      )
                    }
                  _ => ()
                }
              None =>
                self.hold_early_datagram(TrackAlias(datagram_alias), bytes)
            }
          None => ()
        }
        return Ok([])
      }
      return Err(UnexpectedPeerMessage)
    }
    _ => return Err(UnexpectedPeerMessage)
  }
  let track_alias = TrackAlias(datagram.track_alias)
  match self.requests.track_alias_request(track_alias) {
    Some(request_id) =>
      match self.requests.track_request(request_id) {
        Some(request) =>
          if request.can_receive_object_data() {
            let priority = match datagram.publisher_priority {
              Some(value) => value
              None => request_default_priority(request)
            }
            match
              self.validate_received_object(
                request.track,
                datagram.group_id,
                datagram.object_id,
                None,
                priority,
                datagram.status,
                datagram.properties,
                datagram.payload,
                object_delivery_mode_datagram(),
              ) {
              Valid =>
                self.emit_notice(
                  Datagram(
                    ObjectDatagramReceivedNotice(
                      request_id,
                      request.track,
                      datagram,
                    ),
                  ),
                )
              Malformed(reason) =>
                return Ok(
                  self.handle_malformed_track(
                    request.track,
                    reason,
                    Some(request_id),
                    false,
                  ),
                )
              AlreadyMalformed =>
                return Ok(self.enforce_malformed_track(request.track))
            }
          } else if request.kind == Subscribing &&
            !request.is_accepted() &&
            !request.is_terminal() &&
            !request.core.lifetime.cancelled {
            self.hold_early_datagram(track_alias, bytes)
          }
        None => ()
      }
    None => self.hold_early_datagram(track_alias, bytes)
  }
  Ok([])
}

///|
/// Send one Object Datagram for an active local or peer subscription. The
/// `DatagramQueued` and `DatagramLocalWriteFailed` notices refer to the returned
/// token.
/// @effects-api
fn Session::send_object_datagram(
  self : Session,
  subscription_stream : StreamId,
  datagram : @protocol.ObjectDatagram,
) -> Result[(DatagramToken, Array[SessionAction]), SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if !self.subscription_is_active(subscription_stream) {
    return Err(SubscriptionNotAccepted)
  }
  let publisher_request_id = match
    self.active_subscription_publisher(subscription_stream) {
    Ok(publisher) => publisher.publisher_request_id
    Err(error) => return Err(error)
  }
  let publisher = match self.requests.track_request(publisher_request_id) {
    Some(value) => value
    None => return Err(UnknownStream)
  }
  let publisher_alias = match publisher.track_alias {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  if TrackAlias(datagram.track_alias) != publisher_alias {
    return Err(Track(AliasMismatch))
  }
  let subscription = match
    self.requests.published_subscription(subscription_stream) {
    Some(value) => value
    None => return Err(SubscriptionNotAccepted)
  }
  if !subscription.forward {
    return Err(SubscriptionNotAccepted)
  }
  if !subscription_allows_object(
      subscription.resolved_filter,
      subscription.resolved_range_filters,
      datagram.group_id,
      datagram.object_id,
      None,
      datagram.publisher_priority,
      datagram.properties,
    ) {
    return Err(SubscriptionNotAccepted)
  }
  let bytes = match @protocol.encode_object_datagram(datagram) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  if !self.capabilities.datagram_send_enabled {
    return Err(DatagramSendUnavailable)
  }
  if bytes.length() > self.capabilities.max_datagram_length {
    return Err(
      DatagramTooLarge(bytes.length(), self.capabilities.max_datagram_length),
    )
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
  self.note_published_location(
    publisher_request_id,
    datagram.group_id,
    datagram.object_id,
  )
  let token = self.objects.allocate_datagram_token()
  self.objects.record_datagram_track(
    token,
    publisher.track,
    self.config.max_datagram_token_tracks,
  )
  self.emit_notice(Datagram(DatagramQueuedNotice(token)))
  Ok(
    (
      token,
      self.finish_actions([
        object_datagram_action_with_timeout(
          token,
          bytes,
          now_ms,
          subscription.object_timeout,
          subscription.subgroup_timeout,
        ),
      ]),
    ),
  )
}

///|
/// Sends one Object Datagram to every active forwarding subscription of every
/// active local Publishing request for `track`. Subscriptions whose filter
/// excludes the Object are skipped; returns the tokens of the queued Datagrams.
/// @effects-api
fn Session::send_object_datagram_for_track(
  self : Session,
  track : @protocol.TrackName,
  datagram : @protocol.ObjectDatagram,
) -> Result[(Array[DatagramToken], Array[SessionAction]), SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let publishers : Map[RequestId, TrackAlias] = Map([])
  let mut base_alias : TrackAlias? = None
  for (request_id, request) in self.requests.all_track_requests() {
    if request.locally_initiated &&
      request.kind == Publishing &&
      request.is_accepted() &&
      !request.is_terminal() &&
      request.track == track {
      match request.track_alias {
        Some(track_alias_value) => {
          publishers[request_id] = track_alias_value
          if base_alias is None {
            base_alias = Some(track_alias_value)
          }
        }
        None => ()
      }
    }
  }
  guard base_alias is Some(base_alias) else { return Err(UnknownRequest) }
  if !self.capabilities.datagram_send_enabled {
    return Err(DatagramSendUnavailable)
  }
  let probe = match
    @protocol.encode_object_datagram({
      ..datagram,
      track_alias: base_alias.to_uint64(),
    }) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  if probe.length() > self.capabilities.max_datagram_length {
    return Err(
      DatagramTooLarge(probe.length(), self.capabilities.max_datagram_length),
    )
  }
  let tokens : Array[DatagramToken] = []
  let actions : Array[SessionAction] = []
  let queued_notices : Array[SessionNotice] = []
  let now_ms = self.current_time()
  for
    (subscription_stream, subscription) in self.requests.all_published_subscriptions() {
    let inbound = match
      self.inbound_subscription_for_stream(subscription_stream) {
      Some(value) => value
      None => continue
    }
    let publisher_request_id = match inbound.publisher_request_id {
      Some(value) => value
      None => continue
    }
    let track_alias = match publishers.get(publisher_request_id) {
      Some(value) => value
      None => continue
    }
    if !inbound.core.state.is_accepted() || !subscription.forward {
      continue
    }
    if !subscription_allows_object(
        subscription.resolved_filter,
        subscription.resolved_range_filters,
        datagram.group_id,
        datagram.object_id,
        None,
        datagram.publisher_priority,
        datagram.properties,
      ) {
      continue
    }
    match
      self.ensure_delivery_clock_timeouts(
        subscription.object_timeout,
        subscription.subgroup_timeout,
      ) {
      Ok(_) => ()
      Err(error) => return Err(error)
    }
    let bytes = if track_alias == base_alias {
      probe
    } else {
      match
        @protocol.encode_object_datagram({
          ..datagram,
          track_alias: track_alias.to_uint64(),
        }) {
        Ok(value) => value
        Err(error) => return Err(Encoding(error))
      }
    }
    if bytes.length() > self.capabilities.max_datagram_length {
      return Err(
        DatagramTooLarge(bytes.length(), self.capabilities.max_datagram_length),
      )
    }
    let token = self.objects.allocate_datagram_token()
    self.objects.record_datagram_track(
      token,
      track,
      self.config.max_datagram_token_tracks,
    )
    tokens.push(token)
    actions.push(
      object_datagram_action_with_timeout(
        token,
        bytes,
        now_ms,
        subscription.object_timeout,
        subscription.subgroup_timeout,
      ),
    )
    queued_notices.push(Datagram(DatagramQueuedNotice(token)))
  }
  for (publisher_request_id, _) in publishers {
    self.note_published_location(
      publisher_request_id,
      datagram.group_id,
      datagram.object_id,
    )
  }
  for notice in queued_notices {
    self.emit_notice(notice)
  }
  Ok((tokens, self.finish_actions(actions)))
}

///|
/// Return the track a Datagram token was sent for, or `None` when the token is
/// unknown or its record was evicted by `max_datagram_token_tracks`.
pub fn Session::datagram_track(
  self : Session,
  token : DatagramToken,
) -> @protocol.TrackName? {
  self.objects.datagram_track(token)
}
