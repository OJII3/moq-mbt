///|
priv struct PublishedSubscription {
  mut opened_stream_count : UInt64
  mut open_stream_count : UInt64
  mut parameters : Array[@protocol.MessageParameter]
  mut pending_updates : Array[PendingSubscriptionUpdate]
  mut pending_failure : @protocol.PublishDoneMessage?
  mut resolved_filter : ResolvedSubscriptionFilter?
  mut resolved_range_filters : ResolvedRangeFilters?
  request_id : RequestId
  publisher_request_id : RequestId
  mut joining_location : @protocol.FetchLocation?
  mut forward : Bool
  mut object_timeout : UInt64
  mut subgroup_timeout : UInt64
  core : RequestCore
}

///|
priv struct ResolvedSubscriptionFilter {
  start_group : UInt64
  start_object : UInt64
  end_group : UInt64?
  end_object : UInt64?
  impossible : Bool
}

///|
fn encode_outgoing_object(
  writer : OutgoingObjectStream,
  frame : @protocol.SubgroupFrame,
) -> Result[Bytes, SessionError] {
  match writer.previous_object_id {
    Some(previous) if frame.object_id <= previous =>
      return Err(Track(ObjectIdNotIncreasing))
    _ => ()
  }
  let encoded = match
    @protocol.encode_subgroup_frame(
      writer.header,
      writer.previous_object_id,
      frame,
    ) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  writer.previous_object_id = Some(frame.object_id)
  Ok(encoded)
}

///|
fn Session::has_pending_object_streams(
  self : Session,
  subscription_stream : StreamId,
) -> Bool {
  self.objects.has_pending_for(subscription_stream)
}

///|
fn subscription_allows_location(
  filter : ResolvedSubscriptionFilter?,
  group_id : UInt64,
  object_id : UInt64,
) -> Bool {
  match filter {
    None => true
    Some(window) =>
      @primitives.subscription_window_allows(
        window.start_group,
        window.start_object,
        window.end_group,
        window.end_object,
        window.impossible,
        group_id,
        object_id,
      )
  }
}

///|
fn outgoing_subgroup_id(
  header : @protocol.SubgroupHeader,
  resolved : UInt64?,
  object_id : UInt64,
) -> UInt64? {
  match header.subgroup_id_mode {
    Zero => Some(0UL)
    Explicit(subgroup_id) => Some(subgroup_id)
    FirstObject =>
      match resolved {
        Some(value) => Some(value)
        None => Some(object_id)
      }
    @protocol.SubgroupIdMode::.. => None
  }
}

///|
fn subscription_allows_object(
  location_filter : ResolvedSubscriptionFilter?,
  range_filters : ResolvedRangeFilters?,
  group_id : UInt64,
  object_id : UInt64,
  subgroup_id : UInt64?,
  publisher_priority : Byte?,
  properties : Bytes,
) -> Bool {
  if !subscription_allows_location(location_filter, group_id, object_id) {
    return false
  }
  match range_filters {
    Some(filters) =>
      filters.allows_object(
        subgroup_id, object_id, publisher_priority, properties,
      )
    None => true
  }
}

///|
fn resolve_subscription_filter(
  parameters : Array[@protocol.MessageParameter],
  largest : (UInt64, UInt64)?,
) -> ResolvedSubscriptionFilter? {
  for parameter in parameters {
    if parameter is LocationFilter(filter) {
      match filter {
        Unfiltered => return None
        RelativeStart(groups_back) => {
          let start_group = match largest {
            None => 0UL
            Some((group_id, _)) =>
              @primitives.relative_start_group(group_id, groups_back)
          }
          return Some({
            start_group,
            start_object: 0UL,
            end_group: None,
            end_object: None,
            impossible: false,
          })
        }
        NextObject => {
          let start = @primitives.next_object_start(
            match largest {
              None => None
              Some((group_id, object_id)) =>
                Some({ group: group_id, object: object_id, })
            },
          )
          return Some({
            start_group: start.group,
            start_object: start.object,
            end_group: None,
            end_object: None,
            impossible: start.impossible,
          })
        }
        AbsoluteStart(group_id, object_id) =>
          return Some({
            start_group: group_id,
            start_object: object_id,
            end_group: None,
            end_object: None,
            impossible: false,
          })
        AbsoluteGroupRange(group_id, object_id, end_group) =>
          return Some({
            start_group: group_id,
            start_object: object_id,
            end_group: Some(end_group),
            end_object: None,
            impossible: @primitives.absolute_group_range_invalid(
              group_id, end_group,
            ),
          })
        AbsoluteRange(group_id, object_id, end_group, end_object) =>
          return Some({
            start_group: group_id,
            start_object: object_id,
            end_group: Some(end_group),
            end_object: Some(end_object),
            impossible: @primitives.absolute_range_invalid(
              group_id, object_id, end_group, end_object,
            ),
          })
        @protocol.LocationFilter::.. => return None
      }
    }
  }
  None
}

///|
fn subscription_filter_parameter(
  parameters : Array[@protocol.MessageParameter],
) -> @protocol.MessageParameter? {
  parameters.iter().find_first(fn(parameter) { parameter is LocationFilter(_) })
}

///|
fn subscription_largest_location(
  parameters : Array[@protocol.MessageParameter],
) -> (UInt64, UInt64)? {
  match
    parameters
    .iter()
    .find_first(fn(parameter) { parameter is LargestObject(_, _) }) {
    Some(LargestObject(group_id, object_id)) => Some((group_id, object_id))
    _ => None
  }
}

///|
fn subscription_has_relative_filter(
  parameters : Array[@protocol.MessageParameter],
) -> Bool {
  match subscription_filter_parameter(parameters) {
    Some(LocationFilter(RelativeStart(_))) => true
    Some(LocationFilter(NextObject)) => true
    _ => false
  }
}

///|
fn Session::close_outgoing_object_stream(
  self : Session,
  stream : StreamId,
) -> Unit {
  match self.objects.close_outgoing(stream) {
    Some(outgoing) =>
      match self.requests.published_subscription(outgoing.subscription_stream) {
        Some(subscription) =>
          subscription.open_stream_count = subscription.open_stream_count - 1UL
        None => ()
      }
    None => ()
  }
}

///|
fn Session::receive_subgroup(
  self : Session,
  stream : StreamId,
  bytes : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  if self.objects.is_ignored(stream) {
    return Ok([])
  }
  let state = self.objects.incoming_or_init(stream, self.buffer_counter)
  if state.buffer.length().to_uint64() > self.config.max_object_buffer_bytes ||
    bytes.length().to_uint64() >
    self.config.max_object_buffer_bytes - state.buffer.length().to_uint64() {
    return Err(BufferLimitExceeded)
  }
  match self.ensure_session_buffer_budget(bytes.length()) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  state.buffer.append(bytes)
  self.process_incoming_object_stream(stream, state)
}

///|
fn Session::receive_subgroup_buffer(
  self : Session,
  stream : StreamId,
  incoming : ByteQueue,
) -> Result[Array[SessionAction], SessionError] {
  if self.objects.is_ignored(stream) {
    incoming.clear()
    return Ok([])
  }
  let state = self.objects.incoming_or_init(stream, self.buffer_counter)
  if state.buffer.length().to_uint64() > self.config.max_object_buffer_bytes ||
    incoming.length().to_uint64() >
    self.config.max_object_buffer_bytes - state.buffer.length().to_uint64() {
    incoming.clear()
    return Err(BufferLimitExceeded)
  }
  match self.ensure_session_buffer_budget(incoming.length()) {
    Ok(_) => ()
    Err(error) => {
      incoming.clear()
      return Err(error)
    }
  }
  state.buffer.append_queue(incoming)
  self.process_incoming_object_stream(stream, state)
}

///|
fn Session::process_incoming_object_stream(
  self : Session,
  stream : StreamId,
  state : IncomingObjectStream,
) -> Result[Array[SessionAction], SessionError] {
  match state.route {
    None => {
      let header_bytes = state.buffer.peek_prefix_view(
        Int32::min(state.buffer.length(), 40),
      )
      match @protocol.decode_subgroup_header_view(header_bytes) {
        Incomplete(_) => return Ok([])
        Invalid(error) => return Err(Decode(error))
        Complete(header, consumed) => {
          let track_alias = TrackAlias(header.track_alias)
          let request_id = self.requests.track_alias_request(track_alias)
          let mut hold_early = false
          match request_id {
            None => hold_early = true
            Some(id) =>
              match self.requests.track_request(id) {
                Some(request) =>
                  if request.core.lifetime.cancelled {
                    self.release_incoming_object_stream(stream)
                    self.objects.ignore_stream(stream, id, false)
                    return Ok([StopReceiving(stream, 1UL)])
                  } else if request.kind == Subscribing &&
                    !request.is_accepted() &&
                    !request.is_terminal() {
                    hold_early = true
                  }
                None => ()
              }
          }
          if hold_early {
            if state.early {
              return Ok([])
            }
            if self.config.max_early_object_streams == 0UL ||
              self.objects.early.early_stream_count >=
              self.config.max_early_object_streams {
              return Err(UnknownRequest)
            }
            state.early = true
            state.early_alias = Some(track_alias)
            self.objects.early.add_stream(stream)
            return Ok([])
          }
          let request_id = match request_id {
            Some(value) => value
            None => return Err(UnknownRequest)
          }
          let request = match self.requests.track_request(request_id) {
            Some(value) => value
            None => {
              self.release_incoming_object_stream(stream)
              self.objects.ignore_stream(stream, request_id, false)
              return Ok([StopReceiving(stream, 1UL)])
            }
          }
          if request.core.lifetime.cancelled {
            self.release_incoming_object_stream(stream)
            self.objects.ignore_stream(stream, request_id, false)
            return Ok([StopReceiving(stream, 1UL)])
          }
          if !request.object_drain.can_observe_stream() {
            return Err(UnexpectedPeerMessage)
          }
          if state.early {
            state.early = false
            self.objects.early.remove_stream(stream)
          }
          state.route = Some({
            request_id,
            header,
            decoder: @protocol.SubgroupDecoder::new(header),
            last_object_id: None,
          })
          state.buffer.consume(consumed)
          state.pending_frame_length = None
          state.pending_header_validation_length = None
          self.note_request_object_stream_opened(request_id)
        }
      }
    }
    Some(_) => ()
  }
  let route = match state.route {
    Some(route) => route
    None => return Err(UnexpectedPeerMessage)
  }
  let request_id = route.request_id
  let header = route.header
  let decoder = route.decoder
  let mut frames : Array[@protocol.SubgroupFrame]? = None
  let actions : Array[SessionAction] = []
  while true {
    if state.buffer.is_empty() {
      break
    }
    let (frame_length, frame_header_validation_length) : (Int32, Int32) = match
      state.pending_frame_length {
      Some(length) =>
        if state.buffer.length() < length {
          break
        } else {
          (length, state.pending_header_validation_length.unwrap_or(length))
        }
      None =>
        match scan_subgroup_frame(state.buffer, header.has_properties) {
          FrameScanReady(scan) =>
            if state.buffer.length() >= scan.total_length {
              (scan.total_length, scan.header_validation_length)
            } else {
              match
                decoder.decode_next_view(
                  state.buffer.peek_prefix_view(scan.header_validation_length),
                ) {
                Invalid(error) =>
                  match
                    self.object_stream_decode_error(
                      request_id, error, stream, header, frames,
                    ) {
                    Ok(more) => {
                      actions.append(more)
                      return Ok(actions)
                    }
                    Err(failure) => return Err(failure)
                  }
                Complete(_, _) =>
                  return Err(
                    Decode(
                      @protocol.DecodeError::new(
                        MalformedControlMessage,
                        SubgroupFrameField,
                        0,
                      ),
                    ),
                  )
                Incomplete(_) => {
                  state.pending_frame_length = Some(scan.total_length)
                  state.pending_header_validation_length = Some(
                    scan.header_validation_length,
                  )
                  break
                }
              }
            }
          FrameScanIncomplete(validation_length) => {
            if validation_length > 0 {
              match
                decoder.decode_next_view(
                  state.buffer.peek_prefix_view(validation_length),
                ) {
                Invalid(error) =>
                  match
                    self.object_stream_decode_error(
                      request_id, error, stream, header, frames,
                    ) {
                    Ok(more) => {
                      actions.append(more)
                      return Ok(actions)
                    }
                    Err(failure) => return Err(failure)
                  }
                Complete(_, _) =>
                  return Err(
                    Decode(
                      @protocol.DecodeError::new(
                        MalformedControlMessage,
                        SubgroupFrameField,
                        0,
                      ),
                    ),
                  )
                Incomplete(_) => ()
              }
            }
            break
          }
          FrameScanInvalid(error) =>
            match
              self.object_stream_decode_error(
                request_id, error, stream, header, frames,
              ) {
              Ok(more) => {
                actions.append(more)
                return Ok(actions)
              }
              Err(failure) => return Err(failure)
            }
        }
    }
    let decoded = match state.buffer.peek_contiguous_view(0, frame_length) {
      Some(view) => decoder.decode_next_view(view)
      None =>
        if frame_header_validation_length < frame_length {
          let header_view = state.buffer.peek_prefix_view(
            frame_header_validation_length,
          )
          let payload = state.buffer.peek_range(
            frame_header_validation_length,
            frame_length - frame_header_validation_length,
          )
          decoder.decode_next_with_payload(header_view, payload)
        } else {
          decoder.decode_next_view(state.buffer.peek_prefix_view(frame_length))
        }
    }
    match decoded {
      Incomplete(_) => break
      Invalid(error) =>
        match
          self.object_stream_decode_error(
            request_id, error, stream, header, frames,
          ) {
          Ok(more) => {
            actions.append(more)
            return Ok(actions)
          }
          Err(failure) => return Err(failure)
        }
      Complete(frame, consumed) => {
        state.buffer.consume(consumed)
        state.pending_frame_length = None
        state.pending_header_validation_length = None
        route.last_object_id = Some(frame.object_id)
        match self.requests.track_request(request_id) {
          Some(request) if request.kind == Subscribing &&
            request.can_receive_object_data() => {
            let priority = match header.publisher_priority {
              Some(value) => value
              None => request_default_priority(request)
            }
            match
              self.validate_received_object(
                request.track,
                header.group_id,
                frame.object_id,
                decoder.subgroup_id(),
                priority,
                frame.status,
                frame.properties,
                frame.payload,
                object_delivery_mode_subgroup(),
              ) {
              Valid => ()
              Malformed(value) => {
                self.emit_object_frames_notice(
                  request_id, stream, request, header, frames,
                )
                actions.append(
                  self.handle_malformed_track(
                    request.track,
                    value,
                    Some(request_id),
                    false,
                  ),
                )
                return Ok(actions)
              }
              AlreadyMalformed => {
                actions.append(self.enforce_malformed_track(request.track))
                return Ok(actions)
              }
            }
          }
          _ => ()
        }
        match frames {
          Some(existing) => existing.push(frame)
          None => frames = Some([frame])
        }
      }
    }
  }
  match frames {
    None => Ok([])
    Some(frames) => {
      match self.requests.track_request(request_id) {
        Some(request) =>
          if request.can_receive_object_data() {
            self.emit_notice(
              Object(
                ObjectReceivedNotice(
                  request_id,
                  stream,
                  request.track,
                  header,
                  frames,
                ),
              ),
            )
          }
        None => ()
      }
      Ok([])
    }
  }
}

///|
fn Session::finish_routed_object_stream(
  self : Session,
  stream : StreamId,
  state : IncomingObjectStream,
) -> Result[Array[SessionAction], SessionError] {
  if !state.buffer.is_empty() {
    return Err(Track(IncompleteObjectStream))
  }
  let route = match state.route {
    Some(route) => route
    None => return Err(Track(IncompleteObjectStream))
  }
  let request_id = route.request_id
  let group_id = route.header.group_id
  let group_finished = route.header.end_of_group
  let last_object_id = route.last_object_id
  let subgroup_id = route.decoder.subgroup_id()
  self.note_request_object_stream_closed(request_id)
  self.release_incoming_object_stream(stream)
  self.router.clear_stream_kind(stream)
  if group_finished {
    self.emit_notice(Object(GroupFinishedNotice(request_id, group_id)))
  }
  self.emit_notice(Object(ObjectStreamFinishedNotice(request_id, stream)))
  let actions : Array[SessionAction] = []
  let (done, stop_actions) = self.take_ready_publish_done(request_id)
  actions.append(stop_actions)
  match done {
    Some(done) => self.emit_notice(Publish(PublishDoneNotice(request_id, done)))
    None => ()
  }
  match last_object_id {
    Some(last) =>
      match self.requests.track_request(request_id) {
        Some(request) if request.kind == Subscribing &&
          !request.core.lifetime.cancelled => {
          let mut malformed : MalformedTrackReason? = None
          match subgroup_id {
            Some(subgroup) =>
              malformed = self.record_subgroup_final(
                request.track,
                group_id,
                subgroup,
                last,
              )
            None => ()
          }
          match malformed {
            Some(reason) =>
              actions.append(
                self.handle_malformed_track(
                  request.track,
                  reason,
                  Some(request_id),
                  false,
                ),
              )
            None =>
              if group_finished {
                self.record_group_final(request.track, group_id, last)
              }
          }
        }
        _ => ()
      }
    None => ()
  }
  Ok(actions)
}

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
  if !self.capabilities.stream_committed_supported {
    return Err(DeliveryTimeoutUnsupported)
  }
  if self.delivery_timeout(
      subscription_stream, @protocol.track_property_subgroup_delivery_timeout,
    ) !=
    0UL &&
    (
      !self.capabilities.stream_committed_supported ||
      !self.capabilities.abort_after_fin_supported
    ) {
    return Err(DeliveryTimeoutUnsupported)
  }
  let token = self.objects.open_pending(subscription_stream, header)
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
  guard self.objects.outgoing(stream) is Some(outgoing) else {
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
  outgoing.pending_send_count = outgoing.pending_send_count + 1UL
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
  for (request_id, request) in self.requests.track_requests.requests {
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
    (subscription_stream, subscription) in self.requests.track_requests.published_subscriptions {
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
  match self.router.owner(stream) {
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
      self.requests.track_requests.largest_published_locations[publisher_request_id] = (
        group_id, object_id,
      )
  }
  self.observe_group_id(publisher_request_id, group_id)
  match
    self.requests.track_requests.pending_joining_locations.get(
      publisher_request_id,
    ) {
    Some(streams) => {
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
      if streams.is_empty() {
        self.requests.track_requests.pending_joining_locations.remove(
          publisher_request_id,
        )
      }
    }
    None => ()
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
  guard self.objects.outgoing(stream) is Some(outgoing) else {
    return Err(UnknownStream)
  }
  if outgoing.finishing || outgoing.partial_object is Some(_) {
    return Err(UnexpectedMessage)
  }
  if self.delivery_timeout(
      outgoing.subscription_stream,
      @protocol.track_property_subgroup_delivery_timeout,
    ) !=
    0UL &&
    (
      !self.capabilities.stream_committed_supported ||
      !self.capabilities.abort_after_fin_supported
    ) {
    return Err(DeliveryTimeoutUnsupported)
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
  self.objects.note_outgoing_deadline(outgoing, delivery_deadline_ms)
  outgoing.pending_send_count = outgoing.pending_send_count + 1UL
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
  for (_, fetch) in self.requests.fetch.fetches {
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
  }
  self.note_request_local_fin(subscription_stream)
  self.emit_notice(Publish(PublishDoneNotice(request_id, message)))
  let fill_actions = self.remove_fill_fetches(subscription.request_id, 0UL)
  Ok(self.finish_actions(fill_actions + [SendFin(subscription_stream, bytes)]))
}
