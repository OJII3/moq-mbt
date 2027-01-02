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
      @protocol.subscription_window_allows(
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
              @protocol.relative_start_group(group_id, groups_back)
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
          let start = @protocol.next_object_start(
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
            impossible: @protocol.absolute_group_range_invalid(
              group_id, end_group,
            ),
          })
        AbsoluteRange(group_id, object_id, end_group, end_object) =>
          return Some({
            start_group: group_id,
            start_object: object_id,
            end_group: Some(end_group),
            end_object: Some(end_object),
            impossible: @protocol.absolute_range_invalid(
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
  self.requests.unlink_child_stream(stream)
  self.deadlines.clear_key(OutgoingObjectDelivery(stream))
  match self.streams.close_outgoing(stream) {
    Some(outgoing) => {
      self.objects.group_states.remove(outgoing.token)
      self.objects.release_group_stream(outgoing.token)
      match self.requests.published_subscription(outgoing.subscription_stream) {
        Some(subscription) =>
          subscription.open_stream_count = subscription.open_stream_count - 1UL
        None => ()
      }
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
  if self.streams.is_ignored(stream) {
    return Ok([])
  }
  let state = self.streams.incoming_or_init(stream, self.buffer_counter)
  let buffer = self.streams.ensure_buffer(stream, self.buffer_counter)
  if buffer.length().to_uint64() > self.config.max_object_buffer_bytes ||
    bytes.length().to_uint64() >
    self.config.max_object_buffer_bytes - buffer.length().to_uint64() {
    return Err(BufferLimitExceeded)
  }
  match self.ensure_session_buffer_budget(bytes.length()) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  buffer.append(bytes)
  self.process_incoming_object_stream(stream, state)
}

///|
fn Session::process_incoming_object_stream(
  self : Session,
  stream : StreamId,
  state : IncomingObjectStream,
) -> Result[Array[SessionAction], SessionError] {
  let buffer = self.streams.ensure_buffer(stream, self.buffer_counter)
  match state.route {
    None => {
      let header_bytes = buffer.peek_prefix_view(
        Int32::min(buffer.length(), 40),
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
                    self.streams.ignore_stream(stream, id, false)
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
              self.streams.early_stream_count() >=
              self.config.max_early_object_streams {
              return Err(UnknownRequest)
            }
            state.early = true
            state.early_alias = Some(track_alias)
            self.streams.add_early_stream(stream)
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
              self.streams.ignore_stream(stream, request_id, false)
              return Ok([StopReceiving(stream, 1UL)])
            }
          }
          if request.core.lifetime.cancelled {
            self.release_incoming_object_stream(stream)
            self.streams.ignore_stream(stream, request_id, false)
            return Ok([StopReceiving(stream, 1UL)])
          }
          if !request.object_drain.can_observe_stream() {
            return Err(UnexpectedPeerMessage)
          }
          if state.early {
            state.early = false
            self.streams.remove_early_stream(stream)
          }
          state.route = Some({
            request_id,
            header,
            decoder: @protocol.SubgroupDecoder::new(header),
            last_object_id: None,
          })
          self.requests.link_child_stream_for_request(request_id, stream)
          buffer.consume(consumed)
          state.pending_frame_length = None
          state.pending_header_validation_length = None
          state.pending_scan_length = None
          match self.note_request_object_stream_opened(request_id) {
            Ok(_) => ()
            Err(error) => return Err(error)
          }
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
    if buffer.is_empty() {
      break
    }
    let (frame_length, frame_header_validation_length) : (Int32, Int32) = match
      state.pending_frame_length {
      Some(length) =>
        if buffer.length() < length {
          break
        } else {
          (length, state.pending_header_validation_length.unwrap_or(length))
        }
      None => {
        match state.pending_scan_length {
          Some(needed) if buffer.length() < needed => break
          _ => ()
        }
        match scan_subgroup_frame(buffer, header.has_properties) {
          FrameScanReady(scan) =>
            if buffer.length() >= scan.total_length {
              state.pending_scan_length = None
              (scan.total_length, scan.header_validation_length)
            } else {
              match
                decoder.decode_next_view(
                  buffer.peek_prefix_view(scan.header_validation_length),
                ) {
                Invalid(error) =>
                  match
                    self.object_stream_decode_error(
                      request_id, error, stream, header, frames,
                    ) {
                    Ok(more) => {
                      state.pending_scan_length = None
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
                  state.pending_scan_length = None
                  break
                }
              }
            }
          FrameScanIncomplete(needed) => {
            state.pending_scan_length = Some(needed)
            let validation_length = buffer.length()
            if validation_length > 0 {
              match
                decoder.decode_next_view(
                  buffer.peek_prefix_view(validation_length),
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
          FrameScanInvalid(error) => {
            state.pending_scan_length = None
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
      }
    }
    let decoded = match buffer.peek_contiguous_view(0, frame_length) {
      Some(view) => decoder.decode_next_view(view)
      None =>
        if frame_header_validation_length < frame_length {
          let header_view = buffer.peek_prefix_view(
            frame_header_validation_length,
          )
          let payload = buffer.peek_range(
            frame_header_validation_length,
            frame_length - frame_header_validation_length,
          )
          decoder.decode_next_with_payload(header_view, payload)
        } else {
          decoder.decode_next_view(buffer.peek_prefix_view(frame_length))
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
        buffer.consume(consumed)
        state.pending_frame_length = None
        state.pending_header_validation_length = None
        state.pending_scan_length = None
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
  if self.streams.has_inbound_buffer(stream) {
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
  self.streams.clear_stream_kind(stream)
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
