///|
fn Session::receive_stream_data(
  self : Session,
  stream : StreamId,
  bytes : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  let unclassified = self.inbound_unclassified_buffers.get(stream)
  let kind = self.inbound_stream_kinds.get(stream)
  let may_change_retention = match (unclassified, kind) {
    (Some(_), _) => true
    (None, Some(Control))
    | (None, Some(Subgroup))
    | (None, Some(Padding))
    | (None, Some(Discarded)) => false
    (None, Some(Request)) | (None, Some(FetchData)) => true
    (None, None) => true
  }
  if may_change_retention {
    self.retention_dirty = true
  }
  match unclassified {
    Some(buffer) => {
      if buffer_limit_exceeded(
          buffer.length(),
          bytes.length(),
          self.config.unclassified_stream_buffer_limit,
        ) {
        return Err(BufferLimitExceeded)
      }
      match self.ensure_session_buffer_budget(bytes.length()) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      buffer.append(bytes)
      self.classify_unclassified_stream(stream, buffer)
    }
    None =>
      match kind {
        Some(Control) => self.receive_control(stream, bytes)
        Some(Request) => self.receive_request(stream, bytes)
        Some(Subgroup) => self.receive_subgroup(stream, bytes)
        Some(FetchData) => self.receive_fetch_data(stream, bytes)
        Some(Padding) | Some(Discarded) => Ok([])
        None =>
          match self.request_routing.request_stream_routes.get(stream) {
            Some(NamespaceSubscriptionResponse(_))
            | Some(NamespacePublicationResponse(_))
            | Some(FetchResponse(_))
            | Some(TrackStatusResponse(_))
            | Some(SubscribeTracksResponse(_))
            | Some(PublicationResponse(_))
            | Some(TrackResponse(_)) => self.receive_request(stream, bytes)
            _ => Err(UnknownStream)
          }
      }
  }
}

///|
fn Session::classify_unclassified_stream(
  self : Session,
  stream : StreamId,
  buffer : ByteQueue,
) -> Result[Array[SessionAction], SessionError] {
  let stream_type = match buffer.peek_vi64(0) {
    Some((value, _)) => value
    None => return Ok([])
  }
  match stream_type {
    0x2f00UL => {
      self.inbound_unclassified_buffers.remove(stream)
      self.inbound_stream_kinds[stream] = Control
      let combined = buffer.to_bytes()
      self.receive_control(stream, combined)
    }
    0x05UL => {
      self.inbound_unclassified_buffers.remove(stream)
      let header_bytes = buffer.peek_prefix(Int32::min(buffer.length(), 18))
      match @protocol.decode_fetch_header(header_bytes) {
        Incomplete => {
          self.inbound_unclassified_buffers[stream] = buffer
          Ok([])
        }
        Invalid(error) => Err(Decode(error))
        Complete(header, consumed) => {
          self.inbound_stream_kinds[stream] = FetchData
          buffer.consume(consumed)
          match self.start_inbound_fetch_data(stream, header.request_id) {
            Ok(actions) if self.inbound_stream_kinds.get(stream)
              is Some(Discarded) => Ok(actions)
            Ok(actions) if buffer.is_empty() => Ok(actions)
            Ok(actions) =>
              match self.receive_fetch_data_buffer(stream, buffer) {
                Ok(more) => Ok(actions + more)
                Err(error) => Err(error)
              }
            Err(error) => Err(error)
          }
        }
      }
    }
    0x132b3e28UL => {
      self.inbound_unclassified_buffers.remove(stream)
      self.inbound_stream_kinds[stream] = Padding
      Ok([])
    }
    _ if is_subgroup_stream_type(stream_type) => {
      self.inbound_unclassified_buffers.remove(stream)
      self.inbound_stream_kinds[stream] = Subgroup
      self.receive_subgroup_buffer(stream, buffer)
    }
    _ => {
      self.inbound_unclassified_buffers.remove(stream)
      Err(UnexpectedMessage)
    }
  }
}

///|
fn is_subgroup_stream_type(stream_type : UInt64) -> Bool {
  stream_type >= 0x10UL &&
  stream_type <= 0x7fUL &&
  (stream_type & 0x10UL) != 0UL
}

///|
fn Session::stream_opened(
  self : Session,
  purpose : StreamPurpose,
  stream : StreamId,
) -> Result[Array[SessionAction], SessionError] {
  match purpose {
    Control => {
      if !self.started || self.control.outbound_control_stream is Some(_) {
        return Err(UnexpectedMessage)
      }
      self.control.outbound_control_stream = Some(stream)
      Ok([SendChunk(stream, self.handshake.outbound_setup())])
    }
    Request(request_id) => self.open_request_stream(request_id, stream)
    Object(token) => {
      guard self.object_streams.pending_object_streams.get(token)
        is Some(pending) else {
        return Err(UnknownStream)
      }
      match pending.cancelled_error_code {
        Some(error_code) => {
          self.object_streams.pending_object_streams.remove(token)
          if self.track_requests.published_subscriptions.get(
              pending.subscription_stream,
            )
            is Some(subscription) {
            subscription.opened_stream_count = subscription.opened_stream_count +
              1UL
          }
          return Ok(
            [AbortSend(stream, error_code)] +
            self.finish_failed_subscription(pending.subscription_stream),
          )
        }
        None => ()
      }
      if !self.subscription_is_active(pending.subscription_stream) {
        self.object_streams.pending_object_streams.remove(token)
        if self.track_requests.published_subscriptions.get(
            pending.subscription_stream,
          )
          is Some(subscription) {
          subscription.opened_stream_count = subscription.opened_stream_count +
            1UL
        }
        return Ok(
          [AbortSend(stream, 1UL)] +
          self.finish_failed_subscription(pending.subscription_stream),
        )
      }
      guard self.track_requests.published_subscriptions.get(
          pending.subscription_stream,
        )
        is Some(subscription) else {
        return Err(SubscriptionNotAccepted)
      }
      if self.object_streams.outgoing_object_streams.get(stream) is Some(_) {
        return Err(Track(UnexpectedMessage))
      }
      subscription.opened_stream_count = subscription.opened_stream_count + 1UL
      subscription.open_stream_count = subscription.open_stream_count + 1UL
      self.object_streams.pending_object_streams.remove(token)
      let delivery_deadline_ms = match pending.finish_time_ms {
        Some(time) => self.subgroup_deadline(pending.subscription_stream, time)
        None => None
      }
      let outgoing = OutgoingObjectStream::{
        subscription_stream: pending.subscription_stream,
        header: pending.header,
        token,
        previous_object_id: None,
        resolved_subgroup_id: match pending.header.subgroup_id_mode {
          Zero => Some(0UL)
          Explicit(subgroup_id) => Some(subgroup_id)
          FirstObject => None
          @protocol.SubgroupIdMode::.. => None
        },
        partial_object: None,
        finishing: pending.finish_requested,
        abort_sent: false,
        pending_send_count: 1UL,
        delivery_deadline_ms,
      }
      if delivery_deadline_ms is Some(_) {
        self.object_streams.timed_outgoing_streams = self.object_streams.timed_outgoing_streams +
          1
      }
      let actions : Array[SessionAction] = [
        SendChunk(stream, @protocol.encode_subgroup_header(pending.header)),
      ]
      if pending.finish_requested {
        actions.push(SendFin(stream, b""))
        outgoing.pending_send_count = outgoing.pending_send_count + 1UL
      }
      self.object_streams.outgoing_object_streams[stream] = outgoing
      self.object_streams.group_streams[token] = stream
      Ok(actions)
    }
    FetchData(request_id) => self.start_outbound_fetch_data(stream, request_id)
  }
}

///|
/// Open the local request stream for `request_id` by probing the pending
/// request families in their established precedence. Pending standalone FETCH
/// and fill-fetch entries share `fetch.fetches` without a separate index.
fn Session::open_request_stream(
  self : Session,
  request_id : RequestId,
  stream : StreamId,
) -> Result[Array[SessionAction], SessionError] {
  if self.request_stream_exists(stream) {
    return Err(DuplicateStream)
  }
  match self.fetch.fetches.get(request_id) {
    Some(fetch) if fetch.locally_initiated &&
      !fetch.fill &&
      fetch.stream is None => {
      fetch.stream = Some(stream)
      self.set_request_stream_owner(stream, FetchResponse(request_id))
      if fetch.lifetime.cancelled {
        let error_code = fetch.lifetime.cancel_error_code.unwrap_or(1UL)
        ignore(
          self
          .advance_request_stream_route_lifetime(
            stream,
            Cancel(error_code),
            true,
          )
          .unwrap(),
        )
        self.refresh_request_stream_route(stream)
        return Ok([
          AbortSend(stream, error_code),
          StopReceiving(stream, error_code),
        ])
      }
      let encoded = @protocol.encode_fetch({
        request_id: request_id.to_uint64(),
        track: fetch.track,
        parameters: fetch.parameters,
      })
      let bytes = match encoded {
        Ok(value) => value
        Err(error) => return Err(Encoding(error))
      }
      return Ok([SendChunk(stream, bytes)])
    }
    Some(fetch) if !fetch.fill => return Err(DuplicateStream)
    _ => ()
  }
  if self.open_namespace_stream(request_id, stream) is Some(result) {
    return result
  }
  if self.open_track_status_stream(request_id, stream) is Some(result) {
    return result
  }
  if self.open_subscribe_tracks_stream(request_id, stream) is Some(result) {
    return result
  }
  let request = match self.track_requests.requests.get(request_id) {
    Some(value) if value.stream is None => value
    Some(_) => return Err(DuplicateStream)
    None => return Err(UnknownRequest)
  }
  request.stream = Some(stream)
  self.set_request_stream_owner(stream, TrackResponse(request_id))
  if request.is_terminal() {
    if request.lifetime.cancelled {
      let error_code = request.lifetime.cancel_error_code.unwrap_or(1UL)
      return Ok(self.end_request_stream(stream, Cancel(error_code)))
    }
    return Ok([])
  }
  let encoded = match request.kind {
    Publishing =>
      @protocol.encode_publish({
        request_id: request_id.to_uint64(),
        track: request.track,
        track_alias: request.track_alias.unwrap().to_uint64(),
        parameters: request.parameters,
        properties: request.properties,
      })
    Subscribing =>
      @protocol.encode_subscribe({
        request_id: request_id.to_uint64(),
        track: request.track,
        parameters: request.parameters,
      })
  }
  let bytes = match encoded {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  Ok([SendChunk(stream, bytes)])
}

///|
fn Session::stream_finished(
  self : Session,
  stream : StreamId,
) -> Result[Array[SessionAction], SessionError] {
  if self.control.peer_control_stream == Some(stream) ||
    self.inbound_stream_kinds.get(stream) is Some(Control) {
    return Err(Handshake(self.handshake.control_closed()))
  }
  if self.inbound_stream_kinds.get(stream) is Some(Discarded) {
    self.clear_discarded_stream_marker(stream)
    return Ok([])
  }
  match self.request_routing.request_stream_routes.get(stream) {
    Some(FetchResponse(request_id)) => {
      let fetch = match self.fetch.fetches.get(request_id) {
        Some(value) => value
        None => {
          self.request_routing.inbound_buffers.remove(stream)
          return Ok([])
        }
      }
      if fetch.locally_initiated &&
        (fetch.state.is_pending() || !fetch.response_buffer.is_empty()) {
        return Err(UnexpectedMessage)
      }
      guard self.advance_request_stream_route_lifetime(stream, PeerFin, true)
        is Some(_) else {
        return Ok([])
      }
      fetch.response_buffer.clear()
      self.request_routing.inbound_buffers.remove(stream)
      self.refresh_request_stream_route(stream)
      return Ok([])
    }
    _ => ()
  }
  if self.fetch.inbound_fetch_streams.get(stream) is Some(_) {
    return self.finish_inbound_fetch_data(stream)
  }
  match self.object_streams.ignored_object_streams.get(stream) {
    Some(ignored) => {
      self.object_streams.ignored_object_streams.remove(stream)
      self.inbound_stream_kinds.remove(stream)
      if ignored.counted_active {
        self.note_request_object_stream_closed(ignored.request_id)
      }
      return Ok([])
    }
    None => ()
  }
  match self.object_streams.incoming_object_streams.get(stream) {
    Some(state) => {
      if state.header is None {
        self.object_streams.incoming_object_streams.remove(stream)
        self.inbound_stream_kinds.remove(stream)
        return Err(Track(IncompleteObjectStream))
      }
      if !state.buffer.is_empty() {
        return Err(Track(IncompleteObjectStream))
      }
      let request_id = match state.request_id {
        Some(value) => value
        None => {
          self.object_streams.incoming_object_streams.remove(stream)
          self.inbound_stream_kinds.remove(stream)
          return Err(Track(IncompleteObjectStream))
        }
      }
      let group_id = state.header.unwrap().group_id
      let group_finished = state.header.unwrap().end_of_group
      self.note_request_object_stream_closed(request_id)
      self.object_streams.incoming_object_streams.remove(stream)
      self.inbound_stream_kinds.remove(stream)
      if group_finished {
        self.emit_notice(Object(GroupFinishedNotice(request_id, group_id)))
      }
      self.emit_notice(Object(ObjectStreamFinishedNotice(request_id, stream)))
      if self.take_ready_publish_done(request_id) is Some(done) {
        self.emit_notice(Publish(PublishDoneNotice(request_id, done)))
      }
      Ok([])
    }
    None => {
      if self.finish_request_stream(stream) is Some(result) {
        return result
      }
      if self.inbound_unclassified_buffers.get(stream) is Some(_) {
        self.inbound_unclassified_buffers.remove(stream)
        return Err(UnexpectedMessage)
      }
      self.clear_discarded_stream_marker(stream)
      Ok([])
    }
  }
}

///|
fn Session::stream_reset(
  self : Session,
  stream : StreamId,
  error_code : UInt64,
) -> Result[Array[SessionAction], SessionError] {
  if self.control.peer_control_stream == Some(stream) ||
    self.inbound_stream_kinds.get(stream) is Some(Control) {
    return Err(Handshake(self.handshake.control_closed()))
  }
  if self.inbound_stream_kinds.get(stream) is Some(Discarded) {
    self.clear_discarded_stream_marker(stream)
    return Ok([])
  }
  if self.fetch.inbound_fetch_streams.get(stream) is Some(_) {
    return self.reset_inbound_fetch_data(stream, error_code)
  }
  match self.object_streams.ignored_object_streams.get(stream) {
    Some(ignored) => {
      self.object_streams.ignored_object_streams.remove(stream)
      self.inbound_stream_kinds.remove(stream)
      if ignored.counted_active {
        self.note_request_object_stream_closed(ignored.request_id)
      }
      return Ok([])
    }
    None => ()
  }
  match self.object_streams.incoming_object_streams.get(stream) {
    Some(state) => {
      let request_id = match state.request_id {
        Some(value) => value
        None => {
          self.object_streams.incoming_object_streams.remove(stream)
          self.inbound_stream_kinds.remove(stream)
          return Ok([])
        }
      }
      self.note_request_object_stream_closed(request_id)
      self.object_streams.incoming_object_streams.remove(stream)
      self.inbound_stream_kinds.remove(stream)
      self.emit_notice(Object(ObjectStreamResetNotice(request_id, stream)))
      if self.take_ready_publish_done(request_id) is Some(done) {
        self.emit_notice(Publish(PublishDoneNotice(request_id, done)))
      }
      Ok([])
    }
    None => {
      if self.reset_request_stream(stream, error_code) is Some(result) {
        return result
      }
      self.clear_discarded_stream_marker(stream)
      self.object_streams.incoming_object_streams.remove(stream)
      Ok([])
    }
  }
}

///|
/// Release the state of a stream the adapter stopped locally. Only the control
/// stream is fatal because the session cannot continue without it. Every other
/// stream is dropped with a notice so callers can observe the reason.
fn Session::stream_dropped(
  self : Session,
  stream : StreamId,
  reason : StreamDropReason,
) -> Result[Array[SessionAction], SessionError] {
  if self.control.peer_control_stream == Some(stream) ||
    self.inbound_stream_kinds.get(stream) is Some(Control) {
    return Err(Handshake(self.handshake.control_closed()))
  }
  let notice = SessionNotice::Stream(StreamDroppedNotice(stream, reason))
  if self.fetch.inbound_fetch_streams.get(stream) is Some(inbound) {
    let fetch = match self.fetch.fetches.get(inbound.request_id) {
      Some(value) => value
      None => {
        self.fetch.inbound_fetch_streams.remove(stream)
        self.fetch.inbound_fetch_request_ids.remove(inbound.request_id)
        self.inbound_stream_kinds.remove(stream)
        self.emit_notice(notice)
        return Ok([])
      }
    }
    return Ok(self.terminate_fetch(fetch, [], Some(notice), RemoveFetchData))
  }
  match self.object_streams.ignored_object_streams.get(stream) {
    Some(ignored) => {
      self.object_streams.ignored_object_streams.remove(stream)
      self.inbound_stream_kinds.remove(stream)
      if ignored.counted_active {
        self.note_request_object_stream_closed(ignored.request_id)
      }
      self.emit_notice(notice)
      return Ok([])
    }
    None => ()
  }
  match self.object_streams.incoming_object_streams.get(stream) {
    Some(state) => {
      self.emit_notice(notice)
      if state.request_id is Some(request_id) {
        self.note_request_object_stream_closed(request_id)
        if self.take_ready_publish_done(request_id) is Some(done) {
          self.emit_notice(Publish(PublishDoneNotice(request_id, done)))
        }
      }
      self.object_streams.incoming_object_streams.remove(stream)
      self.inbound_stream_kinds.remove(stream)
      return Ok([])
    }
    None => ()
  }
  if self.request_stream_exists(stream) {
    let actions = self.end_request_stream(stream, Cancel(1UL))
    self.emit_notice(notice)
    return Ok(actions)
  }
  self.clear_discarded_stream_marker(stream)
  self.emit_notice(notice)
  Ok([])
}

///|
fn Session::send_complete(
  self : Session,
  stream : StreamId,
  completion : SendCompletion,
) -> Result[Array[SessionAction], SessionError] {
  match self.object_streams.outgoing_object_streams.get(stream) {
    Some(outgoing) if completion == Reset => {
      let subscription_stream = outgoing.subscription_stream
      self.close_outgoing_object_stream(stream)
      self.emit_notice(Stream(StreamSendFinishedNotice(stream, Reset)))
      Ok(self.finish_failed_subscription(subscription_stream))
    }
    Some(outgoing) => {
      if outgoing.pending_send_count > 0UL {
        outgoing.pending_send_count = outgoing.pending_send_count - 1UL
      }
      self.emit_notice(Stream(StreamSendFinishedNotice(stream, Sent)))
      Ok([])
    }
    None =>
      match self.fetch.outgoing_fetch_streams.get(stream) {
        Some(outgoing) if completion == Reset => {
          let fetch = match self.fetch.fetches.get(outgoing.request_id) {
            Some(value) => value
            None => {
              self.fetch.outgoing_fetch_streams.remove(stream)
              return Ok([])
            }
          }
          Ok(
            self.terminate_fetch(
              fetch,
              [],
              Some(Stream(StreamSendFinishedNotice(stream, Reset))),
              RemoveFetchData,
            ),
          )
        }
        Some(outgoing) => {
          if outgoing.pending_send_count > 0UL {
            outgoing.pending_send_count = outgoing.pending_send_count - 1UL
          }
          if outgoing.finishing && outgoing.pending_send_count == 0UL {
            let fetch = match self.fetch.fetches.get(outgoing.request_id) {
              Some(value) => value
              None => {
                self.fetch.outgoing_fetch_streams.remove(stream)
                return Ok([])
              }
            }
            let request_id = fetch.request_id
            let should_notify = !fetch.terminal_notified
            let actions = self.terminate_fetch(
              fetch,
              [],
              Some(Stream(StreamSendFinishedNotice(stream, Sent))),
              RemoveFetchData,
            )
            if should_notify {
              self.emit_notice(Fetch(PeerFetchFinishedNotice(request_id)))
            }
            Ok(actions)
          } else {
            self.emit_notice(Stream(StreamSendFinishedNotice(stream, Sent)))
            Ok([])
          }
        }
        None => {
          if self.inbound_stream_kinds.get(stream) is Some(Discarded) {
            return Ok([])
          }
          let suppressed = match
            self.request_routing.request_stream_routes.get(stream) {
            Some(owner) => self.request_route_cancelled(stream, owner)
            None => false
          }
          if suppressed {
            Ok([])
          } else {
            self.emit_notice(
              Stream(StreamSendFinishedNotice(stream, completion)),
            )
            Ok([])
          }
        }
      }
  }
}
