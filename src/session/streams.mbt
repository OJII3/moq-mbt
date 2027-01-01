///|
fn Session::receive_stream_data(
  self : Session,
  stream : StreamId,
  bytes : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  let unclassified = self.router.unclassified_buffer(stream)
  let kind = self.router.stream_kind(stream)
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
          match self.router.owner(stream) {
            Some(owner) if owner.is_local_response() =>
              self.receive_request(stream, bytes)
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
  if stream_type == @protocol.stream_type_setup {
    self.router.remove_unclassified_buffer(stream)
    self.router.set_stream_kind(stream, Control)
    let combined = buffer.to_bytes()
    buffer.clear()
    self.receive_control(stream, combined)
  } else if stream_type == @protocol.stream_type_fetch_header {
    self.router.remove_unclassified_buffer(stream)
    let header_bytes = buffer.peek_prefix(Int32::min(buffer.length(), 18))
    match @protocol.decode_fetch_header(header_bytes) {
      Incomplete(_) => {
        self.router.set_unclassified_buffer(stream, buffer)
        Ok([])
      }
      Invalid(error) => {
        buffer.clear()
        Err(Decode(error))
      }
      Complete(header, consumed) => {
        self.router.set_stream_kind(stream, FetchData)
        buffer.consume(consumed)
        match self.start_inbound_fetch_data(stream, header.request_id) {
          Ok(actions) if self.router.stream_kind(stream) is Some(Discarded) => {
            buffer.clear()
            Ok(actions)
          }
          Ok(actions) if buffer.is_empty() => Ok(actions)
          Ok(actions) =>
            match self.receive_fetch_data_buffer(stream, buffer) {
              Ok(more) => Ok(actions + more)
              Err(error) => {
                buffer.clear()
                Err(error)
              }
            }
          Err(error) => {
            buffer.clear()
            Err(error)
          }
        }
      }
    }
  } else if stream_type == @protocol.stream_type_padding {
    self.release_unclassified_buffer(stream)
    self.router.set_stream_kind(stream, Padding)
    Ok([])
  } else if @protocol.is_subgroup_stream_type(stream_type) {
    self.router.remove_unclassified_buffer(stream)
    self.router.set_stream_kind(stream, Subgroup)
    self.receive_subgroup_buffer(stream, buffer)
  } else {
    self.release_unclassified_buffer(stream)
    Err(UnexpectedPeerMessage)
  }
}

///|
fn Session::stream_opened(
  self : Session,
  purpose : StreamPurpose,
  stream : StreamId,
) -> Result[Array[SessionAction], SessionError] {
  match purpose {
    Control => {
      if !self.control.start_requested() ||
        self.control.outbound_stream() is Some(_) {
        return Err(UnexpectedMessage)
      }
      self.control.bind_outbound_stream(stream)
      Ok([SendChunk(stream, self.handshake.outbound_setup())])
    }
    Request(request_id) => self.open_request_stream(request_id, stream)
    Object(token) => {
      guard self.objects.pending(token) is Some(pending) else {
        return Err(UnexpectedStream)
      }
      match pending.cancelled_error_code {
        Some(error_code) => {
          ignore(self.objects.remove_pending(token))
          if self.requests.published_subscription(pending.subscription_stream)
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
        ignore(self.objects.remove_pending(token))
        if self.requests.published_subscription(pending.subscription_stream)
          is Some(subscription) {
          subscription.opened_stream_count = subscription.opened_stream_count +
            1UL
        }
        return Ok(
          [AbortSend(stream, 1UL)] +
          self.finish_failed_subscription(pending.subscription_stream),
        )
      }
      guard self.requests.published_subscription(pending.subscription_stream)
        is Some(subscription) else {
        return Err(UnexpectedStream)
      }
      if self.objects.outgoing(stream) is Some(_) {
        return Err(Track(UnexpectedMessage))
      }
      subscription.opened_stream_count = subscription.opened_stream_count + 1UL
      subscription.open_stream_count = subscription.open_stream_count + 1UL
      ignore(self.objects.remove_pending(token))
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
      let actions : Array[SessionAction] = [
        SendChunk(stream, @protocol.encode_subgroup_header(pending.header)),
      ]
      if pending.finish_requested {
        actions.push(SendFin(stream, b""))
        outgoing.pending_send_count = outgoing.pending_send_count + 1UL
      }
      self.objects.register_outgoing(stream, outgoing)
      Ok(actions)
    }
    FetchData(request_id) => self.start_outbound_fetch_data(stream, request_id)
  }
}

///|
fn Session::open_request_stream(
  self : Session,
  request_id : RequestId,
  stream : StreamId,
) -> Result[Array[SessionAction], SessionError] {
  if self.request_stream_exists(stream) {
    return Err(DuplicateStream)
  }
  match self.requests.fetch_record(request_id) {
    Some(fetch) if fetch.locally_initiated &&
      !fetch.fill &&
      fetch.core.stream is None => {
      if fetch.core.lifetime.cancelled {
        fetch.core.stream = Some(stream)
        self.set_request_stream_owner(stream, FetchResponse(request_id))
        let error_code = fetch.core.lifetime.cancel_error_code.unwrap_or(1UL)
        ignore(
          self.advance_request_stream_route_lifetime(
            stream,
            Cancel(error_code),
            true,
          ),
        )
        self.refresh_request_stream_route(stream)
        return Ok([
          AbortSend(stream, error_code),
          StopReceiving(stream, error_code),
        ])
      }
      let prepared = match
        self.prepare_outbound_parameters(stream, fetch.parameters) {
        Ok(value) => value
        Err(error) => return Err(error)
      }
      let encoded = @protocol.encode_fetch({
        request_id: request_id.to_uint64(),
        track: fetch.track,
        parameters: prepared.parameters,
      })
      let bytes = match encoded {
        Ok(value) => value
        Err(error) => return Err(Encoding(error))
      }
      self.commit_outbound_parameters(prepared)
      fetch.parameters = prepared.parameters
      fetch.core.stream = Some(stream)
      self.set_request_stream_owner(stream, FetchResponse(request_id))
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
  let request = match self.requests.track_request(request_id) {
    Some(value) if value.core.stream is None => value
    Some(_) => return Err(DuplicateStream)
    None => return Err(UnexpectedStream)
  }
  if request.is_terminal() {
    request.core.stream = Some(stream)
    self.set_request_stream_owner(stream, TrackResponse(request_id))
    if request.core.lifetime.cancelled {
      let error_code = request.core.lifetime.cancel_error_code.unwrap_or(1UL)
      return Ok(self.end_request_stream(stream, Cancel(error_code)))
    }
    return Ok([])
  }
  let prepared = match
    self.prepare_outbound_parameters(stream, request.parameters) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  let encoded = match request.kind {
    Publishing => {
      let track_alias = match request.track_alias {
        Some(track_alias) => track_alias
        None => return Err(UnknownRequest)
      }
      @protocol.encode_publish({
        request_id: request_id.to_uint64(),
        track: request.track,
        track_alias: track_alias.to_uint64(),
        parameters: prepared.parameters,
        properties: request.properties,
      })
    }
    Subscribing =>
      @protocol.encode_subscribe({
        request_id: request_id.to_uint64(),
        track: request.track,
        parameters: prepared.parameters,
      })
  }
  let bytes = match encoded {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  self.commit_outbound_parameters(prepared)
  request.parameters = prepared.parameters
  request.core.stream = Some(stream)
  self.set_request_stream_owner(stream, TrackResponse(request_id))
  Ok([SendChunk(stream, bytes)])
}

///|
fn Session::stream_finished(
  self : Session,
  stream : StreamId,
) -> Result[Array[SessionAction], SessionError] {
  if self.control.is_peer_stream(stream) ||
    self.router.stream_kind(stream) is Some(Control) {
    return Err(Handshake(self.handshake.control_closed()))
  }
  if self.router.stream_kind(stream) is Some(Discarded) {
    self.clear_discarded_stream_marker(stream)
    return Ok([])
  }
  match self.router.owner(stream) {
    Some(owner) if owner.family() == FetchFamily => {
      let request_id = owner.request_id()
      self.release_outbound_auth_tokens_on_stream(stream)
      let fetch = match self.requests.fetch_record(request_id) {
        Some(value) => value
        None => {
          self.release_inbound_buffer(stream)
          return Ok([])
        }
      }
      if fetch.locally_initiated &&
        (
          fetch.core.state.is_pending() ||
          !fetch.core.response_buffer.is_empty()
        ) {
        return Err(UnexpectedPeerMessage)
      }
      guard self.advance_request_stream_route_lifetime(stream, PeerFin, true)
        is Some(_) else {
        return Ok([])
      }
      fetch.core.response_buffer.clear()
      self.release_inbound_buffer(stream)
      self.refresh_request_stream_route(stream)
      return Ok([])
    }
    _ => ()
  }
  if self.requests.inbound_fetch_stream(stream) is Some(_) {
    return self.finish_inbound_fetch_data(stream)
  }
  match self.objects.remove_ignored(stream) {
    Some(ignored) => {
      self.router.clear_stream_kind(stream)
      if ignored.counted_active {
        self.note_request_object_stream_closed(ignored.request_id)
      }
      return Ok([])
    }
    None => ()
  }
  match self.objects.incoming(stream) {
    Some(state) => {
      match state.route {
        None =>
          if state.early {
            state.peer_finished = true
            return Ok([])
          } else {
            self.release_incoming_object_stream(stream)
            self.router.clear_stream_kind(stream)
            return Err(Track(IncompleteObjectStream))
          }
        Some(_) => ()
      }
      self.finish_routed_object_stream(stream, state)
    }
    None => {
      if self.finish_non_fetch_request_stream(stream) is Some(result) {
        return result
      }
      if self.router.unclassified_buffer(stream) is Some(_) {
        self.release_unclassified_buffer(stream)
        return Err(UnexpectedPeerMessage)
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
  if self.control.is_peer_stream(stream) ||
    self.router.stream_kind(stream) is Some(Control) {
    return Err(Handshake(self.handshake.control_closed()))
  }
  if self.router.stream_kind(stream) is Some(Discarded) {
    self.clear_discarded_stream_marker(stream)
    return Ok([])
  }
  if self.requests.inbound_fetch_stream(stream) is Some(_) {
    return self.reset_inbound_fetch_data(stream, error_code)
  }
  match self.objects.remove_ignored(stream) {
    Some(ignored) => {
      self.router.clear_stream_kind(stream)
      if ignored.counted_active {
        self.note_request_object_stream_closed(ignored.request_id)
      }
      return Ok([])
    }
    None => ()
  }
  match self.objects.incoming(stream) {
    Some(state) => {
      let request_id = match state.route {
        Some(route) => route.request_id
        None => {
          self.release_incoming_object_stream(stream)
          self.router.clear_stream_kind(stream)
          return Ok([])
        }
      }
      self.note_request_object_stream_closed(request_id)
      self.release_incoming_object_stream(stream)
      self.router.clear_stream_kind(stream)
      self.emit_notice(Object(ObjectStreamResetNotice(request_id, stream)))
      let actions : Array[SessionAction] = []
      let (done, stop_actions) = self.take_ready_publish_done(request_id)
      actions.append(stop_actions)
      match done {
        Some(done) =>
          self.emit_notice(Publish(PublishDoneNotice(request_id, done)))
        None => ()
      }
      Ok(actions)
    }
    None => {
      if self.reset_request_stream(stream, error_code) is Some(result) {
        return result
      }
      self.clear_discarded_stream_marker(stream)
      self.release_incoming_object_stream(stream)
      Ok([])
    }
  }
}

///|
fn Session::stream_dropped(
  self : Session,
  stream : StreamId,
  reason : StreamDropReason,
) -> Result[Array[SessionAction], SessionError] {
  if self.control.is_peer_stream(stream) ||
    self.router.stream_kind(stream) is Some(Control) {
    return Err(Handshake(self.handshake.control_closed()))
  }
  let notice = SessionNotice::Stream(StreamDroppedNotice(stream, reason))
  if self.requests.inbound_fetch_stream(stream) is Some(inbound) {
    let fetch = match self.requests.fetch_record(inbound.request_id) {
      Some(value) => value
      None => {
        self.release_inbound_fetch_stream(stream)
        self.requests.fetch.inbound_fetch_request_ids.remove(inbound.request_id)
        self.router.clear_stream_kind(stream)
        self.emit_notice(notice)
        return Ok([])
      }
    }
    return Ok(self.terminate_fetch(fetch, [], Some(notice), RemoveFetchData))
  }
  match self.objects.remove_ignored(stream) {
    Some(ignored) => {
      self.router.clear_stream_kind(stream)
      if ignored.counted_active {
        self.note_request_object_stream_closed(ignored.request_id)
      }
      self.emit_notice(notice)
      return Ok([])
    }
    None => ()
  }
  match self.objects.incoming(stream) {
    Some(state) => {
      self.emit_notice(notice)
      match state.route {
        Some(route) => {
          let request_id = route.request_id
          self.note_request_object_stream_closed(request_id)
          let (done, stop_actions) = self.take_ready_publish_done(request_id)
          match done {
            Some(done) =>
              self.emit_notice(Publish(PublishDoneNotice(request_id, done)))
            None => ()
          }
          self.release_incoming_object_stream(stream)
          self.router.clear_stream_kind(stream)
          return Ok(stop_actions)
        }
        None => {
          self.release_incoming_object_stream(stream)
          self.router.clear_stream_kind(stream)
          return Ok([])
        }
      }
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
  match self.objects.outgoing(stream) {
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
      match self.requests.outgoing_fetch_stream(stream) {
        Some(outgoing) if completion == Reset => {
          let fetch = match self.requests.fetch_record(outgoing.request_id) {
            Some(value) => value
            None => {
              self.requests.fetch.outgoing_fetch_streams.remove(stream)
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
            let fetch = match self.requests.fetch_record(outgoing.request_id) {
              Some(value) => value
              None => {
                self.requests.fetch.outgoing_fetch_streams.remove(stream)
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
          if self.router.stream_kind(stream) is Some(Discarded) {
            return Ok([])
          }
          let suppressed = match self.router.owner(stream) {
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
