///|
fn fetch_object_in_range(
  fetch : ClientFetch,
  object : @protocol.FetchObject,
) -> Bool {
  let location = @protocol.FetchLocation::{
    group: object.group_id,
    object: object.object_id,
  }
  fetch_location_in_range(fetch, location)
}

///|
fn fetch_location_in_range(
  fetch : ClientFetch,
  location : @protocol.FetchLocation,
) -> Bool {
  @protocol.fetch_location_in_range(
    fetch.start,
    fetch.end_location.unwrap_or(fetch.end),
    location,
  )
}

///|
fn fetch_location_not_after(
  end : @protocol.FetchLocation,
  requested_end : @protocol.FetchLocation,
) -> Bool {
  @protocol.fetch_location_not_after(end, requested_end)
}

///|
fn Session::receive_fetch_response(
  self : Session,
  request_id : RequestId,
  stream : StreamId,
  bytes : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  let fetch = match self.requests.fetch_record(request_id) {
    Some(value) => value
    None => return Ok([])
  }
  if fetch.core.stream != Some(stream) {
    return Err(UnexpectedPeerMessage)
  }
  if fetch.core.lifetime.cancelled || fetch.core.state.is_terminal() {
    return Ok([])
  }
  if buffer_limit_exceeded(
      fetch.core.response_buffer.length(),
      bytes.length(),
      self.config.request_stream_buffer_limit,
    ) {
    return Err(BufferLimitExceeded)
  }
  match self.ensure_session_buffer_budget(bytes.length()) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  fetch.core.response_buffer.append(bytes)
  let actions : Array[SessionAction] = []
  while true {
    match
      self.decode_next_session_frame(
        fetch.core.response_buffer,
        FetchRequestStream,
      ) {
      Err(error) => return Err(error)
      Ok(Incomplete(_)) => return Ok(actions)
      Ok(Invalid(error)) =>
        match
          self.track_properties_decode_malformed(
            fetch.track,
            error,
            Some(request_id),
            true,
          ) {
          Some(more) => {
            fetch.core.response_buffer.clear()
            actions.append(more)
            return Ok(actions)
          }
          None => return Err(Decode(error))
        }
      Ok(Complete(message, _)) => {
        if control_message_acknowledges_auth_tokens(message) {
          self.acknowledge_outbound_auth_tokens(stream)
        }
        let remainder = fetch.core.response_buffer.take_remainder()
        let frame_actions : Array[SessionAction] = match message {
          FetchOk(response) if fetch.core.state.is_pending() =>
            match
              @protocol.unknown_mandatory_track_property(
                response.track_properties,
              ) {
              Err(_) => return Err(UnexpectedPeerMessage)
              Ok(Some(_)) => {
                let error = @protocol.RequestErrorMessage::unsupported_extension()
                self.terminate_fetch(
                  fetch,
                  [],
                  Some(Fetch(LocalFetchFailedNotice(request_id, error))),
                  StopFetchData(@protocol.stream_reset_cancelled),
                )
              }
              Ok(None) => {
                let end_location = exclusive_end_from_inclusive(
                  response.end_location,
                )
                if response.end_location.group < fetch.start.group ||
                  (
                    response.end_location.group == fetch.start.group &&
                    response.end_location.object < fetch.start.object
                  ) {
                  return Err(InvalidFetchRange)
                }
                if !fetch_location_not_after(end_location, fetch.end) {
                  return Err(InvalidFetchRange)
                }
                fetch.end_location = Some(end_location)
                fetch.end_of_track = response.end_of_track == 1
                fetch.core.state = Accepted
                self.emit_notice(
                  Fetch(LocalFetchAcceptedNotice(request_id, stream)),
                )
                self.emit_notice(
                  Fetch(
                    LocalFetchResponseAcceptedNotice(
                      request_id, stream, response,
                    ),
                  ),
                )
                if fetch.end_of_track {
                  self.emit_notice(
                    Fetch(LocalFetchEndOfTrackNotice(request_id)),
                  )
                }
                self.complete_inbound_fetch_if_ready(fetch)
              }
            }
          RequestError(error) if fetch.core.state.is_pending() =>
            self.terminate_fetch(
              fetch,
              [],
              Some(Fetch(LocalFetchFailedNotice(request_id, error))),
              StopFetchData(error.code),
            )
          RequestUpdate(update) => {
            if !self.peer_request_id_valid(update.request_id) {
              return Err(InvalidRequestId)
            }
            let update_request_id = RequestId(update.request_id)
            if self.peer_request_id_seen(update_request_id) {
              return Err(DuplicateRequestId)
            }
            match
              self.ensure_request_update_allowed(
                fetch.pending_peer_updates.length(),
              ) {
              Ok(_) => ()
              Err(error) => return Err(error)
            }
            let resolved = self.resolve_inbound_auth_tokens(update.parameters)
            let mut token_reject : UInt64? = None
            let parameters = match resolved {
              Ok(value) => value
              Err(Close(error)) => return Err(error)
              Err(Reject(code)) => {
                token_reject = Some(code)
                []
              }
            }
            if fetch.locally_initiated ||
              !fetch.core.state.is_accepted() ||
              fetch.core.lifetime.peer_send_closed {
              return Err(UnexpectedPeerMessage)
            }
            if token_reject is Some(code) {
              let error = auth_token_request_error(code)
              let error_bytes = match @protocol.encode_request_error(error) {
                Ok(value) => value
                Err(codec_error) => return Err(Encoding(codec_error))
              }
              match self.register_peer_update_id(update_request_id, stream) {
                Ok(_) => ()
                Err(error) => return Err(error)
              }
              let rejected_ids = fetch.pending_peer_updates.map(fn(pending) {
                pending.request_id
              })
              rejected_ids.push(update_request_id)
              fetch.pending_peer_updates = []
              self.release_peer_update_ids(rejected_ids)
              for rejected_id in rejected_ids {
                self.emit_notice(
                  Fetch(
                    PeerFetchUpdateRejectedNotice(
                      InboundRequestUpdate::new(request_id, rejected_id, stream),
                      error,
                    ),
                  ),
                )
              }
              let termination = self.terminate_fetch(
                fetch,
                [SendChunk(stream, error_bytes)],
                None,
                AbortFetchData(error.code),
              )
              return Ok(actions + termination)
            }
            if self.control.goaway_sent() {
              let error = @protocol.RequestErrorMessage::going_away()
              let error_bytes = match @protocol.encode_request_error(error) {
                Ok(value) => value
                Err(codec_error) => return Err(Encoding(codec_error))
              }
              match self.register_peer_update_id(update_request_id, stream) {
                Ok(_) => ()
                Err(error) => return Err(error)
              }
              self.release_peer_update_id(update_request_id)
              [SendChunk(stream, error_bytes)]
            } else {
              match self.register_peer_update_id(update_request_id, stream) {
                Ok(_) => ()
                Err(error) => return Err(error)
              }
              fetch.pending_peer_updates.push({
                request_id: update_request_id,
                parameters,
              })
              self.emit_notice(
                Fetch(
                  PeerFetchUpdateRequestedNotice(
                    InboundRequestUpdate::new(
                      request_id, update_request_id, stream,
                    ),
                    parameters,
                  ),
                ),
              )
              []
            }
          }
          RequestOk(response) if fetch.locally_initiated &&
            fetch.pending_update_id is Some(update_id) => {
            if !self.local_request_id_valid(update_id.to_uint64()) {
              return Err(UnexpectedPeerMessage)
            }
            fetch.pending_update_id = None
            fetch.parameters = @protocol.merge_parameters(
              fetch.parameters,
              fetch.pending_update_parameters,
            )
            fetch.pending_update_parameters = []
            self.emit_notice(
              Fetch(
                LocalFetchUpdateAcceptedNotice(request_id, update_id, response),
              ),
            )
            []
          }
          RequestError(error) if fetch.locally_initiated &&
            fetch.pending_update_id is Some(_) => {
            let update_id = match fetch.pending_update_id {
              Some(update_id) => update_id
              None => return Err(UnexpectedPeerMessage)
            }
            fetch.pending_update_id = None
            fetch.pending_update_parameters = []
            self.emit_notice(
              Fetch(
                LocalFetchUpdateRejectedNotice(request_id, update_id, error),
              ),
            )
            []
          }
          GoAway(goaway) =>
            match self.receive_request_goaway(stream, goaway) {
              Ok(actions) => actions
              Err(error) => return Err(error)
            }
          _ => return Err(UnexpectedPeerMessage)
        }
        actions.append(frame_actions)
        if self.lifecycle.is_closed() {
          return Ok(actions)
        }
        if remainder.is_empty() {
          return Ok(actions)
        }
        if fetch.core.stream != Some(stream) {
          return Err(UnexpectedPeerMessage)
        }
        if fetch.core.lifetime.cancelled || fetch.core.state.is_terminal() {
          return Ok(actions)
        }
        if buffer_limit_exceeded(
            0,
            remainder.length(),
            self.config.request_stream_buffer_limit,
          ) {
          return Err(BufferLimitExceeded)
        }
        fetch.core.response_buffer.replace_with(remainder)
      }
    }
  }
  return Ok(actions)
}

///|
/// @effects-api
fn Session::accept_fetch_update(
  self : Session,
  update : InboundRequestUpdate,
) -> Result[Array[SessionAction], SessionError] {
  let request_id = update.request_id
  let update_id = update.update_id
  let stream = update.stream
  let fetch = match self.requests.fetch_record(request_id) {
    Some(value) if !value.locally_initiated && value.core.state.is_accepted() =>
      value
    _ => return Err(UnknownRequest)
  }
  if fetch.core.stream != Some(stream) {
    return Err(UnknownStream)
  }
  if fetch.pending_peer_updates.is_empty() ||
    fetch.pending_peer_updates[0].request_id != update_id {
    return Err(RequestUpdatePending)
  }
  let pending = fetch.pending_peer_updates.remove(0)
  self.release_peer_update_id(update_id)
  fetch.parameters = @protocol.merge_parameters(
    fetch.parameters,
    pending.parameters,
  )
  let encoded = match
    @protocol.encode_request_ok(
      { parameters: [], properties: b"", },
      FetchUpdate,
    ) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  Ok(self.finish_actions([SendChunk(stream, encoded)]))
}

///|
/// @effects-api
fn Session::reject_fetch_update(
  self : Session,
  update : InboundRequestUpdate,
  error : @protocol.RequestErrorMessage,
) -> Result[Array[SessionAction], SessionError] {
  let request_id = update.request_id
  let update_id = update.update_id
  let stream = update.stream
  let fetch = match self.requests.fetch_record(request_id) {
    Some(value) if !value.locally_initiated && value.core.state.is_accepted() =>
      value
    _ => return Err(UnknownRequest)
  }
  if fetch.core.stream != Some(stream) {
    return Err(UnknownStream)
  }
  if fetch.pending_peer_updates.is_empty() ||
    fetch.pending_peer_updates[0].request_id != update_id {
    return Err(UnknownRequest)
  }
  let encoded = match @protocol.encode_request_error(error) {
    Ok(value) => value
    Err(codec_error) => return Err(Encoding(codec_error))
  }
  let actions : Array[SessionAction] = [SendChunk(stream, encoded)]
  let rejected_ids = fetch.pending_peer_updates.map(fn(pending) {
    pending.request_id
  })
  fetch.pending_peer_updates = []
  self.release_peer_update_ids(rejected_ids)
  for rejected_id in rejected_ids {
    self.emit_notice(
      Fetch(
        PeerFetchUpdateRejectedNotice(
          InboundRequestUpdate::new(request_id, rejected_id, stream),
          error,
        ),
      ),
    )
  }
  Ok(
    self.finish_actions(
      self.terminate_fetch(fetch, actions, None, AbortFetchData(error.code)),
    ),
  )
}
