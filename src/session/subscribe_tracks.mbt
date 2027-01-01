///|
priv struct SubscribeTracksRequest {
  mut prefix : @protocol.TrackNamespace
  mut parameters : Array[@protocol.MessageParameter]
  core : RequestCore
  mut pending_update : (RequestId, @protocol.TrackNamespace)?
}

///|
priv struct InboundSubscribeTracks {
  request_id : RequestId
  mut prefix : @protocol.TrackNamespace
  parameters : Array[@protocol.MessageParameter]
  core : RequestCore
  mut pending_updates : Array[(RequestId, @protocol.TrackNamespace)]
  skipped : Array[@protocol.TrackName]
  mut end_notified : Bool
}

///|
fn namespace_suffix(
  full : @protocol.TrackNamespace,
  prefix : @protocol.TrackNamespace,
) -> @protocol.TrackNamespace? {
  if !full.fields.has_prefix(prefix.fields) {
    return None
  }
  Some({ fields: full.fields[prefix.fields.length():].to_owned(), })
}

///|
fn track_name_from_suffix(
  prefix : @protocol.TrackNamespace,
  suffix : @protocol.TrackNamespace,
  name : Bytes,
) -> @protocol.TrackName? {
  match @protocol.join_track_namespace(prefix, suffix) {
    Ok(track_namespace) =>
      Some({ namespace_fields: track_namespace.fields, name, })
    Err(_) => None
  }
}

///|
fn Session::receive_peer_subscribe_tracks(
  self : Session,
  stream : StreamId,
  message : @protocol.NamespaceRequestMessage,
) -> Result[Array[SessionAction], SessionError] {
  if !self.peer_request_id_valid(message.request_id) {
    return Err(InvalidRequestId)
  }
  let request_id = RequestId(message.request_id)
  if self.peer_request_id_seen(request_id) {
    return Err(DuplicateRequestId)
  }
  self.router.map_peer_request(request_id, stream)
  let token = InboundRequest::new(request_id, stream)
  let parameters = match self.resolve_inbound_auth_tokens(message.parameters) {
    Ok(value) => value
    Err(Close(error)) => return Err(error)
    Err(Reject(code)) => {
      let error = auth_token_request_error(code)
      let bytes = match @protocol.encode_request_error(error) {
        Ok(value) => value
        Err(error) => return Err(Encoding(error))
      }
      self.emit_notice(
        SubscribeTracks(PeerSubscribeTracksRejectedNotice(token, error)),
      )
      return Ok([SendFin(stream, bytes)])
    }
  }
  if message.track_namespace.is_reserved() ||
    @protocol.parameters_reference_reserved_namespace(parameters) {
    let error = @protocol.RequestErrorMessage::does_not_exist()
    let bytes = match @protocol.encode_request_error(error) {
      Ok(value) => value
      Err(error) => return Err(Encoding(error))
    }
    self.emit_notice(
      SubscribeTracks(PeerSubscribeTracksRejectedNotice(token, error)),
    )
    return Ok([SendFin(stream, bytes)])
  }
  if self.control.goaway_sent() || self.control.goaway_received() {
    let error = @protocol.RequestErrorMessage::going_away()
    let bytes = match @protocol.encode_request_error(error) {
      Ok(value) => value
      Err(codec_error) => return Err(Encoding(codec_error))
    }
    self.emit_notice(
      SubscribeTracks(PeerSubscribeTracksRejectedNotice(token, error)),
    )
    return Ok([SendFin(stream, bytes)])
  }
  if range_filters_invalid(parameters, self.local_max_filter_ranges) {
    let error = match
      @protocol.encode_request_error(
        @protocol.RequestErrorMessage::invalid_filter(),
      ) {
      Ok(value) => value
      Err(error) => return Err(Encoding(error))
    }
    self.emit_notice(
      SubscribeTracks(
        PeerSubscribeTracksRejectedNotice(
          token,
          @protocol.RequestErrorMessage::invalid_filter(),
        ),
      ),
    )
    return Ok([SendFin(stream, error)])
  }
  for
    (_, existing) in self.requests.subscription_tracks.inbound_subscribe_tracks {
    if existing.core.state.is_accepted() &&
      namespace_prefixes_overlap(existing.prefix, message.track_namespace) {
      let error = @protocol.RequestErrorMessage::prefix_overlap()
      let bytes = match @protocol.encode_request_error(error) {
        Ok(value) => value
        Err(error) => return Err(Encoding(error))
      }
      self.emit_notice(
        SubscribeTracks(PeerSubscribeTracksRejectedNotice(token, error)),
      )
      return Ok([SendFin(stream, bytes)])
    }
  }
  let inbound = InboundSubscribeTracks::{
    request_id,
    prefix: message.track_namespace,
    parameters,
    core: RequestCore::new(self.buffer_counter, Some(stream)),
    pending_updates: [],
    skipped: [],
    end_notified: false,
  }
  self.requests.subscription_tracks.inbound_subscribe_tracks[stream] = inbound
  self.set_request_stream_owner(
    stream,
    InboundSubscribeTracks(inbound.request_id),
  )
  self.emit_notice(
    SubscribeTracks(
      PeerSubscribeTracksRequestedNotice(
        token,
        inbound.prefix,
        inbound.parameters,
      ),
    ),
  )
  Ok([])
}

///|
fn Session::reject_inbound_subscribe_tracks_updates(
  self : Session,
  inbound : InboundSubscribeTracks,
  stream : StreamId,
  extra_update_id : RequestId?,
  error : @protocol.RequestErrorMessage,
) -> Result[Array[SessionAction], SessionError] {
  let bytes = match @protocol.encode_request_error(error) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  let rejected = inbound.pending_updates.map(fn(pending) { pending.0 })
  match extra_update_id {
    Some(update_id) => rejected.push(update_id)
    None => ()
  }
  inbound.pending_updates = []
  inbound.core.state = Terminal
  self.note_request_local_fin(stream)
  self.release_peer_update_ids(rejected)
  for rejected_id in rejected {
    self.emit_notice(
      SubscribeTracks(
        PeerSubscribeTracksUpdateRejectedNotice(
          InboundRequestUpdate::new(inbound.request_id, rejected_id, stream),
          error,
        ),
      ),
    )
  }
  self.notify_inbound_subscribe_tracks_ended(stream, inbound)
  Ok(self.finish_actions([SendFin(stream, bytes)]))
}

///|
fn Session::notify_inbound_subscribe_tracks_ended(
  self : Session,
  stream : StreamId,
  inbound : InboundSubscribeTracks,
) -> Unit {
  if inbound.end_notified {
    return
  }
  inbound.end_notified = true
  self.emit_notice(
    SubscribeTracks(
      PeerSubscribeTracksEndedNotice(
        InboundRequest::new(inbound.request_id, stream),
      ),
    ),
  )
}

///|
fn Session::receive_peer_subscribe_tracks_update(
  self : Session,
  stream : StreamId,
  update : @protocol.RequestUpdateMessage,
) -> Result[Array[SessionAction], SessionError] {
  if !self.peer_request_id_valid(update.request_id) {
    return Err(InvalidRequestId)
  }
  let update_id = RequestId(update.request_id)
  if self.peer_request_id_seen(update_id) {
    return Err(DuplicateRequestId)
  }
  match self.router.owner(stream) {
    Some(owner) if owner.family() == InboundSubscribeTracksFamily => ()
    _ => return Err(UnknownStream)
  }
  let inbound = match self.requests.inbound_subscribe_tracks(stream) {
    Some(value) => value
    None => return Ok([])
  }
  match self.ensure_request_update_allowed(inbound.pending_updates.length()) {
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
  if !inbound.core.state.is_accepted() {
    return Err(SubscriptionNotAccepted)
  }
  if token_reject is Some(code) {
    match self.register_peer_update_id(update_id, stream) {
      Ok(_) => ()
      Err(error) => return Err(error)
    }
    return self.reject_inbound_subscribe_tracks_updates(
      inbound,
      stream,
      Some(update_id),
      auth_token_request_error(code),
    )
  }
  guard namespace_parameter_prefix(parameters) is Ok(prefix) else {
    return Err(UnexpectedPeerMessage)
  }
  let token = InboundRequestUpdate::new(inbound.request_id, update_id, stream)
  if prefix.is_reserved() {
    return self.reject_inbound_subscribe_tracks_updates(
      inbound,
      stream,
      Some(update_id),
      @protocol.RequestErrorMessage::does_not_exist(),
    )
  }
  for (_, other) in self.requests.subscription_tracks.inbound_subscribe_tracks {
    if other.request_id != inbound.request_id &&
      other.core.state.is_accepted() &&
      namespace_prefixes_overlap(other.prefix, prefix) {
      let error = @protocol.RequestErrorMessage::prefix_overlap()
      return self.reject_inbound_subscribe_tracks_updates(
        inbound,
        stream,
        Some(update_id),
        error,
      )
    }
  }
  match self.register_peer_update_id(update_id, stream) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  inbound.pending_updates.push((update_id, prefix))
  if self.control.goaway_sent() {
    return self.reject_inbound_subscribe_tracks_updates(
      inbound,
      stream,
      None,
      @protocol.RequestErrorMessage::going_away(),
    )
  }
  self.emit_notice(
    SubscribeTracks(
      PeerSubscribeTracksUpdateRequestedNotice(token, prefix, parameters),
    ),
  )
  Ok([])
}

///|
#warnings("-unused_default_value")
/// @effects-api
fn Session::subscribe_tracks(
  self : Session,
  prefix : @protocol.TrackNamespace,
  parameters~ : Array[@protocol.MessageParameter] = [],
) -> Result[(RequestId, Array[SessionAction]), SessionError] {
  match self.ensure_new_request_allowed() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if prefix.is_reserved() {
    return Err(ReservedNamespace)
  }
  if !self.lifecycle.handshake_complete() {
    return Err(HandshakeNotComplete)
  }
  if range_filters_invalid(parameters, self.peer_max_filter_ranges) {
    return Err(InvalidFilter)
  }
  match self.validate_outbound_parameters(parameters) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let request_id = self.allocate_request_id()
  self.requests.subscription_tracks.subscribe_tracks_requests[request_id] = {
    prefix,
    parameters,
    core: RequestCore::new(self.buffer_counter, None),
    pending_update: None,
  }
  Ok(
    (
      request_id,
      self.finish_actions([OpenStream(Bidirectional, Request(request_id))]),
    ),
  )
}

///|
fn Session::open_subscribe_tracks_stream(
  self : Session,
  request_id : RequestId,
  stream : StreamId,
) -> Result[Array[SessionAction], SessionError]? {
  guard self.requests.subscribe_tracks_request(request_id) is Some(request) else {
    return None
  }
  if request.core.stream is Some(_) {
    return Some(Err(DuplicateStream))
  }
  if request.core.state.is_terminal() {
    request.core.stream = Some(stream)
    self.set_request_stream_owner(stream, SubscribeTracksResponse(request_id))
    if request.core.lifetime.cancelled {
      let code = request.core.lifetime.cancel_error_code.unwrap_or(1UL)
      ignore(
        self.advance_request_stream_route_lifetime(stream, Cancel(code), true),
      )
      self.refresh_request_stream_route(stream)
      return Some(Ok([AbortSend(stream, code), StopReceiving(stream, code)]))
    }
    return Some(Ok([]))
  }
  let prepared = match
    self.prepare_outbound_parameters(stream, request.parameters) {
    Ok(value) => value
    Err(error) => return Some(Err(error))
  }
  let bytes = match
    @protocol.encode_subscribe_tracks({
      request_id: request_id.to_uint64(),
      track_namespace: request.prefix,
      parameters: prepared.parameters,
    }) {
    Ok(value) => value
    Err(error) => return Some(Err(Encoding(error)))
  }
  self.commit_outbound_parameters(prepared)
  request.parameters = prepared.parameters
  request.core.stream = Some(stream)
  self.set_request_stream_owner(stream, SubscribeTracksResponse(request_id))
  Some(Ok([SendChunk(stream, bytes)]))
}

///|
fn Session::receive_subscribe_tracks_response(
  self : Session,
  request_id : RequestId,
  stream : StreamId,
  bytes : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  let request = match self.requests.subscribe_tracks_request(request_id) {
    Some(value) => value
    None => return Ok([])
  }
  if request.core.lifetime.cancelled || request.core.lifetime.peer_send_closed {
    return Ok([])
  }
  if request.core.state.is_terminal() {
    return Err(UnexpectedPeerMessage)
  }
  if buffer_limit_exceeded(
      request.core.response_buffer.length(),
      bytes.length(),
      self.config.request_stream_buffer_limit,
    ) {
    return Err(BufferLimitExceeded)
  }
  match self.ensure_session_buffer_budget(bytes.length()) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  request.core.response_buffer.append(bytes)
  match
    self.ensure_clock_for_buffered_frames(stream, request.core.response_buffer) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let actions : Array[SessionAction] = []
  while true {
    let context = if request.core.state.is_accepted() &&
      request.pending_update is Some(_) {
      @protocol.RequestStreamFor(RequestUpdate)
    } else if request.core.state.is_accepted() {
      RequestStream
    } else {
      RequestStreamFor(SubscribeTracks)
    }
    match
      self.decode_next_session_frame(request.core.response_buffer, context) {
      Err(error) => return Err(error)
      Ok(Incomplete(_)) => return Ok(actions)
      Ok(Invalid(error)) => return Err(Decode(error))
      Ok(Complete(message, _)) => {
        if control_message_acknowledges_auth_tokens(message) {
          self.acknowledge_outbound_auth_tokens(stream)
        }
        let remainder = request.core.response_buffer.take_remainder()
        let frame_actions = match (request.core.state, message) {
          (Pending, RequestOk(_)) => {
            request.core.state = Accepted
            self.emit_notice(
              SubscribeTracks(LocalSubscribeTracksEstablishedNotice(request_id)),
            )
            []
          }
          (Pending, RequestError(error)) => {
            request.core.state = Terminal
            let fin_actions = self.request_local_fin_actions(stream)
            self.emit_notice(
              SubscribeTracks(
                LocalSubscribeTracksRejectedNotice(request_id, error),
              ),
            )
            fin_actions
          }
          (Accepted, PublishSkipped(skipped)) =>
            match
              track_name_from_suffix(
                request.prefix,
                skipped.track_namespace_suffix,
                skipped.track_name,
              ) {
              Some(track) => {
                self.emit_notice(
                  Publish(LocalPublishSkippedReceivedNotice(request_id, track)),
                )
                []
              }
              None => return Err(UnexpectedPeerMessage)
            }
          (Accepted, RequestOk(response)) if request.pending_update
            is Some((update_id, prefix)) => {
            request.pending_update = None
            request.prefix = prefix
            self.emit_notice(
              SubscribeTracks(
                LocalSubscribeTracksUpdateAcceptedNotice(
                  request_id, update_id, response,
                ),
              ),
            )
            []
          }
          (Accepted, RequestError(error)) if request.pending_update
            is Some((update_id, _)) => {
            request.pending_update = None
            request.core.state = Terminal
            let fin_actions = self.request_local_fin_actions(stream)
            self.emit_notice(
              SubscribeTracks(
                LocalSubscribeTracksUpdateRejectedNotice(
                  request_id, update_id, error,
                ),
              ),
            )
            fin_actions
          }
          (_, GoAway(goaway)) =>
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
        if request.core.lifetime.cancelled ||
          request.core.lifetime.peer_send_closed {
          return Ok(actions)
        }
        if request.core.state.is_terminal() {
          return Err(UnexpectedPeerMessage)
        }
        if buffer_limit_exceeded(
            0,
            remainder.length(),
            self.config.request_stream_buffer_limit,
          ) {
          return Err(BufferLimitExceeded)
        }
        request.core.response_buffer.replace_with(remainder)
      }
    }
  }
  return Ok(actions)
}

///|
/// Update the prefix of an accepted SUBSCRIBE_TRACKS request. Optional
/// parameters carry Authorization Token parameters.
#warnings("-unused_default_value")
/// @effects-api
fn Session::update_subscribe_tracks(
  self : Session,
  request_id : RequestId,
  prefix : @protocol.TrackNamespace,
  parameters~ : Array[@protocol.MessageParameter] = [],
) -> Result[(RequestId, Array[SessionAction]), SessionError] {
  match self.ensure_new_request_allowed() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if prefix.is_reserved() {
    return Err(ReservedNamespace)
  }
  guard self.requests.subscribe_tracks_request(request_id) is Some(request) else {
    return Err(UnknownRequest)
  }
  if !request.core.state.is_accepted() ||
    request.core.lifetime.local_send_closed ||
    request.core.lifetime.cancelled ||
    request.core.lifetime.peer_send_closed {
    return Err(SubscriptionNotAccepted)
  }
  if request.pending_update is Some(_) {
    return Err(RequestUpdatePending)
  }
  guard request.core.stream is Some(stream) else {
    return Err(SubscriptionNotAccepted)
  }
  let prepared = match self.prepare_outbound_parameters(stream, parameters) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  prepared.parameters.push(TrackNamespacePrefix(prefix))
  let update_id = self.allocate_request_id()
  let bytes = match
    @protocol.encode_request_update(
      { request_id: update_id.to_uint64(), parameters: prepared.parameters, },
      RequestStream,
    ) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  self.commit_outbound_parameters(prepared)
  request.pending_update = Some((update_id, prefix))
  Ok((update_id, self.finish_actions([SendChunk(stream, bytes)])))
}

///|
/// Keeps the request stream open for PUBLISH and PUBLISH_SKIPPED.
#warnings("-unused_default_value")
/// @effects-api
fn Session::accept_subscribe_tracks(
  self : Session,
  request : InboundRequest,
  response~ : @protocol.RequestOkMessage = { parameters: [], properties: b"", },
) -> Result[Array[SessionAction], SessionError] {
  let stream = request.stream
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match
    self.validate_inbound_request_route(request, InboundSubscribeTracksRoute) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let inbound = match self.requests.inbound_subscribe_tracks(stream) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  if !inbound.core.state.is_pending() {
    return Err(UnexpectedMessage)
  }
  for
    (other_stream, other) in self.requests.subscription_tracks.inbound_subscribe_tracks {
    if other_stream != stream &&
      other.core.state.is_accepted() &&
      namespace_prefixes_overlap(other.prefix, inbound.prefix) {
      let error = @protocol.RequestErrorMessage::prefix_overlap()
      let encoded = match @protocol.encode_request_error(error) {
        Ok(value) => value
        Err(error) => return Err(Encoding(error))
      }
      inbound.core.state = Terminal
      self.note_request_local_fin(stream)
      self.emit_notice(
        SubscribeTracks(PeerSubscribeTracksRejectedNotice(request, error)),
      )
      return Ok([SendFin(stream, encoded)])
    }
  }
  let bytes = match @protocol.encode_request_ok(response, SubscribeTracks) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  inbound.core.state = Accepted
  self.emit_notice(SubscribeTracks(PeerSubscribeTracksAcceptedNotice(request)))
  Ok(self.finish_actions([SendChunk(stream, bytes)]))
}

///|
/// @effects-api
fn Session::reject_subscribe_tracks(
  self : Session,
  request : InboundRequest,
  error : @protocol.RequestErrorMessage,
) -> Result[Array[SessionAction], SessionError] {
  let stream = request.stream
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match
    self.validate_inbound_request_route(request, InboundSubscribeTracksRoute) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let inbound = match self.requests.inbound_subscribe_tracks(stream) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  if !inbound.core.state.is_pending() {
    return Err(UnexpectedMessage)
  }
  let bytes = match @protocol.encode_request_error(error) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  inbound.core.state = Terminal
  self.note_request_local_fin(stream)
  self.emit_notice(
    SubscribeTracks(PeerSubscribeTracksRejectedNotice(request, error)),
  )
  Ok(self.finish_actions([SendFin(stream, bytes)]))
}

///|
/// @effects-api
fn Session::accept_subscribe_tracks_update(
  self : Session,
  update : InboundRequestUpdate,
  response : @protocol.RequestOkMessage,
) -> Result[Array[SessionAction], SessionError] {
  let stream = update.stream
  let update_id = update.update_id
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match
    self.validate_inbound_request_update_route(
      update,
      InboundSubscribeTracksRoute,
    ) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let inbound = match self.requests.inbound_subscribe_tracks(stream) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  if !inbound.core.state.is_accepted() ||
    inbound.pending_updates.is_empty() ||
    inbound.pending_updates[0].0 != update_id {
    return Err(RequestUpdatePending)
  }
  let (_, prefix) = inbound.pending_updates[0]
  for
    (other_stream, other) in self.requests.subscription_tracks.inbound_subscribe_tracks {
    if other_stream != stream &&
      other.core.state.is_accepted() &&
      namespace_prefixes_overlap(other.prefix, prefix) {
      return self.reject_subscribe_tracks_update(
        update,
        @protocol.RequestErrorMessage::prefix_overlap(),
      )
    }
  }
  let bytes = match @protocol.encode_request_ok(response, RequestUpdate) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  ignore(inbound.pending_updates.remove(0))
  self.release_peer_update_id(update_id)
  inbound.prefix = prefix
  self.emit_notice(
    SubscribeTracks(PeerSubscribeTracksUpdateAcceptedNotice(update, response)),
  )
  Ok(self.finish_actions([SendChunk(stream, bytes)]))
}

///|
/// @effects-api
fn Session::reject_subscribe_tracks_update(
  self : Session,
  update : InboundRequestUpdate,
  error : @protocol.RequestErrorMessage,
) -> Result[Array[SessionAction], SessionError] {
  let stream = update.stream
  let update_id = update.update_id
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match
    self.validate_inbound_request_update_route(
      update,
      InboundSubscribeTracksRoute,
    ) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let inbound = match self.requests.inbound_subscribe_tracks(stream) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  if !inbound.core.state.is_accepted() ||
    inbound.pending_updates.is_empty() ||
    inbound.pending_updates[0].0 != update_id {
    return Err(RequestUpdatePending)
  }
  self.reject_inbound_subscribe_tracks_updates(inbound, stream, None, error)
}

///|
/// The track must fall under the request's namespace prefix.
/// @effects-api
fn Session::publish_skipped(
  self : Session,
  request_id : RequestId,
  track : @protocol.TrackName,
) -> Result[Array[SessionAction], SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let stream = match
    self.inbound_request_stream_for_family(
      request_id,
      InboundSubscribeTracksRoute,
    ) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  let inbound = match self.requests.inbound_subscribe_tracks(stream) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  if !inbound.core.state.is_accepted() {
    return Err(SubscriptionNotAccepted)
  }
  if inbound.skipped.contains(track) {
    return Err(UnexpectedMessage)
  }
  let full_namespace = @protocol.TrackNamespace::{
    fields: track.namespace_fields,
  }
  let suffix = match namespace_suffix(full_namespace, inbound.prefix) {
    Some(value) => value
    None => return Err(UnexpectedMessage)
  }
  let bytes = match
    @protocol.encode_publish_skipped({
      track_namespace_suffix: suffix,
      track_name: track.name,
    }) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  inbound.skipped.push(track)
  Ok(self.finish_actions([SendChunk(stream, bytes)]))
}

///|
#warnings("-missing_doc")
pub fn Session::subscribe_tracks_allows_track(
  self : Session,
  request_id : RequestId,
  track_properties : Bytes,
) -> Result[Bool, SessionError] {
  let stream = match
    self.inbound_request_stream_for_family(
      request_id,
      InboundSubscribeTracksRoute,
    ) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  let inbound = match self.requests.inbound_subscribe_tracks(stream) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  if !inbound.core.state.is_accepted() {
    return Err(SubscriptionNotAccepted)
  }
  match resolve_range_filters(inbound.parameters, b"") {
    Some(filters) => Ok(filters.allows_track(track_properties))
    None => Ok(true)
  }
}

///|
fn Session::finish_subscribe_tracks_local_stream(
  self : Session,
  stream : StreamId,
  request_id : RequestId,
) -> Result[Array[SessionAction], SessionError] {
  let request = match self.requests.subscribe_tracks_request(request_id) {
    Some(value) => value
    None => return Ok([])
  }
  if request.core.state.is_pending() ||
    !request.core.response_buffer.is_empty() ||
    self.has_inbound_buffer(stream) {
    return Err(UnexpectedPeerMessage)
  }
  guard self.advance_request_stream_route_lifetime(stream, PeerFin, true)
    is Some(_) else {
    return Ok([])
  }
  // A peer FIN ends the response direction, so any pending update cannot be
  // answered and the request is complete. The requester closes its remaining
  // direction with FIN per Draft 22 §6.4.2.2.
  request.core.state = Terminal
  request.core.response_buffer.clear()
  request.pending_update = None
  self.release_inbound_buffer(stream)
  Ok(self.request_local_fin_actions(stream))
}

///|
fn Session::finish_inbound_subscribe_tracks_stream(
  self : Session,
  stream : StreamId,
) -> Result[Array[SessionAction], SessionError] {
  // Draft 22 §6.4.2.2: peer FIN only ends the subscriber's update direction.
  // Pending update responses can still be sent on the local direction.
  guard self.requests.inbound_subscribe_tracks(stream) is Some(_) else {
    return Ok([])
  }
  guard self.advance_request_stream_route_lifetime(stream, PeerFin, true)
    is Some(_) else {
    return Ok([])
  }
  self.release_inbound_buffer(stream)
  Ok([])
}

///|
fn Session::end_subscribe_tracks_local_request(
  self : Session,
  stream : StreamId,
  request_id : RequestId,
  event : @moq_lifecycle.RequestLifetimeEvent,
) -> Array[SessionAction] {
  self.router.clear_request_goaway_deadline(stream)
  let request = match self.requests.subscribe_tracks_request(request_id) {
    Some(value) => value
    None => return []
  }
  let update = match
    self.transition_request_stream_route_lifetime(stream, event, true) {
    Some(value) => value
    None => return []
  }
  request.core.state = Terminal
  request.core.response_buffer.clear()
  request.pending_update = None
  self.release_inbound_buffer(stream)
  lifetime_transition_actions(stream, update)
}

///|
fn Session::end_inbound_subscribe_tracks_request(
  self : Session,
  stream : StreamId,
  event : @moq_lifecycle.RequestLifetimeEvent,
) -> Array[SessionAction] {
  self.router.clear_request_goaway_deadline(stream)
  let inbound = match self.requests.inbound_subscribe_tracks(stream) {
    Some(value) => value
    None => return []
  }
  let update = match
    self.transition_request_stream_route_lifetime(stream, event, true) {
    Some(value) => value
    None => return []
  }
  let was_terminal = inbound.core.state.is_terminal()
  inbound.core.state = Terminal
  let pending_ids = inbound.pending_updates.map(fn(pending) { pending.0 })
  inbound.pending_updates = []
  self.release_peer_update_ids(pending_ids)
  self.release_inbound_buffer(stream)
  let actions = lifetime_transition_actions(stream, update)
  if !was_terminal {
    self.notify_inbound_subscribe_tracks_ended(stream, inbound)
  }
  actions
}
