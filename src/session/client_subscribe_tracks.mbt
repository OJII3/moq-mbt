///|
#derive(Eq)
priv enum SubscribeTracksRequestState {
  SubscribeTracksPending
  SubscribeTracksEstablished
  SubscribeTracksTerminal
}

///|
/// A local SUBSCRIBE_TRACKS request. It asks the peer to send PUBLISH messages
/// for tracks under a namespace prefix.
priv struct SubscribeTracksRequest {
  mut prefix : @protocol.TrackNamespace
  parameters : Array[@protocol.MessageParameter]
  mut stream : Int64?
  mut response_buffer : Bytes
  mut state : SubscribeTracksRequestState
  mut pending_update : (UInt64, @protocol.TrackNamespace)?
  mut lifetime : @lifecycle.RequestLifetime
}

///|
/// A peer SUBSCRIBE_TRACKS request. The application answers it and may send
/// PUBLISH or PUBLISH_SKIPPED messages on the same stream.
priv struct InboundSubscribeTracks {
  request_id : UInt64
  mut prefix : @protocol.TrackNamespace
  parameters : Array[@protocol.MessageParameter]
  mut state : SubscriptionState
  mut pending_updates : Array[(UInt64, @protocol.TrackNamespace)]
  skipped : Array[@protocol.TrackName]
  mut lifetime : @lifecycle.RequestLifetime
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
fn ClientSession::receive_peer_subscribe_tracks(
  self : ClientSession,
  stream : Int64,
  message : @protocol.NamespaceRequestMessage,
) -> Result[Array[SessionAction], ClientSessionError] {
  if (message.request_id & 1UL) != 1UL {
    return Err(InvalidRequestId)
  }
  if self.peer_request_ids.get(message.request_id) is Some(_) {
    return Err(DuplicateRequestId)
  }
  self.peer_request_ids[message.request_id] = stream
  if self.control_goaway_sent {
    let error = match
      @protocol.encode_request_error({
        code: request_error_going_away,
        retry_interval: 0UL,
        reason: b"",
        redirect: b"",
      }) {
      Ok(value) => value
      Err(error) => return Err(Encoding(error))
    }
    return Ok([SendFin(stream, error)])
  }
  if range_filters_invalid(message.parameters, self.local_max_filter_ranges) {
    let error = match
      @protocol.encode_request_error({
        code: 0x36UL,
        retry_interval: 0UL,
        reason: b"",
        redirect: b"",
      }) {
      Ok(value) => value
      Err(error) => return Err(Encoding(error))
    }
    return Ok([
      SendFin(stream, error),
      EmitNotice(
        SubscribeTracksRejected(
          RequestId(message.request_id),
          StreamId(stream),
          { code: 0x36UL, retry_interval: 0UL, reason: b"", redirect: b"", },
        ),
      ),
    ])
  }
  for (_, existing) in self.inbound_subscribe_tracks {
    if existing.state == Active &&
      namespace_prefixes_overlap(existing.prefix, message.track_namespace) {
      let error = @protocol.RequestErrorMessage::{
        code: 0x30UL,
        retry_interval: 0UL,
        reason: b"",
        redirect: b"",
      }
      let bytes = match @protocol.encode_request_error(error) {
        Ok(value) => value
        Err(error) => return Err(Encoding(error))
      }
      return Ok([
        SendFin(stream, bytes),
        EmitNotice(
          SubscribeTracksRejected(
            RequestId(message.request_id),
            StreamId(stream),
            error,
          ),
        ),
      ])
    }
  }
  let inbound = InboundSubscribeTracks::{
    request_id: message.request_id,
    prefix: message.track_namespace,
    parameters: message.parameters,
    state: Pending,
    pending_updates: [],
    skipped: [],
    lifetime: @lifecycle.RequestLifetime::new(),
  }
  self.inbound_subscribe_tracks[stream] = inbound
  Ok([
    EmitNotice(
      SubscribeTracksRequested(
        RequestId(inbound.request_id),
        StreamId(stream),
        inbound.prefix,
        inbound.parameters,
      ),
    ),
  ])
}

///|
fn ClientSession::receive_peer_subscribe_tracks_update(
  self : ClientSession,
  stream : Int64,
  update : @protocol.RequestUpdateMessage,
) -> Result[Array[SessionAction], ClientSessionError] {
  if (update.request_id & 1UL) != 1UL {
    return Err(InvalidRequestId)
  }
  if self.peer_request_ids.get(update.request_id) is Some(_) {
    return Err(DuplicateRequestId)
  }
  guard self.inbound_subscribe_tracks.get(stream) is Some(inbound) else {
    return Err(UnknownStream)
  }
  if inbound.state != Active {
    return Err(SubscriptionNotAccepted)
  }
  guard namespace_parameter_prefix(update.parameters) is Ok(prefix) else {
    return Err(UnexpectedMessage)
  }
  for (_, other) in self.inbound_subscribe_tracks {
    if other.request_id != inbound.request_id &&
      other.state == Active &&
      namespace_prefixes_overlap(other.prefix, prefix) {
      let error = @protocol.RequestErrorMessage::{
        code: 0x30UL,
        retry_interval: 0UL,
        reason: b"",
        redirect: b"",
      }
      let bytes = match @protocol.encode_request_error(error) {
        Ok(value) => value
        Err(error) => return Err(Encoding(error))
      }
      inbound.state = Ended
      self.note_request_local_fin(stream)
      return Ok([
        SendFin(stream, bytes),
        EmitNotice(
          SubscribeTracksUpdateRejected(
            RequestId(inbound.request_id),
            RequestId(update.request_id),
            error,
          ),
        ),
      ])
    }
  }
  self.peer_request_ids[update.request_id] = stream
  inbound.pending_updates.push((update.request_id, prefix))
  Ok([
    EmitNotice(
      SubscribeTracksUpdateRequested(
        RequestId(inbound.request_id),
        RequestId(update.request_id),
        StreamId(stream),
        prefix,
      ),
    ),
  ])
}

///|
/// Start a SUBSCRIBE_TRACKS request. The peer responds with PUBLISH messages
/// for matching tracks or with PUBLISH_SKIPPED.
pub fn ClientSession::subscribe_tracks(
  self : ClientSession,
  prefix : @protocol.TrackNamespace,
  parameters~ : Array[@protocol.MessageParameter] = [],
) -> Result[(RequestId, Array[SessionAction]), ClientSessionError] {
  match self.ensure_new_request_allowed() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if !self.ready {
    return Err(HandshakeNotComplete)
  }
  if range_filters_invalid(parameters, self.peer_max_filter_ranges) {
    return Err(InvalidFilter)
  }
  let request_id = self.allocate_request_id()
  self.subscribe_tracks_requests[request_id] = {
    prefix,
    parameters,
    stream: None,
    response_buffer: b"",
    state: SubscribeTracksPending,
    pending_update: None,
    lifetime: @lifecycle.RequestLifetime::new(),
  }
  Ok(
    (
      RequestId(request_id),
      self.finish_actions([
        OpenStream(Bidirectional, Request(RequestId(request_id))),
      ]),
    ),
  )
}

///|
fn ClientSession::open_subscribe_tracks_stream(
  self : ClientSession,
  request_id : UInt64,
  stream : Int64,
) -> Result[Array[SessionAction], ClientSessionError]? {
  guard self.subscribe_tracks_requests.get(request_id) is Some(request) else {
    return None
  }
  if request.stream is Some(_) {
    return Some(Err(DuplicateStream))
  }
  request.stream = Some(stream)
  self.subscribe_tracks_streams[stream] = request_id
  if request.state == SubscribeTracksTerminal {
    if request.lifetime.cancelled {
      let code = request.lifetime.cancel_error_code.unwrap_or(1UL)
      return Some(Ok([AbortSend(stream, code), StopReceiving(stream, code)]))
    }
    return Some(Ok([]))
  }
  let bytes = match
    @protocol.encode_subscribe_tracks({
      request_id,
      track_namespace: request.prefix,
      parameters: request.parameters,
    }) {
    Ok(value) => value
    Err(error) => return Some(Err(Encoding(error)))
  }
  Some(Ok([SendChunk(stream, bytes)]))
}

///|
fn ClientSession::receive_subscribe_tracks_response(
  self : ClientSession,
  request_id : UInt64,
  stream : Int64,
  bytes : Bytes,
) -> Result[Array[SessionAction], ClientSessionError] {
  let request = self.subscribe_tracks_requests.get(request_id).unwrap()
  if request.lifetime.cancelled || request.lifetime.peer_send_closed {
    return Ok([])
  }
  if request.state == SubscribeTracksTerminal {
    return Err(UnexpectedMessage)
  }
  if bytes.length() > 65546 - request.response_buffer.length() {
    return Err(BufferLimitExceeded)
  }
  request.response_buffer = request.response_buffer + bytes
  match
    @protocol.decode_control_with_context(
      request.response_buffer,
      RequestStreamFor(SubscribeTracks),
    ) {
    Incomplete => Ok([])
    Invalid(_) => Err(UnexpectedMessage)
    Complete(message, consumed) => {
      let trailing = request.response_buffer[consumed:].to_owned()
      request.response_buffer = b""
      let actions = match (request.state, message) {
        (SubscribeTracksPending, RequestOk(_)) => {
          request.state = SubscribeTracksEstablished
          [EmitNotice(SubscribeTracksEstablished(RequestId(request_id)))]
        }
        (SubscribeTracksPending, RequestError(error)) => {
          request.state = SubscribeTracksTerminal
          self.request_local_fin_actions(stream) +
          [
            EmitNotice(
              SubscribeTracksRequestRejected(RequestId(request_id), error),
            ),
          ]
        }
        (SubscribeTracksEstablished, PublishSkipped(skipped)) =>
          match
            track_name_from_suffix(
              request.prefix,
              skipped.track_namespace_suffix,
              skipped.track_name,
            ) {
            Some(track) =>
              [EmitNotice(PublishSkippedReceived(RequestId(request_id), track))]
            None => return Err(UnexpectedMessage)
          }
        (SubscribeTracksEstablished, RequestOk(response)) if request.pending_update
          is Some((update_id, prefix)) => {
          request.pending_update = None
          request.prefix = prefix
          [
            EmitNotice(
              SubscribeTracksUpdateAccepted(
                RequestId(request_id),
                RequestId(update_id),
                response,
              ),
            ),
          ]
        }
        (SubscribeTracksEstablished, RequestError(error)) if request.pending_update
          is Some((update_id, _)) => {
          request.pending_update = None
          request.state = SubscribeTracksTerminal
          self.request_local_fin_actions(stream) +
          [
            EmitNotice(
              SubscribeTracksUpdateRejected(
                RequestId(request_id),
                RequestId(update_id),
                error,
              ),
            ),
          ]
        }
        (_, GoAway(goaway)) => self.receive_request_goaway(stream, goaway)
        _ => return Err(UnexpectedMessage)
      }
      if trailing.is_empty() {
        Ok(actions)
      } else {
        match
          self.receive_subscribe_tracks_response(request_id, stream, trailing) {
          Ok(more) => Ok(actions + more)
          Err(error) => Err(error)
        }
      }
    }
  }
}

///|
/// Update the namespace prefix of an established SUBSCRIBE_TRACKS request.
pub fn ClientSession::update_subscribe_tracks(
  self : ClientSession,
  request_id : RequestId,
  prefix : @protocol.TrackNamespace,
) -> Result[(RequestId, Array[SessionAction]), ClientSessionError] {
  let request_id = request_id.to_uint64()
  match self.ensure_new_request_allowed() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  guard self.subscribe_tracks_requests.get(request_id) is Some(request) else {
    return Err(UnknownRequest)
  }
  if request.state != SubscribeTracksEstablished ||
    request.lifetime.local_send_closed ||
    request.pending_update is Some(_) {
    return Err(SubscriptionNotAccepted)
  }
  guard request.stream is Some(stream) else {
    return Err(SubscriptionNotAccepted)
  }
  let update_id = self.allocate_request_id()
  let bytes = match
    @protocol.encode_request_update({
      request_id: update_id,
      parameters: [{ kind: 0x34UL, value: NamespacePrefix(prefix), }],
    }) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  request.pending_update = Some((update_id, prefix))
  Ok((RequestId(update_id), self.finish_actions([SendChunk(stream, bytes)])))
}

///|
/// Accept a peer SUBSCRIBE_TRACKS and start delivering PUBLISH messages for
/// matching tracks on the same stream.
pub fn ClientSession::accept_subscribe_tracks(
  self : ClientSession,
  stream : StreamId,
  response~ : @protocol.RequestOkMessage = { parameters: [], properties: b"", },
) -> Result[Array[SessionAction], ClientSessionError] {
  let stream = stream.to_int64()
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  guard self.inbound_subscribe_tracks.get(stream) is Some(inbound) else {
    return Err(UnknownStream)
  }
  if inbound.state != Pending {
    return Err(UnexpectedMessage)
  }
  for (other_stream, other) in self.inbound_subscribe_tracks {
    if other_stream != stream &&
      other.state == Active &&
      namespace_prefixes_overlap(other.prefix, inbound.prefix) {
      let error = @protocol.RequestErrorMessage::{
        code: 0x30UL,
        retry_interval: 0UL,
        reason: b"",
        redirect: b"",
      }
      let encoded = match @protocol.encode_request_error(error) {
        Ok(value) => value
        Err(error) => return Err(Encoding(error))
      }
      inbound.state = Ended
      self.note_request_local_fin(stream)
      return Ok([
        SendFin(stream, encoded),
        EmitNotice(
          SubscribeTracksRejected(
            RequestId(inbound.request_id),
            StreamId(stream),
            error,
          ),
        ),
      ])
    }
  }
  let bytes = match @protocol.encode_request_ok_for(response, SubscribeTracks) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  inbound.state = Active
  Ok(
    self.finish_actions([
      SendChunk(stream, bytes),
      EmitNotice(
        SubscribeTracksAccepted(RequestId(inbound.request_id), StreamId(stream)),
      ),
    ]),
  )
}

///|
/// Reject a peer SUBSCRIBE_TRACKS with REQUEST_ERROR and FIN.
pub fn ClientSession::reject_subscribe_tracks(
  self : ClientSession,
  stream : StreamId,
  error : @protocol.RequestErrorMessage,
) -> Result[Array[SessionAction], ClientSessionError] {
  let stream = stream.to_int64()
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  guard self.inbound_subscribe_tracks.get(stream) is Some(inbound) else {
    return Err(UnknownStream)
  }
  if inbound.state != Pending {
    return Err(UnexpectedMessage)
  }
  let bytes = match @protocol.encode_request_error(error) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  inbound.state = Ended
  self.note_request_local_fin(stream)
  Ok(
    self.finish_actions([
      SendFin(stream, bytes),
      EmitNotice(
        SubscribeTracksRejected(
          RequestId(inbound.request_id),
          StreamId(stream),
          error,
        ),
      ),
    ]),
  )
}

///|
/// Accept a peer prefix update on an active SUBSCRIBE_TRACKS request.
pub fn ClientSession::accept_subscribe_tracks_update(
  self : ClientSession,
  stream : StreamId,
  update_id : RequestId,
  response : @protocol.RequestOkMessage,
) -> Result[Array[SessionAction], ClientSessionError] {
  let stream = stream.to_int64()
  let update_id = update_id.to_uint64()
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  guard self.inbound_subscribe_tracks.get(stream) is Some(inbound) else {
    return Err(UnknownStream)
  }
  if inbound.state != Active ||
    inbound.pending_updates.is_empty() ||
    inbound.pending_updates[0].0 != update_id {
    return Err(RequestUpdatePending)
  }
  let (_, prefix) = inbound.pending_updates[0]
  let bytes = match @protocol.encode_request_ok_for(response, RequestUpdate) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  ignore(inbound.pending_updates.remove(0))
  inbound.prefix = prefix
  Ok(
    self.finish_actions([
      SendChunk(stream, bytes),
      EmitNotice(
        SubscribeTracksUpdateAccepted(
          RequestId(inbound.request_id),
          RequestId(update_id),
          response,
        ),
      ),
    ]),
  )
}

///|
/// Reject a peer prefix update and end the SUBSCRIBE_TRACKS request.
pub fn ClientSession::reject_subscribe_tracks_update(
  self : ClientSession,
  stream : StreamId,
  update_id : RequestId,
  error : @protocol.RequestErrorMessage,
) -> Result[Array[SessionAction], ClientSessionError] {
  let stream = stream.to_int64()
  let update_id = update_id.to_uint64()
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  guard self.inbound_subscribe_tracks.get(stream) is Some(inbound) else {
    return Err(UnknownStream)
  }
  if inbound.state != Active ||
    inbound.pending_updates.is_empty() ||
    inbound.pending_updates[0].0 != update_id {
    return Err(RequestUpdatePending)
  }
  let bytes = match @protocol.encode_request_error(error) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  inbound.pending_updates = []
  inbound.state = Ended
  self.note_request_local_fin(stream)
  Ok(
    self.finish_actions([
      SendFin(stream, bytes),
      EmitNotice(
        SubscribeTracksUpdateRejected(
          RequestId(inbound.request_id),
          RequestId(update_id),
          error,
        ),
      ),
    ]),
  )
}

///|
/// Tell a subscriber that this publisher will not send a PUBLISH for `track`.
/// The track must fall under the request's namespace prefix.
pub fn ClientSession::publish_skipped(
  self : ClientSession,
  request_id : RequestId,
  track : @protocol.TrackName,
) -> Result[Array[SessionAction], ClientSessionError] {
  let request_id = request_id.to_uint64()
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let stream = match self.peer_request_ids.get(request_id) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  guard self.inbound_subscribe_tracks.get(stream) is Some(inbound) else {
    return Err(UnknownRequest)
  }
  if inbound.state != Active {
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
/// Evaluate the Track Property Filters of an inbound SUBSCRIBE_TRACKS request.
/// `Ok(true)` means a PUBLISH for a track with these properties may be sent.
pub fn ClientSession::subscribe_tracks_allows_track(
  self : ClientSession,
  request_id : RequestId,
  track_properties : Bytes,
) -> Result[Bool, ClientSessionError] {
  let request_id = request_id.to_uint64()
  let stream = match self.peer_request_ids.get(request_id) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  guard self.inbound_subscribe_tracks.get(stream) is Some(inbound) else {
    return Err(UnknownRequest)
  }
  if inbound.state != Active {
    return Err(SubscriptionNotAccepted)
  }
  match resolve_range_filters(inbound.parameters, b"") {
    Some(filters) => Ok(filters.allows_track(track_properties))
    None => Ok(true)
  }
}

///|
fn ClientSession::finish_subscribe_tracks_stream(
  self : ClientSession,
  stream : Int64,
) -> Result[Array[SessionAction], ClientSessionError]? {
  if self.subscribe_tracks_streams.get(stream) is Some(request_id) {
    let request = self.subscribe_tracks_requests.get(request_id).unwrap()
    if request.state == SubscribeTracksPending ||
      !request.response_buffer.is_empty() ||
      !self.inbound_buffers.get(stream).unwrap_or(b"").is_empty() {
      return Some(Err(UnexpectedMessage))
    }
    request.lifetime = request.lifetime.advance(PeerFin, true)
    request.response_buffer = b""
    self.inbound_buffers.remove(stream)
    return Some(Ok([]))
  }
  if self.inbound_subscribe_tracks.get(stream) is Some(inbound) {
    inbound.lifetime = inbound.lifetime.advance(PeerFin, true)
    self.inbound_buffers.remove(stream)
    return Some(Ok([]))
  }
  None
}

///|
fn ClientSession::end_subscribe_tracks_request(
  self : ClientSession,
  stream : Int64,
  event : @lifecycle.RequestLifetimeEvent,
) -> Array[SessionAction] {
  self.request_goaway_deadlines.remove(stream)
  if self.subscribe_tracks_streams.get(stream) is Some(request_id) {
    let request = self.subscribe_tracks_requests.get(request_id).unwrap()
    let update = request.lifetime.transition(event, true)
    request.lifetime = update.state
    request.state = SubscribeTracksTerminal
    request.response_buffer = b""
    request.pending_update = None
    self.inbound_buffers.remove(stream)
    let actions : Array[SessionAction] = []
    if update.actions.abort_send {
      actions.push(
        AbortSend(stream, request.lifetime.cancel_error_code.unwrap()),
      )
    }
    if update.actions.stop_receiving {
      actions.push(
        StopReceiving(stream, request.lifetime.cancel_error_code.unwrap()),
      )
    }
    return actions
  }
  if self.inbound_subscribe_tracks.get(stream) is Some(inbound) {
    let update = inbound.lifetime.transition(event, true)
    inbound.lifetime = update.state
    inbound.state = Ended
    inbound.pending_updates = []
    self.inbound_buffers.remove(stream)
    let actions : Array[SessionAction] = []
    if update.actions.abort_send {
      actions.push(
        AbortSend(stream, inbound.lifetime.cancel_error_code.unwrap()),
      )
    }
    if update.actions.stop_receiving {
      actions.push(
        StopReceiving(stream, inbound.lifetime.cancel_error_code.unwrap()),
      )
    }
    return actions
  }
  []
}

///|
fn ClientSession::has_active_subscribe_tracks_work(
  self : ClientSession,
) -> Bool {
  for (_, request) in self.subscribe_tracks_requests {
    if request.state != SubscribeTracksTerminal {
      return true
    }
  }
  for (_, inbound) in self.inbound_subscribe_tracks {
    if inbound.state != Ended {
      return true
    }
  }
  false
}
