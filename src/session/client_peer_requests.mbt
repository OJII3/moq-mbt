///|
fn ClientSession::receive_peer_request(
  self : ClientSession,
  stream : Int64,
  bytes : Bytes,
) -> Result[Array[SessionAction], ClientSessionError] {
  match self.request_stream_routes.get(stream) {
    Some(InboundSubscription(_)) => {
      let inbound = self.inbound_subscriptions.get(stream).unwrap()
      if inbound.lifetime.cancelled || inbound.lifetime.peer_send_closed {
        return Ok([])
      }
    }
    _ => ()
  }
  if self.ignore_late_namespace_peer_request(stream) {
    return Ok([])
  }
  let buffer = self.inbound_buffers.get(stream).unwrap_or(b"")
  if bytes.length() > 65546 - buffer.length() {
    return Err(BufferLimitExceeded)
  }
  let mut remaining = buffer + bytes
  let actions : Array[SessionAction] = []
  while !remaining.is_empty() {
    match @protocol.decode_control_with_context(remaining, RequestStream) {
      Incomplete => {
        self.inbound_buffers[stream] = remaining
        return Ok(actions)
      }
      Invalid(_) => return Err(UnexpectedMessage)
      Complete(message, consumed) => {
        remaining = remaining[consumed:].to_owned()
        match (self.request_stream_routes.get(stream), message) {
          (None, Fetch(request)) => {
            if (request.request_id & 1UL) != 1UL {
              return Err(InvalidRequestId)
            }
            if self.peer_request_ids.get(request.request_id) is Some(_) {
              return Err(DuplicateRequestId)
            }
            self.peer_request_ids[request.request_id] = stream
            let inbound_request = InboundRequest::new(
              RequestId(request.request_id),
              StreamId(stream),
            )
            if !valid_fetch_group_order(request.parameters) {
              let error = @protocol.RequestErrorMessage::{
                code: 0x11UL,
                retry_interval: 0UL,
                reason: b"",
                redirect: b"",
              }
              let error_bytes = match @protocol.encode_request_error(error) {
                Ok(value) => value
                Err(codec_error) => return Err(Encoding(codec_error))
              }
              actions.push(SendFin(stream, error_bytes))
              self.emit_notice(PeerFetchRejected(inbound_request, error))
              continue
            }
            let (start, end) = fetch_range_from_location_filter(
              fetch_location_filter(request.parameters),
            )
            if start.group > end.group ||
              (
                start.group == end.group &&
                end.object != 0UL &&
                start.object >= end.object
              ) {
              let error = @protocol.RequestErrorMessage::{
                code: 0x11UL,
                retry_interval: 0UL,
                reason: b"",
                redirect: b"",
              }
              let error_bytes = match @protocol.encode_request_error(error) {
                Ok(value) => value
                Err(codec_error) => return Err(Encoding(codec_error))
              }
              actions.push(SendFin(stream, error_bytes))
              self.emit_notice(PeerFetchRejected(inbound_request, error))
            } else if self.control_goaway_sent {
              let error = @protocol.RequestErrorMessage::{
                code: request_error_going_away,
                retry_interval: 0UL,
                reason: b"",
                redirect: b"",
              }
              let error_bytes = match @protocol.encode_request_error(error) {
                Ok(value) => value
                Err(codec_error) => return Err(Encoding(codec_error))
              }
              actions.push(SendFin(stream, error_bytes))
              self.emit_notice(PeerFetchRejected(inbound_request, error))
            } else if range_filters_invalid(
                request.parameters,
                self.local_max_filter_ranges,
              ) {
              let error = @protocol.RequestErrorMessage::{
                code: 0x36UL,
                retry_interval: 0UL,
                reason: b"",
                redirect: b"",
              }
              let error_bytes = match @protocol.encode_request_error(error) {
                Ok(value) => value
                Err(codec_error) => return Err(Encoding(codec_error))
              }
              actions.push(SendFin(stream, error_bytes))
              self.emit_notice(PeerFetchRejected(inbound_request, error))
            } else {
              self.set_request_stream_owner(
                stream,
                FetchResponse(request.request_id),
              )
              self.fetches[request.request_id] = new_client_fetch(
                request.request_id,
                request.track,
                start,
                end,
                false,
                Some(stream),
                request.parameters,
              )
              self.emit_notice(
                PeerFetchRequested(
                  inbound_request,
                  request.track,
                  start,
                  end,
                  request.parameters,
                ),
              )
            }
          }
          (None, SubscribeTracks(request)) =>
            match self.receive_peer_subscribe_tracks(stream, request) {
              Ok(values) => actions.append(values)
              Err(error) => return Err(error)
            }
          (None, SubscribeNamespace(request)) =>
            match self.receive_peer_namespace_subscription(stream, request) {
              Ok(values) => actions.append(values)
              Err(error) => return Err(error)
            }
          (None, Subscribe(request)) => {
            if (request.request_id & 1UL) != 1UL {
              return Err(InvalidRequestId)
            }
            if self.peer_request_ids.get(request.request_id) is Some(_) {
              return Err(DuplicateRequestId)
            }
            self.peer_request_ids[request.request_id] = stream
            let inbound_subscription = InboundRequest::new(
              RequestId(request.request_id),
              StreamId(stream),
            )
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
              actions.push(SendFin(stream, error))
            } else if range_filters_invalid(
                request.parameters,
                self.local_max_filter_ranges,
              ) {
              let error = @protocol.RequestErrorMessage::{
                code: 0x36UL,
                retry_interval: 0UL,
                reason: b"",
                redirect: b"",
              }
              let encoded = match @protocol.encode_request_error(error) {
                Ok(value) => value
                Err(error) => return Err(Encoding(error))
              }
              actions.push(SendFin(stream, encoded))
              self.emit_notice(PeerSubscriptionRejected(inbound_subscription))
            } else {
              let publisher_request_id = match
                self.find_publisher(request.track) {
                Some(value) => value
                None =>
                  match self.find_namespace_publisher(request.track) {
                    Some(_) =>
                      self.register_namespace_publisher_track(request.track)
                    None => return Err(TrackNotPublished)
                  }
              }
              self.inbound_subscriptions[stream] = {
                request_id: request.request_id,
                publisher_request_id,
                state: Pending,
                parameters: request.parameters,
                lifetime: @lifecycle.RequestLifetime::new(),
              }
              self.set_request_stream_owner(
                stream,
                InboundSubscription(request.request_id),
              )
              self.emit_notice(
                PeerSubscriptionRequested(inbound_subscription, request.track),
              )
            }
          }
          (None, Publish(request)) =>
            match self.receive_peer_publication(stream, request) {
              Ok(values) => actions.append(values)
              Err(error) => return Err(error)
            }
          (None, TrackStatus(request)) =>
            match self.receive_peer_track_status(stream, request) {
              Ok(values) => actions.append(values)
              Err(error) => return Err(error)
            }
          (None, PublishNamespace(request)) =>
            match self.receive_peer_namespace_publication(stream, request) {
              Ok(values) => actions.append(values)
              Err(error) => return Err(error)
            }
          (Some(InboundSubscription(_)), GoAway(goaway)) =>
            actions.append(self.receive_request_goaway(stream, goaway))
          (Some(NamespacePublicationResponse(_)), GoAway(goaway))
          | (Some(PeerNamespacePublication(_)), GoAway(goaway))
          | (Some(InboundNamespaceSubscription(_)), GoAway(goaway))
          | (Some(InboundTrackStatus(_)), GoAway(goaway))
          | (Some(InboundSubscribeTracks(_)), GoAway(goaway)) =>
            actions.append(self.receive_request_goaway(stream, goaway))
          (Some(InboundSubscription(_)), RequestUpdate(update)) =>
            match self.receive_peer_subscription_update(stream, update) {
              Ok(values) => actions.append(values)
              Err(error) => return Err(error)
            }
          (Some(NamespacePublicationResponse(_)), RequestUpdate(update))
          | (Some(PeerNamespacePublication(_)), RequestUpdate(update)) =>
            match self.receive_peer_namespace_update(stream, update) {
              Ok(values) => actions.append(values)
              Err(error) => return Err(error)
            }
          (Some(InboundSubscribeTracks(_)), RequestUpdate(update)) =>
            match self.receive_peer_subscribe_tracks_update(stream, update) {
              Ok(values) => actions.append(values)
              Err(error) => return Err(error)
            }
          (Some(InboundNamespaceSubscription(_)), RequestUpdate(update)) =>
            match
              self.receive_peer_namespace_subscription_update(stream, update) {
              Ok(values) => actions.append(values)
              Err(error) => return Err(error)
            }
          _ => return Err(UnexpectedMessage)
        }
        if self.state == Closed {
          return Ok(actions)
        }
      }
    }
  }
  self.inbound_buffers.remove(stream)
  Ok(actions)
}

///|
fn ClientSession::find_publisher(
  self : ClientSession,
  track : @protocol.TrackName,
) -> UInt64? {
  for (request_id, request) in self.requests {
    if request.kind == Publishing &&
      request.track == track &&
      request.is_accepted() &&
      !request.is_terminal() {
      return Some(request_id)
    }
  }
  None
}

///|
fn ClientSession::find_namespace_publisher(
  self : ClientSession,
  track : @protocol.TrackName,
) -> UInt64? {
  for (request_id, request) in self.namespace_requests {
    if request.locally_initiated &&
      request.state.is_accepted() &&
      !request.lifetime.cancelled &&
      !request.lifetime.peer_send_closed &&
      track.namespace_fields.has_prefix(request.track_namespace.fields) {
      return Some(request_id)
    }
  }
  None
}

///|
fn ClientSession::track_aliases_in_use(
  self : ClientSession,
) -> FixedArray[UInt64] {
  let used : Array[UInt64] = []
  for (_, request) in self.requests {
    match request.track_alias {
      Some(track_alias) => used.push(track_alias)
      None => ()
    }
  }
  let result = FixedArray::make(used.length(), 0UL)
  for i = 0; i < used.length(); i = i + 1 {
    result[i] = used[i]
  }
  result
}

///|
/// Register an inbound SUBSCRIBE that falls under an accepted PUBLISH_NAMESPACE
/// as a publishing track so the existing subscription and Object paths can
/// assign a Track Alias and forward Objects.
fn ClientSession::register_namespace_publisher_track(
  self : ClientSession,
  track : @protocol.TrackName,
) -> UInt64 {
  let request_id = self.allocate_request_id()
  let allocation = @lifecycle.allocate_track_alias(
    self.next_track_alias,
    self.track_aliases_in_use(),
  )
  let track_alias = allocation.track_alias
  self.next_track_alias = allocation.next
  self.requests[request_id] = {
    kind: Publishing,
    properties: b"",
    track,
    locally_initiated: true,
    track_alias: Some(track_alias),
    stream: None,
    response_buffer: b"",
    state: Accepted,
    dynamic_groups: false,
    lifetime: @lifecycle.RequestLifetime::new(),
    object_drain: {
      observed_streams: 0UL,
      active_streams: 0UL,
      pending_done: None,
    },
    parameters: [],
    joining_location: None,
    pending_local_update: None,
    update_failed: false,
    namespace_publisher: true,
  }
  request_id
}

///|
/// Accept a peer SUBSCRIBE that targets one of this session's published tracks.
pub fn ClientSession::accept_subscription(
  self : ClientSession,
  request : InboundRequest,
) -> Result[Array[SessionAction], ClientSessionError] {
  let stream = request.stream.to_int64()
  let request_id = request.request_id.to_uint64()
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let route_id = match self.request_stream_routes.get(stream) {
    Some(InboundSubscription(request_id)) => request_id
    _ => return Err(UnknownStream)
  }
  if route_id != request_id {
    return Err(UnknownRequest)
  }
  let inbound = self.inbound_subscriptions.get(stream).unwrap()
  if !inbound.state.is_pending() {
    return Err(UnexpectedMessage)
  }
  let publisher_request = self.requests
    .get(inbound.publisher_request_id)
    .unwrap()
  let response = match
    @protocol.encode_subscribe_ok({
      track_alias: publisher_request.track_alias.unwrap(),
      parameters: match
        self.largest_published_locations.get(inbound.publisher_request_id) {
        Some((group_id, object_id)) =>
          [{ kind: 0x09UL, value: Location(group_id, object_id), }]
        None => []
      },
      properties: publisher_request.properties,
    }) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  inbound.state = Accepted
  self.published_subscriptions[stream] = {
    opened_stream_count: 0UL,
    open_stream_count: 0UL,
    parameters: inbound.parameters,
    pending_updates: [],
    pending_failure: None,
    resolved_filter: resolve_subscription_filter(
      inbound.parameters,
      self.largest_published_locations.get(inbound.publisher_request_id),
    ),
    resolved_range_filters: resolve_range_filters(
      inbound.parameters,
      publisher_request.properties,
    ),
    request_id: inbound.request_id,
    joining_location: if subscription_forward(inbound.parameters) {
      match self.largest_published_locations.get(inbound.publisher_request_id) {
        Some((group_id, object_id)) =>
          Some({ group: group_id, object: object_id, })
        None => None
      }
    } else {
      None
    },
  }
  self.emit_notice(
    PeerSubscriptionAccepted(
      request,
      TrackAlias(publisher_request.track_alias.unwrap()),
    ),
  )
  let actions : Array[SessionAction] = [SendChunk(stream, response)]
  if fill_parameter_list(inbound.parameters) is Some(fill) {
    let filter = fill_location_filter(fill, inbound.parameters)
    match
      resolve_fill_range(
        filter,
        self.largest_published_locations.get(inbound.publisher_request_id),
      ) {
      Some((start, end)) => {
        self.register_fill_fetch(
          inbound.request_id,
          inbound.request_id,
          publisher_request.track,
          start,
          end,
          false,
          fill,
        )
        self.published_subscriptions[stream].opened_stream_count = self.published_subscriptions[stream].opened_stream_count +
          1UL
        actions.push(
          OpenStream(Unidirectional, FetchData(RequestId(inbound.request_id))),
        )
      }
      None => ()
    }
  }
  Ok(self.finish_actions(actions))
}

///|
/// Reject a peer SUBSCRIBE with REQUEST_ERROR.
pub fn ClientSession::reject_subscription(
  self : ClientSession,
  request : InboundRequest,
  error : @protocol.RequestErrorMessage,
) -> Result[Array[SessionAction], ClientSessionError] {
  let stream = request.stream.to_int64()
  let request_id = request.request_id.to_uint64()
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let route_id = match self.request_stream_routes.get(stream) {
    Some(InboundSubscription(request_id)) => request_id
    _ => return Err(UnknownStream)
  }
  if route_id != request_id {
    return Err(UnknownRequest)
  }
  let inbound = self.inbound_subscriptions.get(stream).unwrap()
  if !inbound.state.is_pending() {
    return Err(UnexpectedMessage)
  }
  let response = match @protocol.encode_request_error(error) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  inbound.state = Terminal
  let fill_actions = self.remove_fill_fetches(inbound.request_id, error.code)
  self.note_request_local_fin(stream)
  self.finish_idle_namespace_publisher(inbound.publisher_request_id)
  self.emit_notice(PeerSubscriptionRejected(request))
  Ok(self.finish_actions(fill_actions + [SendFin(stream, response)]))
}

///|
fn ClientSession::end_inbound_subscription(
  self : ClientSession,
  stream : Int64,
  event : @lifecycle.RequestLifetimeEvent,
) -> Array[SessionAction] {
  self.request_goaway_deadlines.remove(stream)
  guard self.request_stream_routes.get(stream) is Some(InboundSubscription(_)) else {
    return []
  }
  let inbound = self.inbound_subscriptions.get(stream).unwrap()
  if inbound.state.is_terminal() &&
    !self.has_pending_publish_done(stream) &&
    !inbound.lifetime.cancelled {
    return []
  }
  let update = inbound.lifetime.transition(event, true)
  inbound.lifetime = update.state
  let effects = update.actions
  if !effects.abort_send && !effects.stop_receiving && !effects.notify_end {
    return []
  }
  let error_code = inbound.lifetime.cancel_error_code.unwrap()
  inbound.state = Terminal
  self.inbound_buffers.remove(stream)
  let actions : Array[SessionAction] = self.remove_fill_fetches(
    inbound.request_id,
    error_code,
  )
  if effects.abort_send {
    actions.push(AbortSend(stream, error_code))
  }
  if effects.stop_receiving {
    actions.push(StopReceiving(stream, error_code))
  }
  actions.append(self.cancel_outgoing_object_streams(stream, error_code))
  if effects.notify_end {
    let track = self.requests.get(inbound.publisher_request_id).unwrap().track
    self.emit_notice(
      PeerSubscriptionEnded(
        InboundRequest::new(RequestId(inbound.request_id), StreamId(stream)),
        track,
      ),
    )
  }
  self.finish_idle_namespace_publisher(inbound.publisher_request_id)
  actions
}

///|
fn ClientSession::finish_idle_namespace_publisher(
  self : ClientSession,
  request_id : UInt64,
) -> Unit {
  guard self.requests.get(request_id) is Some(request) &&
    request.namespace_publisher else {
    return
  }
  for (_, inbound) in self.inbound_subscriptions {
    if inbound.publisher_request_id == request_id &&
      !inbound.state.is_terminal() {
      return
    }
  }
  request.mark_terminal()
}
