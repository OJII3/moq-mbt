///|
priv struct ClientFetch {
  request_id : RequestId
  track : @protocol.TrackName
  mut start : @protocol.FetchLocation
  mut end : @protocol.FetchLocation
  locally_initiated : Bool
  mut fill : Bool
  mut fill_owner : RequestId?
  core : RequestCore
  mut parameters : Array[@protocol.MessageParameter]
  mut end_location : @protocol.FetchLocation?
  mut end_of_track : Bool
  mut data_stream : StreamId?
  mut data_finished : Bool
  mut terminal_notified : Bool
  mut pending_update_id : RequestId?
  mut pending_update_parameters : Array[@protocol.MessageParameter]
  mut pending_peer_updates : Array[PendingFetchUpdate]
  mut resolved_range_filters : ResolvedRangeFilters?
  mut last_object : (UInt64, UInt64)?
}

///|
priv struct PendingFetchUpdate {
  request_id : RequestId
  parameters : Array[@protocol.MessageParameter]
}

///|
priv enum FetchDataDisposition {
  KeepFetchData
  StopFetchData(UInt64)
  AbortFetchData(UInt64)
  RemoveFetchData
}

///|
fn new_client_fetch(
  request_id : RequestId,
  track : @protocol.TrackName,
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
  locally_initiated : Bool,
  stream : StreamId?,
  parameters : Array[@protocol.MessageParameter],
  counter : BufferCounter,
) -> ClientFetch {
  {
    request_id,
    track,
    start,
    end,
    locally_initiated,
    fill: false,
    fill_owner: None,
    core: RequestCore::new(counter, stream),
    parameters,
    end_location: None,
    end_of_track: false,
    data_stream: None,
    data_finished: false,
    terminal_notified: false,
    pending_update_id: None,
    pending_update_parameters: [],
    pending_peer_updates: [],
    resolved_range_filters: None,
    last_object: None,
  }
}

///|
fn Session::terminate_fetch(
  self : Session,
  fetch : ClientFetch,
  actions : Array[SessionAction],
  notification : SessionNotice?,
  data_disposition : FetchDataDisposition,
) -> Array[SessionAction] {
  fetch.core.state = Terminal
  match fetch.pending_update_id {
    Some(update_id) => {
      self.release_peer_update_id(update_id)
      fetch.pending_update_id = None
      fetch.pending_update_parameters = []
    }
    None => ()
  }
  for pending in fetch.pending_peer_updates {
    self.release_peer_update_id(pending.request_id)
  }
  fetch.pending_peer_updates = []
  let should_notify = !fetch.terminal_notified
  fetch.terminal_notified = true
  match fetch.data_stream {
    Some(stream) =>
      match data_disposition {
        KeepFetchData => ()
        StopFetchData(code) => {
          actions.push(StopReceiving(stream, code))
          self.clear_fetch_data_stream(fetch, stream, true)
        }
        AbortFetchData(code) => {
          actions.push(AbortSend(stream, code))
          self.clear_fetch_data_stream(fetch, stream, false)
        }
        RemoveFetchData => self.clear_fetch_data_stream(fetch, stream, false)
      }
    None => ()
  }
  if !fetch.core.lifetime.cancelled {
    match fetch.core.stream {
      Some(stream) if !fetch.core.lifetime.local_send_closed =>
        actions.append(self.request_local_fin_actions(stream))
      _ => ()
    }
  }
  match notification {
    Some(notice) if should_notify => self.emit_notice(notice)
    Some(_) | None => ()
  }
  if fetch.fill && fetch.locally_initiated {
    actions.append(self.complete_fill_owner_publish_done(fetch.drain_owner()))
  }
  match fetch.core.stream {
    Some(stream) => self.refresh_request_stream_route(stream)
    None => ()
  }
  match fetch.core.stream {
    Some(stream) => self.release_outbound_auth_tokens_on_stream(stream)
    None => ()
  }
  actions
}

///|
fn fetch_location(group : UInt64, object : UInt64) -> @protocol.FetchLocation {
  { group, object, }
}

///|
fn location_filter_from_fetch_range(
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
) -> Result[@protocol.LocationFilter, SessionError] {
  if @primitives.fetch_range_invalid(start, end) {
    return Err(InvalidFetchRange)
  }
  if end.object == 0UL {
    if end.group == start.group {
      Ok(
        AbsoluteRange(
          start.group,
          start.object,
          end.group,
          0xffffffffffffffffUL,
        ),
      )
    } else {
      Ok(AbsoluteGroupRange(start.group, start.object, end.group))
    }
  } else {
    Ok(
      AbsoluteRange(
        start.group,
        start.object,
        end.group,
        @primitives.previous_object(end.object),
      ),
    )
  }
}

///|
fn exclusive_end_from_inclusive(
  location : @protocol.FetchLocation,
) -> @protocol.FetchLocation {
  @primitives.exclusive_end_point(location)
}

///|
fn fetch_range_from_location_filter(
  filter : @protocol.LocationFilter,
  largest : (UInt64, UInt64)?,
) -> (@protocol.FetchLocation, @protocol.FetchLocation)? {
  let open_end = fetch_location(0xffffffffffffffffUL, 0UL)
  let exclusive_end = fn(group : UInt64, object : UInt64) {
    @primitives.exclusive_end_point({ group, object, })
  }
  match filter {
    Unfiltered => Some((fetch_location(0UL, 0UL), open_end))
    RelativeStart(groups_back) =>
      match largest {
        Some((largest_group, largest_object)) =>
          Some(
            (
              fetch_location(
                @primitives.relative_start_group(largest_group, groups_back),
                0UL,
              ),
              exclusive_end(largest_group, largest_object),
            ),
          )
        None => None
      }
    NextObject =>
      match largest {
        Some((largest_group, largest_object)) => {
          let start = @primitives.next_object_start(
            Some({ group: largest_group, object: largest_object, }),
          )
          if start.impossible {
            None
          } else {
            Some(
              (
                fetch_location(start.group, start.object),
                exclusive_end(largest_group, largest_object),
              ),
            )
          }
        }
        None => None
      }
    AbsoluteStart(group, object) =>
      Some((fetch_location(group, object), open_end))
    AbsoluteGroupRange(group, object, end_group) =>
      Some((fetch_location(group, object), fetch_location(end_group, 0UL)))
    AbsoluteRange(group, object, end_group, end_object) =>
      Some(
        (
          fetch_location(group, object),
          @primitives.exclusive_end_point({
            group: end_group,
            object: end_object,
          }),
        ),
      )
    @protocol.LocationFilter::.. => None
  }
}

///|
fn fetch_location_filter(
  parameters : Array[@protocol.MessageParameter],
) -> @protocol.LocationFilter {
  for parameter in parameters {
    if parameter is LocationFilter(filter) {
      return filter
    }
  }
  Unfiltered
}

///|
fn with_fetch_range(
  parameters : Array[@protocol.MessageParameter],
  filter : @protocol.LocationFilter,
) -> Array[@protocol.MessageParameter] {
  let result : Array[@protocol.MessageParameter] = []
  let mut inserted = false
  for parameter in parameters {
    if parameter is LocationFilter(_) {
      if !inserted {
        result.push(LocationFilter(filter))
        inserted = true
      }
    } else if parameter.kind() > @protocol.LocationFilter(Unfiltered).kind() &&
      !inserted {
      result.push(LocationFilter(filter))
      inserted = true
      result.push(parameter)
    } else {
      result.push(parameter)
    }
  }
  if !inserted {
    result.push(LocationFilter(filter))
  }
  result
}

///|
fn ClientFetch::drain_owner(self : ClientFetch) -> RequestId {
  self.fill_owner.unwrap_or(self.request_id)
}

///|
fn Session::clear_fetch_data_stream(
  self : Session,
  fetch : ClientFetch,
  stream : StreamId,
  discard_inbound : Bool,
) -> Unit {
  if fetch.fill && fetch.locally_initiated && fetch.data_stream == Some(stream) {
    self.note_request_object_stream_closed(fetch.drain_owner())
  }
  self.release_inbound_fetch_stream(stream)
  self.requests.fetch.inbound_fetch_request_ids.remove(fetch.request_id)
  self.requests.fetch.outgoing_fetch_streams.remove(stream)
  if discard_inbound {
    self.router.set_stream_kind(stream, Discarded)
  } else {
    self.router.clear_stream_kind(stream)
  }
  if fetch.data_stream == Some(stream) {
    fetch.data_stream = None
  }
}

///|
priv struct InboundFetchDataStream {
  request_id : RequestId
  buffer : ByteQueue
  mut pending_frame_length : Int32?
  mut pending_header_validation_length : Int32?
  decoder : @protocol.FetchDataDecoder?
}

///|
priv struct OutgoingFetchDataStream {
  request_id : RequestId
  encoder : @protocol.FetchDataEncoder
  mut finishing : Bool
  mut pending_send_count : UInt64
}

///|
/// Return the `[start, end)` bounds of a peer-initiated fill fetch. The end
/// location is exclusive, matching `send_fetch_object` range checks.
/// `request_id` is the fill fetch Request ID: the initial SUBSCRIBE Request ID
/// or the REQUEST_UPDATE Request ID that opened it.
pub fn Session::fill_fetch_bounds(
  self : Session,
  request_id : RequestId,
) -> (@protocol.FetchLocation, @protocol.FetchLocation)? {
  match self.requests.fetch_record(request_id) {
    Some(fetch) if fetch.fill && !fetch.locally_initiated =>
      Some((fetch.start, fetch.end_location.unwrap_or(fetch.end)))
    _ => None
  }
}

///|
#warnings("-missing_doc")
/// @effects-api
fn Session::fetch_track(
  self : Session,
  track : @protocol.TrackName,
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
  parameters : Array[@protocol.MessageParameter],
) -> Result[(RequestId, Array[SessionAction]), SessionError] {
  match self.ensure_new_request_allowed() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if track.is_reserved_namespace() {
    return Err(ReservedNamespace)
  }
  if !self.lifecycle.handshake_complete() {
    return Err(HandshakeNotComplete)
  }
  if @primitives.fetch_range_invalid(start, end) {
    return Err(InvalidFetchRange)
  }
  let filter = match location_filter_from_fetch_range(start, end) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  let parameters = with_fetch_range(parameters, filter)
  if range_filters_invalid(parameters, self.peer_max_filter_ranges) {
    return Err(InvalidFilter)
  }
  match self.validate_outbound_parameters(parameters) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match
    @protocol.encode_fetch({
      request_id: @lifecycle.peek_request_id(self.next_request_id),
      track,
      parameters,
    }) {
    Ok(_) => ()
    Err(error) => return Err(Encoding(error))
  }
  let request_id = self.allocate_request_id()
  self.requests.fetch.fetches[request_id] = new_client_fetch(
    request_id,
    track,
    start,
    end,
    true,
    None,
    parameters,
    self.buffer_counter,
  )
  Ok(
    (
      request_id,
      self.finish_actions([OpenStream(Bidirectional, Request(request_id))]),
    ),
  )
}

///|
/// @effects-api
fn Session::accept_fetch(
  self : Session,
  request : InboundRequest,
  response : @protocol.FetchOkMessage,
) -> Result[Array[SessionAction], SessionError] {
  let request_id = request.request_id
  let token_stream = request.stream
  let fetch = match self.requests.fetch_record(request_id) {
    Some(value) if !value.locally_initiated && value.core.state.is_pending() =>
      value
    _ => return Err(UnknownRequest)
  }
  if fetch.core.stream != Some(token_stream) {
    return Err(UnknownStream)
  }
  let effective_end = exclusive_end_from_inclusive(response.end_location)
  if response.end_location.group < fetch.start.group ||
    (
      response.end_location.group == fetch.start.group &&
      response.end_location.object < fetch.start.object
    ) ||
    !fetch_location_not_after(effective_end, fetch.end) {
    return Err(InvalidFetchRange)
  }
  let bytes = match @protocol.encode_fetch_ok(response) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  fetch.core.state = Accepted
  fetch.end_location = Some(effective_end)
  fetch.end_of_track = response.end_of_track == 1
  let track_properties = match self.find_publisher(fetch.track) {
    Some(publisher_id) =>
      match self.requests.track_request(publisher_id) {
        Some(request) => request.properties
        None => b""
      }
    None => b""
  }
  fetch.resolved_range_filters = resolve_range_filters(
    fetch.parameters,
    track_properties,
  )
  let stream = token_stream
  self.emit_notice(Fetch(PeerFetchAcceptedNotice(request)))
  Ok(
    self.finish_actions([
      SendChunk(stream, bytes),
      OpenStream(Unidirectional, FetchData(request_id)),
    ]),
  )
}

///|
/// Reject a peer FETCH before sending data.
/// @effects-api
fn Session::reject_fetch(
  self : Session,
  request : InboundRequest,
  error : @protocol.RequestErrorMessage,
) -> Result[Array[SessionAction], SessionError] {
  let request_id = request.request_id
  let token_stream = request.stream
  let fetch = match self.requests.fetch_record(request_id) {
    Some(value) if !value.locally_initiated && value.core.state.is_pending() =>
      value
    _ => return Err(UnknownRequest)
  }
  if fetch.core.stream != Some(token_stream) {
    return Err(UnknownStream)
  }
  let bytes = match @protocol.encode_request_error(error) {
    Ok(value) => value
    Err(codec_error) => return Err(Encoding(codec_error))
  }
  ignore(
    self.advance_request_stream_route_lifetime(token_stream, LocalFin, true),
  )
  Ok(
    self.finish_actions(
      [SendFin(token_stream, bytes)] +
      self.terminate_fetch(
        fetch,
        [],
        Some(Fetch(PeerFetchRejectedNotice(request, error))),
        RemoveFetchData,
      ),
    ),
  )
}

///|
/// @effects-api
fn Session::send_fetch_object(
  self : Session,
  request_id : RequestId,
  object : @protocol.FetchObject,
) -> Result[Array[SessionAction], SessionError] {
  let fetch = match self.requests.fetch_record(request_id) {
    Some(value) if !value.locally_initiated && value.core.state.is_accepted() =>
      value
    _ => return Err(UnknownRequest)
  }
  if !fetch_object_in_range(fetch, object) {
    return Err(InvalidFetchRange)
  }
  match fetch.resolved_range_filters {
    Some(filters) =>
      if !filters.allows_object(
          object.subgroup_id,
          object.object_id,
          Some(object.publisher_priority),
          object.properties,
        ) {
        return Ok([])
      }
    None => ()
  }
  guard fetch.data_stream is Some(stream) else { return Err(UnknownStream) }
  let outgoing = match self.requests.outgoing_fetch_stream(stream) {
    Some(value) if !value.finishing => value
    Some(_) => return Err(UnknownStream)
    None => return Err(UnknownStream)
  }
  let encoder = outgoing.encoder
  let bytes = match encoder.encode(FetchDataObject(object)) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  outgoing.pending_send_count += 1UL
  Ok(self.finish_actions([SendChunk(stream, bytes)]))
}

///|
/// @effects-api
fn Session::send_fetch_range_end(
  self : Session,
  request_id : RequestId,
  range_end : @protocol.FetchRangeEnd,
) -> Result[Array[SessionAction], SessionError] {
  let fetch = match self.requests.fetch_record(request_id) {
    Some(value) if !value.locally_initiated && value.core.state.is_accepted() =>
      value
    _ => return Err(UnknownRequest)
  }
  let location = @protocol.FetchLocation::{
    group: range_end.group_id,
    object: range_end.object_id,
  }
  if !fetch_location_in_range(fetch, location) {
    return Err(InvalidFetchRange)
  }
  guard fetch.data_stream is Some(stream) else { return Err(UnknownStream) }
  let outgoing = match self.requests.outgoing_fetch_stream(stream) {
    Some(value) => value
    None => return Err(UnknownStream)
  }
  if outgoing.finishing {
    return Err(UnknownStream)
  }
  let encoder = outgoing.encoder
  let bytes = match encoder.encode(FetchDataRangeEnd(range_end)) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  outgoing.pending_send_count += 1UL
  Ok(self.finish_actions([SendChunk(stream, bytes)]))
}

///|
/// @effects-api
fn Session::finish_fetch(
  self : Session,
  request_id : RequestId,
) -> Result[Array[SessionAction], SessionError] {
  let fetch = match self.requests.fetch_record(request_id) {
    Some(value) if !value.locally_initiated && value.core.state.is_accepted() =>
      value
    _ => return Err(UnknownRequest)
  }
  guard fetch.data_stream is Some(stream) else { return Err(UnknownStream) }
  match self.requests.outgoing_fetch_stream(stream) {
    Some(outgoing) if !outgoing.finishing => {
      outgoing.finishing = true
      outgoing.pending_send_count += 1UL
    }
    _ => return Ok([])
  }
  Ok(self.finish_actions([SendFin(stream, b"")]))
}

///|
/// @effects-api
fn Session::cancel_fetch(
  self : Session,
  request_id : RequestId,
) -> Result[Array[SessionAction], SessionError] {
  self.cancel_fetch_with_code(request_id, 1UL)
}

///|
/// Cancels a locally initiated FETCH using the given stream reset code.
fn Session::cancel_fetch_with_code(
  self : Session,
  request_id : RequestId,
  code : UInt64,
) -> Result[Array[SessionAction], SessionError] {
  let fetch = match self.requests.fetch_record(request_id) {
    Some(value) if value.locally_initiated => value
    _ => return Err(UnknownRequest)
  }
  if fetch.core.state.is_terminal() || fetch.core.lifetime.cancelled {
    return Ok([])
  }
  let update = fetch.core.lifetime.transition(
    Cancel(code),
    fetch.core.stream is Some(_),
  )
  fetch.core.lifetime = update.state
  let effects = update.actions
  let actions : Array[SessionAction] = []
  match fetch.core.stream {
    Some(stream) => {
      if effects.abort_send {
        actions.push(AbortSend(stream, code))
      }
      if effects.stop_receiving {
        actions.push(StopReceiving(stream, code))
      }
    }
    None => ()
  }
  Ok(
    self.finish_actions(
      self.terminate_fetch(
        fetch,
        actions,
        Some(Fetch(LocalFetchCancelledNotice(request_id, code))),
        StopFetchData(code),
      ),
    ),
  )
}

///|
/// Abort an accepted peer-initiated FETCH or fill fetch with `error_code`.
/// A fill fetch resets its FETCH data stream and leaves its subscription
/// alive; a standalone peer FETCH also ends its request stream without FIN.
/// @effects-api
fn Session::abort_fetch(
  self : Session,
  request_id : RequestId,
  error_code : UInt64,
) -> Result[Array[SessionAction], SessionError] {
  let fetch = match self.requests.fetch_record(request_id) {
    Some(value) if !value.locally_initiated && value.core.state.is_accepted() =>
      value
    _ => return Err(UnknownRequest)
  }
  match fetch.data_stream {
    Some(stream) =>
      match self.requests.outgoing_fetch_stream(stream) {
        Some(outgoing) if outgoing.finishing => return Ok([])
        _ => ()
      }
    None => ()
  }
  if fetch.fill {
    fetch.core.lifetime = fetch.core.lifetime.advance(Cancel(error_code), false)
    return Ok(
      self.finish_actions(
        self.terminate_fetch(fetch, [], None, AbortFetchData(error_code)),
      ),
    )
  }
  let actions = match fetch.core.stream {
    Some(stream) => self.end_request_stream(stream, Cancel(error_code))
    None => []
  }
  if !fetch.core.state.is_terminal() {
    fetch.core.lifetime = fetch.core.lifetime.advance(Cancel(error_code), false)
    actions.append(
      self.terminate_fetch(fetch, [], None, AbortFetchData(error_code)),
    )
  }
  Ok(self.finish_actions(actions))
}

///|
/// @effects-api
fn Session::update_fetch(
  self : Session,
  request_id : RequestId,
  parameters : Array[@protocol.MessageParameter],
) -> Result[(RequestId, Array[SessionAction]), SessionError] {
  match self.ensure_new_request_allowed() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let fetch = match self.requests.fetch_record(request_id) {
    Some(value) if value.locally_initiated && value.core.state.is_accepted() =>
      value
    _ => return Err(UnknownRequest)
  }
  let stream = match fetch.core.stream {
    Some(stream) => stream
    None => return Err(UnknownRequest)
  }
  if fetch.pending_update_id is Some(_) {
    return Err(RequestUpdatePending)
  }
  let prepared = match self.prepare_outbound_parameters(stream, parameters) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  let update_id = RequestId(@lifecycle.peek_request_id(self.next_request_id))
  let encoded = match
    @protocol.encode_request_update(
      { request_id: update_id.to_uint64(), parameters: prepared.parameters, },
      FetchRequestStream,
    ) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  self.commit_outbound_parameters(prepared)
  fetch.pending_update_id = Some(update_id)
  fetch.pending_update_parameters = prepared.parameters
  ignore(self.allocate_request_id())
  Ok((update_id, self.finish_actions([SendChunk(stream, encoded)])))
}

///|
fn Session::complete_inbound_fetch_if_ready(
  self : Session,
  fetch : ClientFetch,
) -> Array[SessionAction] {
  if fetch.core.state.is_accepted() &&
    fetch.data_finished &&
    !fetch.terminal_notified {
    return self.terminate_fetch(
      fetch,
      [],
      Some(Fetch(LocalFetchFinishedNotice(fetch.request_id))),
      KeepFetchData,
    )
  }
  []
}

///|
fn Session::start_inbound_fetch_data(
  self : Session,
  stream : StreamId,
  request_id : RequestId,
) -> Result[Array[SessionAction], SessionError] {
  let fetch = match self.requests.fetch_record(request_id) {
    Some(value) if value.locally_initiated => value
    Some(_) => return Err(UnknownRequest)
    None =>
      if self.restore_fill_fetch(request_id) {
        match self.requests.fetch_record(request_id) {
          Some(value) if value.locally_initiated => value
          _ => return Err(UnknownRequest)
        }
      } else {
        match self.find_evicted_fetch(request_id) {
          Some(_) => {
            self.router.set_stream_kind(stream, Discarded)
            return Ok([])
          }
          None => return Err(UnknownRequest)
        }
      }
  }
  if fetch.core.lifetime.cancelled || fetch.core.state.is_terminal() {
    self.router.set_stream_kind(stream, Discarded)
    return Ok([])
  }
  if fetch.fill {
    let request = match self.requests.track_request(fetch.drain_owner()) {
      Some(request) => request
      None => {
        self.router.set_stream_kind(stream, Discarded)
        return Ok([])
      }
    }
    let active = !request.core.lifetime.cancelled &&
      (!request.is_terminal() || request.object_drain.has_pending_done())
    if !active {
      self.router.set_stream_kind(stream, Discarded)
      return Ok([])
    }
    if !request.object_drain.can_observe_stream() {
      self.router.set_stream_kind(stream, Discarded)
      return Ok([
        StopReceiving(stream, @protocol.session_error_protocol_violation),
      ])
    }
  }
  if fetch.data_finished ||
    self.requests.inbound_fetch_request_stream(request_id) is Some(_) ||
    fetch.data_stream is Some(_) {
    return Err(DuplicateRequestId)
  }
  fetch.data_stream = Some(stream)
  if fetch.fill && fetch.locally_initiated {
    self.note_request_object_stream_opened(fetch.drain_owner())
  }
  let decoder = @protocol.FetchDataDecoder::new(self.fetch_group_order(fetch))
  self.requests.fetch.inbound_fetch_request_ids[request_id] = stream
  self.requests.fetch.inbound_fetch_streams[stream] = {
    request_id,
    buffer: ByteQueue::tracked(self.buffer_counter),
    pending_frame_length: None,
    pending_header_validation_length: None,
    decoder: Some(decoder),
  }
  Ok([])
}

///|
fn Session::start_outbound_fetch_data(
  self : Session,
  stream : StreamId,
  request_id : RequestId,
) -> Result[Array[SessionAction], SessionError] {
  let fetch = match self.requests.fetch_record(request_id) {
    Some(value) if !value.locally_initiated && value.core.state.is_accepted() =>
      value
    Some(value) if value.core.state.is_terminal() ||
      value.core.lifetime.cancelled => {
      let error_code = value.core.lifetime.cancel_error_code.unwrap_or(1UL)
      return Ok([
        if value.locally_initiated {
          StopReceiving(stream, error_code)
        } else {
          AbortSend(stream, error_code)
        },
      ])
    }
    Some(_) => return Err(UnexpectedStream)
    None =>
      match self.find_evicted_fetch(request_id) {
        Some(tombstone) =>
          return Ok([
            if tombstone.locally_initiated {
              StopReceiving(stream, tombstone.error_code)
            } else {
              AbortSend(stream, tombstone.error_code)
            },
          ])
        None => return Err(UnexpectedStream)
      }
  }
  if fetch.data_stream is Some(_) ||
    self.requests.outgoing_fetch_stream(stream) is Some(_) {
    return Err(DuplicateStream)
  }
  fetch.data_stream = Some(stream)
  self.requests.fetch.outgoing_fetch_streams[stream] = {
    request_id,
    encoder: @protocol.FetchDataEncoder::new(self.fetch_group_order(fetch)),
    finishing: false,
    pending_send_count: 1UL,
  }
  Ok([
    SendChunk(
      stream,
      @protocol.encode_fetch_header({ request_id: request_id.to_uint64(), }),
    ),
  ])
}

///|
fn Session::finish_inbound_fetch_data(
  self : Session,
  stream : StreamId,
) -> Result[Array[SessionAction], SessionError] {
  guard self.requests.inbound_fetch_stream(stream) is Some(inbound) else {
    return Err(UnknownStream)
  }
  let fetch = match self.requests.fetch_record(inbound.request_id) {
    Some(value) => value
    None => {
      self.release_inbound_fetch_stream(stream)
      self.requests.fetch.inbound_fetch_request_ids.remove(inbound.request_id)
      return Ok([])
    }
  }
  if fetch.core.lifetime.cancelled || fetch.core.state.is_terminal() {
    self.clear_fetch_data_stream(fetch, stream, false)
    return Ok([])
  }
  if !inbound.buffer.is_empty() || inbound.decoder is None {
    self.clear_fetch_data_stream(fetch, stream, false)
    return Err(Track(IncompleteObjectStream))
  }
  fetch.data_finished = true
  if fetch.end_of_track {
    match fetch.last_object {
      Some((group_id, object_id)) =>
        self.record_fetch_track_final(fetch.track, group_id, object_id)
      None => ()
    }
  }
  self.clear_fetch_data_stream(fetch, stream, false)
  Ok(self.complete_inbound_fetch_if_ready(fetch))
}

///|
fn Session::reset_inbound_fetch_data(
  self : Session,
  stream : StreamId,
  error_code : UInt64,
) -> Result[Array[SessionAction], SessionError] {
  guard self.requests.inbound_fetch_stream(stream) is Some(inbound) else {
    return Err(UnknownStream)
  }
  let fetch = match self.requests.fetch_record(inbound.request_id) {
    Some(value) => value
    None => {
      self.release_inbound_fetch_stream(stream)
      self.requests.fetch.inbound_fetch_request_ids.remove(inbound.request_id)
      return Ok([])
    }
  }
  Ok(
    self.terminate_fetch(
      fetch,
      [],
      Some(Fetch(LocalFetchResetNotice(inbound.request_id, stream, error_code))),
      RemoveFetchData,
    ),
  )
}

///|
fn Session::receive_fetch_data(
  self : Session,
  stream : StreamId,
  bytes : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  guard self.requests.inbound_fetch_stream(stream) is Some(data) else {
    return Err(UnknownStream)
  }
  let fetch = match self.requests.fetch_record(data.request_id) {
    Some(value) => value
    None => {
      self.release_inbound_fetch_stream(stream)
      self.requests.fetch.inbound_fetch_request_ids.remove(data.request_id)
      return Ok([])
    }
  }
  if fetch.core.lifetime.cancelled || fetch.core.state.is_terminal() {
    return Ok([])
  }
  if buffer_limit_exceeded(
      data.buffer.length(),
      bytes.length(),
      self.config.fetch_data_buffer_limit,
    ) {
    return Err(BufferLimitExceeded)
  }
  match self.ensure_session_buffer_budget(bytes.length()) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  data.buffer.append(bytes)
  self.process_inbound_fetch_data(data, fetch)
}

///|
fn Session::receive_fetch_data_buffer(
  self : Session,
  stream : StreamId,
  incoming : ByteQueue,
) -> Result[Array[SessionAction], SessionError] {
  guard self.requests.inbound_fetch_stream(stream) is Some(data) else {
    return Err(UnknownStream)
  }
  let fetch = match self.requests.fetch_record(data.request_id) {
    Some(value) => value
    None => {
      incoming.clear()
      self.release_inbound_fetch_stream(stream)
      self.requests.fetch.inbound_fetch_request_ids.remove(data.request_id)
      return Ok([])
    }
  }
  if fetch.core.lifetime.cancelled || fetch.core.state.is_terminal() {
    incoming.clear()
    return Ok([])
  }
  if buffer_limit_exceeded(
      data.buffer.length(),
      incoming.length(),
      self.config.fetch_data_buffer_limit,
    ) {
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
  data.buffer.append_queue(incoming)
  self.process_inbound_fetch_data(data, fetch)
}

///|
fn Session::process_inbound_fetch_data(
  self : Session,
  data : InboundFetchDataStream,
  fetch : ClientFetch,
) -> Result[Array[SessionAction], SessionError] {
  let actions : Array[SessionAction] = []
  while true {
    if data.buffer.is_empty() {
      return Ok(actions)
    }
    let decoder = match data.decoder {
      Some(decoder) => decoder
      None => return Ok(actions)
    }
    let (frame_length, frame_header_validation_length) : (Int32, Int32) = match
      data.pending_frame_length {
      Some(length) => {
        if data.buffer.length() < length {
          return Ok(actions)
        }
        (length, data.pending_header_validation_length.unwrap_or(length))
      }
      None =>
        match scan_fetch_data_frame(data.buffer) {
          FrameScanReady(scan) =>
            if data.buffer.length() >= scan.total_length {
              (scan.total_length, scan.header_validation_length)
            } else {
              match
                decoder.decode_next_view(
                  data.buffer.peek_prefix_view(scan.header_validation_length),
                ) {
                Invalid(error) =>
                  match
                    self.fetch_object_properties_decode_malformed(fetch, error) {
                    Some(more) => {
                      actions.append(more)
                      return Ok(actions)
                    }
                    None => return Err(Decode(error))
                  }
                Complete(_, _) =>
                  return Err(
                    Decode(
                      @protocol.DecodeError::new(
                        MalformedControlMessage,
                        FetchDataFrameField,
                        0,
                      ),
                    ),
                  )
                Incomplete(_) => {
                  data.pending_frame_length = Some(scan.total_length)
                  data.pending_header_validation_length = Some(
                    scan.header_validation_length,
                  )
                  return Ok(actions)
                }
              }
            }
          FrameScanIncomplete(validation_length) => {
            if validation_length > 0 {
              match
                decoder.decode_next_view(
                  data.buffer.peek_prefix_view(validation_length),
                ) {
                Invalid(error) =>
                  match
                    self.fetch_object_properties_decode_malformed(fetch, error) {
                    Some(more) => {
                      actions.append(more)
                      return Ok(actions)
                    }
                    None => return Err(Decode(error))
                  }
                Complete(_, _) =>
                  return Err(
                    Decode(
                      @protocol.DecodeError::new(
                        MalformedControlMessage,
                        FetchDataFrameField,
                        0,
                      ),
                    ),
                  )
                Incomplete(_) => ()
              }
            }
            return Ok(actions)
          }
          FrameScanInvalid(error) =>
            match self.fetch_object_properties_decode_malformed(fetch, error) {
              Some(more) => {
                actions.append(more)
                return Ok(actions)
              }
              None => return Err(Decode(error))
            }
        }
    }
    let decoded = match data.buffer.peek_contiguous_view(0, frame_length) {
      Some(view) => decoder.decode_next_view(view)
      None =>
        if frame_header_validation_length < frame_length {
          let header_view = data.buffer.peek_prefix_view(
            frame_header_validation_length,
          )
          let payload = data.buffer.peek_range(
            frame_header_validation_length,
            frame_length - frame_header_validation_length,
          )
          decoder.decode_next_with_payload(header_view, payload)
        } else {
          decoder.decode_next_view(data.buffer.peek_prefix_view(frame_length))
        }
    }
    match decoded {
      Incomplete(_) => return Ok(actions)
      Invalid(error) =>
        match self.fetch_object_properties_decode_malformed(fetch, error) {
          Some(more) => {
            actions.append(more)
            return Ok(actions)
          }
          None => return Err(Decode(error))
        }
      Complete(frame, consumed) => {
        data.buffer.consume(consumed)
        data.pending_frame_length = None
        data.pending_header_validation_length = None
        match frame {
          FetchDataObject(object) => {
            if !fetch_object_in_range(fetch, object) {
              return Err(InvalidFetchRange)
            }
            let delivery_mode = if object.datagram_forwarding {
              object_delivery_mode_datagram()
            } else {
              object_delivery_mode_subgroup()
            }
            match
              self.validate_received_object(
                fetch.track,
                object.group_id,
                object.object_id,
                object.subgroup_id,
                object.publisher_priority,
                normal_object_status(),
                object.properties,
                object.payload,
                delivery_mode,
              ) {
              Valid => {
                fetch.last_object = Some((object.group_id, object.object_id))
                self.emit_notice(
                  Fetch(FetchObjectReceivedNotice(data.request_id, object)),
                )
              }
              Malformed(reason) => {
                actions.append(
                  self.handle_malformed_track(
                    fetch.track,
                    reason,
                    Some(data.request_id),
                    true,
                  ),
                )
                return Ok(actions)
              }
              AlreadyMalformed => {
                actions.append(self.enforce_malformed_track(fetch.track))
                return Ok(actions)
              }
            }
          }
          FetchDataRangeEnd(range_end) => {
            let location = @protocol.FetchLocation::{
              group: range_end.group_id,
              object: range_end.object_id,
            }
            if !fetch_location_in_range(fetch, location) {
              return Err(InvalidFetchRange)
            }
            self.emit_notice(
              Fetch(FetchRangeEndedNotice(data.request_id, range_end)),
            )
          }
          @protocol.FetchDataFrame::.. => return Err(UnexpectedPeerMessage)
        }
      }
    }
  }
  return Ok(actions)
}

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
  @primitives.fetch_location_in_range(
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
  @primitives.fetch_location_not_after(end, requested_end)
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
  match
    self.ensure_clock_for_buffered_frames(stream, fetch.core.response_buffer) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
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
            fetch.parameters = merge_subscription_parameters(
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
  fetch.parameters = merge_subscription_parameters(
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

///|
/// Draft 22 §9.20.8: an explicit GROUP_ORDER on the FETCH wins, otherwise a
/// FETCH defaults to Ascending. A fill FETCH inherits its owning subscription's
/// effective order (which may come from DEFAULT_PUBLISHER_GROUP_ORDER).
fn Session::fetch_group_order(
  self : Session,
  fetch : ClientFetch,
) -> @protocol.FetchGroupOrder {
  match @protocol.effective_group_order(fetch.parameters, b"") {
    Err(_) => Ascending
    Ok(order) =>
      if order != Ascending || has_group_order_parameter(fetch.parameters) {
        order
      } else if fetch.fill {
        self.fill_owner_group_order(fetch.drain_owner()).unwrap_or(Ascending)
      } else {
        Ascending
      }
  }
}

///|
fn Session::fill_owner_group_order(
  self : Session,
  owner : RequestId,
) -> @protocol.FetchGroupOrder? {
  match self.requests.track_request(owner) {
    Some(request) => Some(request.group_order)
    None => {
      let mut result : @protocol.FetchGroupOrder? = None
      for (_, inbound) in self.requests.track_requests.inbound_subscriptions {
        if inbound.request_id == owner {
          result = Some(inbound.group_order)
        }
      }
      result
    }
  }
}

///|
fn has_group_order_parameter(
  parameters : Array[@protocol.MessageParameter],
) -> Bool {
  for parameter in parameters {
    if parameter is GroupOrder(_) {
      return true
    }
  }
  false
}

///|
fn fill_parameter_list(
  parameters : Array[@protocol.MessageParameter],
) -> Array[@protocol.MessageParameter]? {
  for parameter in parameters {
    if parameter is FillParameters(inner) {
      return Some(inner)
    }
  }
  None
}

///|
fn fill_location_filter(
  fill : Array[@protocol.MessageParameter],
  subscription : Array[@protocol.MessageParameter],
) -> @protocol.LocationFilter {
  for parameter in fill {
    if parameter is LocationFilter(filter) {
      return filter
    }
  }
  fetch_location_filter(subscription)
}

///|
fn resolve_fill_range(
  filter : @protocol.LocationFilter,
  largest : (UInt64, UInt64)?,
) -> (@protocol.FetchLocation, @protocol.FetchLocation)? {
  guard largest is Some((largest_group, largest_object)) else { return None }
  let largest_point = @primitives.FetchLocation::{
    group: largest_group,
    object: largest_object,
  }
  let window = match filter {
    Unfiltered =>
      @primitives.fill_range_from_inclusive_bounds(
        { group: 0UL, object: 0UL, },
        largest_point,
      )
    RelativeStart(groups_back) => {
      let group = @primitives.relative_start_group(largest_group, groups_back)
      @primitives.fill_range_from_inclusive_bounds(
        { group, object: 0UL, },
        largest_point,
      )
    }
    NextObject => None
    AbsoluteStart(group, object) =>
      @primitives.fill_range_from_inclusive_bounds(
        { group, object, },
        largest_point,
      )
    AbsoluteGroupRange(group, object, end_group) =>
      @primitives.fill_range_from_inclusive_bounds({ group, object, }, {
        group: end_group,
        object: 0xffffffffffffffffUL,
      })
    AbsoluteRange(group, object, end_group, end_object) =>
      @primitives.fill_range_from_inclusive_bounds({ group, object, }, {
        group: end_group,
        object: end_object,
      })
    @protocol.LocationFilter::.. => None
  }
  match window {
    Some(resolved) => Some((resolved.start, resolved.end))
    None => None
  }
}

///|
fn Session::register_fill_fetch(
  self : Session,
  subscription_request_id : RequestId,
  request_id : RequestId,
  track : @protocol.TrackName,
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
  locally_initiated : Bool,
  parameters : Array[@protocol.MessageParameter],
) -> Unit {
  let fetch = new_client_fetch(
    request_id,
    track,
    start,
    end,
    locally_initiated,
    None,
    parameters,
    self.buffer_counter,
  )
  fetch.core.state = Accepted
  fetch.fill = true
  fetch.fill_owner = Some(subscription_request_id)
  fetch.resolved_range_filters = resolve_range_filters(parameters, b"")
  self.requests.fetch.fetches[request_id] = fetch
}

///|
fn Session::update_local_fill_range(
  self : Session,
  request_id : RequestId,
  track : @protocol.TrackName,
  subscription_parameters : Array[@protocol.MessageParameter],
) -> Array[SessionAction] {
  let fill = match self.requests.fetch_record(request_id) {
    Some(value) if value.locally_initiated &&
      value.track == track &&
      value.core.state.is_accepted() => value
    _ => return []
  }
  let filter = fill_location_filter(fill.parameters, subscription_parameters)
  let largest = subscription_largest_location(subscription_parameters)
  if largest is None {
    if fill_filter_has_no_range(filter) {
      return self.remove_fill_fetches(request_id, 0UL)
    }
    return []
  }
  match resolve_fill_range(filter, largest) {
    Some((start, end)) => {
      if fill.data_stream is None {
        fill.start = start
        fill.end = end
      }
      []
    }
    None => self.remove_fill_fetches(request_id, 0UL)
  }
}

///|
/// A fill fetch range that cannot cover any Location without knowing the
/// Largest Object.
fn fill_filter_has_no_range(filter : @protocol.LocationFilter) -> Bool {
  match filter {
    NextObject => true
    AbsoluteRange(start_group, start_object, end_group, end_object) =>
      end_group < start_group ||
      (end_group == start_group && end_object < start_object)
    AbsoluteGroupRange(start_group, _, end_group) => end_group < start_group
    _ => false
  }
}

///|
/// Rebuilds a local subscription's initial fill fetch when a fill data stream
/// arrives for a subscription whose fill fetch was discarded before the peer
/// reported a Largest Object. Only the initial fill fetch (whose Request ID is
/// the subscription Request ID) is restored; fill fetches created by a
/// REQUEST_UPDATE carry the update's Request ID and are not restored after
/// eviction.
fn Session::restore_fill_fetch(self : Session, request_id : RequestId) -> Bool {
  let request = match self.requests.track_request(request_id) {
    Some(value) if value.kind == Subscribing &&
      value.locally_initiated &&
      value.is_accepted() &&
      value.track_alias is Some(_) => value
    _ => return false
  }
  let fill = match request.fill_parameters {
    Some(value) => value
    None => return false
  }
  let parameters = without_fill_parameters(
    merge_subscription_parameters(request.parameters, fill),
  )
  self.register_fill_fetch(
    request_id,
    request_id,
    request.track,
    fetch_location(0UL, 0UL),
    fetch_location(0xffffffffffffffffUL, 0UL),
    true,
    parameters,
  )
  let filter = fill_location_filter(parameters, request.parameters)
  match
    resolve_fill_range(
      filter,
      subscription_largest_location(request.parameters),
    ) {
    Some((start, end)) =>
      match self.requests.fetch_record(request_id) {
        Some(fetch) => {
          fetch.start = start
          fetch.end = end
        }
        None => ()
      }
    None => ()
  }
  true
}

///|
fn Session::complete_fill_owner_publish_done(
  self : Session,
  request_id : RequestId,
) -> Array[SessionAction] {
  guard self.requests.track_request(request_id) is Some(_) else { return [] }
  let (done, actions) = self.take_ready_publish_done(request_id)
  match done {
    Some(done) => self.emit_notice(Publish(PublishDoneNotice(request_id, done)))
    None => ()
  }
  actions
}

///|
/// Stop fill fetches that are still open for a subscription when its
/// PUBLISH_DONE is released. This runs only after the PUBLISH_DONE drain
/// completes or its timer expires, so in-flight fill Objects are delivered
/// before the stream is cancelled.
fn Session::stop_open_fill_fetches_on_publish_done(
  self : Session,
  subscription_request_id : RequestId,
) -> Array[SessionAction] {
  let actions : Array[SessionAction] = []
  for (_, fetch) in self.requests.fetch.fetches {
    if !fetch.fill ||
      fetch.fill_owner != Some(subscription_request_id) ||
      fetch.core.state.is_terminal() ||
      fetch.core.lifetime.cancelled {
      continue
    }
    match fetch.data_stream {
      Some(stream) => {
        if fetch.locally_initiated {
          actions.push(StopReceiving(stream, 0UL))
        } else {
          actions.push(AbortSend(stream, 0UL))
        }
        self.clear_fetch_data_stream(fetch, stream, fetch.locally_initiated)
        fetch.core.state = Terminal
        fetch.core.lifetime = fetch.core.lifetime.advance(Cancel(0UL), false)
      }
      None => ()
    }
  }
  actions
}

///|
fn Session::discard_unopened_fill_fetches(
  self : Session,
  subscription_request_id : RequestId,
) -> Unit {
  for (_, fetch) in self.requests.fetch.fetches {
    if fetch.fill &&
      fetch.fill_owner == Some(subscription_request_id) &&
      fetch.data_stream is None &&
      !fetch.core.state.is_terminal() {
      fetch.core.state = Terminal
      fetch.core.lifetime = fetch.core.lifetime.advance(Cancel(0UL), false)
    }
  }
}

///|
fn Session::stop_fill_fetch(
  self : Session,
  fetch : ClientFetch,
  error_code : UInt64,
) -> Array[SessionAction] {
  let actions : Array[SessionAction] = []
  match fetch.data_stream {
    Some(stream) => {
      if fetch.locally_initiated {
        actions.push(StopReceiving(stream, error_code))
      } else {
        actions.push(AbortSend(stream, error_code))
      }
      self.clear_fetch_data_stream(fetch, stream, fetch.locally_initiated)
    }
    None => ()
  }
  fetch.core.state = Terminal
  fetch.core.lifetime = fetch.core.lifetime.advance(Cancel(error_code), false)
  actions
}

///|
fn Session::remove_fill_fetches(
  self : Session,
  subscription_request_id : RequestId,
  error_code : UInt64,
) -> Array[SessionAction] {
  let actions : Array[SessionAction] = []
  for (_, fetch) in self.requests.fetch.fetches {
    if !fetch.fill || fetch.fill_owner != Some(subscription_request_id) {
      continue
    }
    actions.append(self.stop_fill_fetch(fetch, error_code))
  }
  actions
}

///|
/// Removes only the fill fetch opened by a specific subscription update, leaving
/// other fill fetches owned by the same subscription intact.
fn Session::remove_update_fill_fetch(
  self : Session,
  subscription_request_id : RequestId,
  request_id : RequestId,
  error_code : UInt64,
) -> Array[SessionAction] {
  match self.requests.fetch.fetches.get(request_id) {
    Some(fetch) if fetch.fill &&
      fetch.fill_owner == Some(subscription_request_id) =>
      self.stop_fill_fetch(fetch, error_code)
    _ => []
  }
}

///|
/// Applies a successful REQUEST_UPDATE response to the fill fetch registered
/// when the update was sent. A fill stream opened before REQUEST_OK is
/// validated against the provisional range, so its range is left unchanged.
/// Otherwise the range is resolved from the response or the existing joining
/// location; if it cannot be resolved, only that update's fill fetch is
/// removed.
fn Session::apply_update_fill_range(
  self : Session,
  subscription_request_id : RequestId,
  request_id : RequestId,
  track : @protocol.TrackName,
  fill : Array[@protocol.MessageParameter],
  subscription_parameters : Array[@protocol.MessageParameter],
  largest : (UInt64, UInt64)?,
) -> Array[SessionAction] {
  let fetch = match self.requests.fetch_record(request_id) {
    Some(value) if value.fill &&
      value.fill_owner == Some(subscription_request_id) &&
      value.locally_initiated &&
      value.track == track &&
      value.core.state.is_accepted() => value
    _ => return []
  }
  let filter = fill_location_filter(fill, subscription_parameters)
  if largest is None {
    if fill_filter_has_no_range(filter) {
      return self.remove_update_fill_fetch(
        subscription_request_id, request_id, 0UL,
      )
    }
    return []
  }
  match resolve_fill_range(filter, largest) {
    Some((start, end)) => {
      if fetch.data_stream is None {
        fetch.start = start
        fetch.end = end
      }
      []
    }
    None =>
      self.remove_update_fill_fetch(subscription_request_id, request_id, 0UL)
  }
}
