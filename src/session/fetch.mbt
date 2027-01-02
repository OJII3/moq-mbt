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
  if @protocol.fetch_range_invalid(start, end) {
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
        @protocol.previous_object(end.object),
      ),
    )
  }
}

///|
fn exclusive_end_from_inclusive(
  location : @protocol.FetchLocation,
) -> @protocol.FetchLocation {
  @protocol.exclusive_end_point(location)
}

///|
fn fetch_range_from_location_filter(
  filter : @protocol.LocationFilter,
  largest : (UInt64, UInt64)?,
) -> (@protocol.FetchLocation, @protocol.FetchLocation)? {
  let open_end = fetch_location(0xffffffffffffffffUL, 0UL)
  let exclusive_end = fn(group : UInt64, object : UInt64) {
    @protocol.exclusive_end_point({ group, object, })
  }
  match filter {
    Unfiltered => Some((fetch_location(0UL, 0UL), open_end))
    RelativeStart(groups_back) =>
      match largest {
        Some((largest_group, largest_object)) =>
          Some(
            (
              fetch_location(
                @protocol.relative_start_group(largest_group, groups_back),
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
          let start = @protocol.next_object_start(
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
          @protocol.exclusive_end_point({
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
  self.streams.remove_outgoing_fetch(stream)
  self.requests.unlink_child_stream(stream)
  if discard_inbound {
    self.streams.set_stream_kind(stream, Discarded)
  } else {
    self.streams.clear_stream_kind(stream)
  }
  if fetch.data_stream == Some(stream) {
    fetch.data_stream = None
  }
}

///|
priv struct InboundFetchDataStream {
  request_id : RequestId
  mut pending_frame_length : Int32?
  mut pending_header_validation_length : Int32?
  mut pending_scan_length : Int32?
  decoder : @protocol.FetchDataDecoder?
}

///|
priv struct OutgoingFetchDataStream {
  request_id : RequestId
  encoder : @protocol.FetchDataEncoder
  mut finishing : Bool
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
  if @protocol.fetch_range_invalid(start, end) {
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
      request_id: self.request_ids.peek(),
      track,
      parameters,
    }) {
    Ok(_) => ()
    Err(error) => return Err(Encoding(error))
  }
  let request_id = match self.allocate_request_id() {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  self.requests.insert_fetch(
    request_id,
    new_client_fetch(
      request_id,
      track,
      start,
      end,
      true,
      None,
      parameters,
      self.buffer_counter,
    ),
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
  let outgoing = match self.streams.outgoing_fetch(stream) {
    Some(value) if !value.finishing => value
    Some(_) => return Err(UnknownStream)
    None => return Err(UnknownStream)
  }
  let encoder = outgoing.encoder
  let bytes = match encoder.encode(FetchDataObject(object)) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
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
  let outgoing = match self.streams.outgoing_fetch(stream) {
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
  match self.streams.outgoing_fetch(stream) {
    Some(outgoing) if !outgoing.finishing => outgoing.finishing = true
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
      match self.streams.outgoing_fetch(stream) {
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
    Some(stream) =>
      match self.end_request_stream(stream, Cancel(error_code)) {
        Ok(actions) => actions
        Err(error) => return Err(error)
      }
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
  let update_id = RequestId(self.request_ids.peek())
  let encoded = match
    @protocol.encode_request_update(
      { request_id: update_id.to_uint64(), parameters: prepared.parameters, },
      FetchRequestStream,
    ) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  match self.allocate_request_id() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  self.commit_outbound_parameters(prepared)
  fetch.pending_update_id = Some(update_id)
  fetch.pending_update_parameters = prepared.parameters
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
