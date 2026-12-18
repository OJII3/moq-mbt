///|
priv struct ClientFetch {
  request_id : UInt64
  track : @protocol.TrackName
  mut start : @protocol.FetchLocation
  mut end : @protocol.FetchLocation
  locally_initiated : Bool
  mut fill : Bool
  mut fill_owner : UInt64?
  mut stream : Int64?
  mut response_buffer : Bytes
  mut state : RequestPhase
  mut lifetime : @lifecycle.RequestLifetime
  mut parameters : Array[@protocol.MessageParameter]
  mut end_location : @protocol.FetchLocation?
  mut end_of_track : Bool
  mut data_stream : Int64?
  mut data_finished : Bool
  mut terminal_notified : Bool
  mut pending_update_id : UInt64?
  mut pending_update_parameters : Array[@protocol.MessageParameter]
  mut resolved_range_filters : ResolvedRangeFilters?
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
  request_id : UInt64,
  track : @protocol.TrackName,
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
  locally_initiated : Bool,
  stream : Int64?,
  parameters : Array[@protocol.MessageParameter],
) -> ClientFetch {
  {
    request_id,
    track,
    start,
    end,
    locally_initiated,
    fill: false,
    fill_owner: None,
    stream,
    response_buffer: b"",
    state: Pending,
    lifetime: @lifecycle.RequestLifetime::new(),
    parameters,
    end_location: None,
    end_of_track: false,
    data_stream: None,
    data_finished: false,
    terminal_notified: false,
    pending_update_id: None,
    pending_update_parameters: [],
    resolved_range_filters: None,
  }
}

///|
fn ClientSession::terminate_fetch(
  self : ClientSession,
  fetch : ClientFetch,
  actions : Array[SessionAction],
  notification : SessionNotice?,
  data_disposition : FetchDataDisposition,
) -> Array[SessionAction] {
  fetch.state = Terminal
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
  if !fetch.lifetime.cancelled {
    match fetch.stream {
      Some(stream) if !fetch.lifetime.local_send_closed =>
        actions.append(self.request_local_fin_actions(stream))
      _ => ()
    }
  }
  match notification {
    Some(notice) if should_notify => self.emit_notice(notice)
    Some(_) | None => ()
  }
  if fetch.fill && fetch.locally_initiated {
    self.complete_fill_owner_publish_done(fetch.drain_owner())
  }
  actions
}

///|
fn location_filter_from_fetch_range(
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
) -> Result[@protocol.LocationFilter, ClientSessionError] {
  if end.group < start.group ||
    (
      end.group == start.group &&
      end.object != 0UL &&
      start.object >= end.object
    ) {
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
    Ok(AbsoluteRange(start.group, start.object, end.group, end.object - 1UL))
  }
}

///|
fn fetch_location(group : UInt64, object : UInt64) -> @protocol.FetchLocation {
  { group, object, }
}

///|
/// Convert an inclusive FETCH_OK End Location to the d18-style [start, end)
/// representation this session keeps internally.
fn exclusive_end_from_inclusive(
  location : @protocol.FetchLocation,
) -> @protocol.FetchLocation {
  if location.object == 0xffffffffffffffffUL {
    if location.group == 0xffffffffffffffffUL {
      fetch_location(0xffffffffffffffffUL, 0UL)
    } else {
      fetch_location(location.group + 1UL, 0UL)
    }
  } else {
    fetch_location(location.group, location.object + 1UL)
  }
}

///|
fn fetch_range_from_location_filter(
  filter : @protocol.LocationFilter,
) -> (@protocol.FetchLocation, @protocol.FetchLocation) {
  let open_end = fetch_location(0xffffffffffffffffUL, 0UL)
  match filter {
    Unfiltered => (fetch_location(0UL, 0UL), open_end)
    RelativeStart(_) => (fetch_location(0UL, 0UL), open_end)
    NextObject => (fetch_location(0UL, 0UL), open_end)
    AbsoluteStart(group, object) => (fetch_location(group, object), open_end)
    AbsoluteGroupRange(group, object, end_group) =>
      (fetch_location(group, object), fetch_location(end_group, 0UL))
    AbsoluteRange(group, object, end_group, end_object) =>
      (
        fetch_location(group, object),
        if end_object == 0xffffffffffffffffUL {
          if end_group == 0xffffffffffffffffUL {
            open_end
          } else {
            fetch_location(end_group + 1UL, 0UL)
          }
        } else {
          fetch_location(end_group, end_object + 1UL)
        },
      )
  }
}

///|
fn fetch_location_filter(
  parameters : Array[@protocol.MessageParameter],
) -> @protocol.LocationFilter {
  for parameter in parameters {
    if parameter.kind == 0x21 {
      match parameter.value {
        LocationFilter(filter) => return filter
        _ => ()
      }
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
    if parameter.kind == 0x21 {
      if !inserted {
        result.push({ kind: 0x21, value: LocationFilter(filter), })
        inserted = true
      }
    } else if parameter.kind > 0x21 && !inserted {
      result.push({ kind: 0x21, value: LocationFilter(filter), })
      inserted = true
      result.push(parameter)
    } else {
      result.push(parameter)
    }
  }
  if !inserted {
    result.push({ kind: 0x21, value: LocationFilter(filter), })
  }
  result
}

///|
fn ClientFetch::drain_owner(self : ClientFetch) -> UInt64 {
  self.fill_owner.unwrap_or(self.request_id)
}

///|
fn ClientSession::clear_fetch_data_stream(
  self : ClientSession,
  fetch : ClientFetch,
  stream : Int64,
  discard_inbound : Bool,
) -> Unit {
  if fetch.fill && fetch.locally_initiated && fetch.data_stream == Some(stream) {
    self.note_request_object_stream_closed(fetch.drain_owner())
  }
  self.inbound_fetch_streams.remove(stream)
  self.inbound_fetch_request_ids.remove(fetch.request_id)
  self.outgoing_fetch_streams.remove(stream)
  if discard_inbound {
    self.inbound_stream_kinds[stream] = Discarded
  } else {
    self.inbound_stream_kinds.remove(stream)
  }
  if fetch.data_stream == Some(stream) {
    fetch.data_stream = None
  }
}

///|
priv struct InboundFetchDataStream {
  request_id : UInt64
  mut buffer : Bytes
  decoder : @protocol.FetchDataDecoder?
}

///|
priv struct OutgoingFetchDataStream {
  request_id : UInt64
  encoder : @protocol.FetchDataEncoder
  mut finishing : Bool
  mut pending_send_count : UInt64
}

///|
/// Start an independent request for a historical Object range.
pub fn ClientSession::fetch_track(
  self : ClientSession,
  track : @protocol.TrackName,
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
  parameters : Array[@protocol.MessageParameter],
) -> Result[(RequestId, Array[SessionAction]), ClientSessionError] {
  match self.ensure_new_request_allowed() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if !self.ready {
    return Err(HandshakeNotComplete)
  }
  if start.group > end.group ||
    (
      start.group == end.group &&
      end.object != 0UL &&
      start.object >= end.object
    ) {
    return Err(InvalidFetchRange)
  }
  if !valid_fetch_group_order(parameters) {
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
  self.fetches[request_id] = new_client_fetch(
    request_id,
    track,
    start,
    end,
    true,
    None,
    parameters,
  )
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
/// Accept a peer's standalone FETCH and open its single Object stream.
pub fn ClientSession::accept_fetch(
  self : ClientSession,
  request : InboundRequest,
  response : @protocol.FetchOkMessage,
) -> Result[Array[SessionAction], ClientSessionError] {
  let request_id = request.request_id.to_uint64()
  let token_stream = request.stream.to_int64()
  let fetch = match self.fetches.get(request_id) {
    Some(value) if !value.locally_initiated && value.state.is_pending() => value
    _ => return Err(UnknownRequest)
  }
  if fetch.stream != Some(token_stream) {
    return Err(UnknownStream)
  }
  let effective_end = exclusive_end_from_inclusive(response.end_location)
  if effective_end.group < fetch.start.group ||
    (
      effective_end.group == fetch.start.group &&
      effective_end.object != 0UL &&
      effective_end.object < fetch.start.object
    ) ||
    !fetch_location_not_after(effective_end, fetch.end) {
    return Err(InvalidFetchRange)
  }
  let bytes = match @protocol.encode_fetch_ok(response) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  fetch.state = Accepted
  fetch.end_location = Some(effective_end)
  fetch.end_of_track = response.end_of_track == 1
  let track_properties = match self.find_publisher(fetch.track) {
    Some(publisher_id) => self.requests.get(publisher_id).unwrap().properties
    None => b""
  }
  fetch.resolved_range_filters = resolve_range_filters(
    fetch.parameters,
    track_properties,
  )
  let stream = fetch.stream.unwrap()
  self.emit_notice(PeerFetchAccepted(request))
  Ok(
    self.finish_actions([
      SendChunk(stream, bytes),
      OpenStream(Unidirectional, FetchData(RequestId(request_id))),
    ]),
  )
}

///|
/// Reject a peer FETCH before sending data.
pub fn ClientSession::reject_fetch(
  self : ClientSession,
  request : InboundRequest,
  error : @protocol.RequestErrorMessage,
) -> Result[Array[SessionAction], ClientSessionError] {
  let request_id = request.request_id.to_uint64()
  let token_stream = request.stream.to_int64()
  let fetch = match self.fetches.get(request_id) {
    Some(value) if !value.locally_initiated && value.state.is_pending() => value
    _ => return Err(UnknownRequest)
  }
  if fetch.stream != Some(token_stream) {
    return Err(UnknownStream)
  }
  let bytes = match @protocol.encode_request_error(error) {
    Ok(value) => value
    Err(codec_error) => return Err(Encoding(codec_error))
  }
  fetch.lifetime = fetch.lifetime.advance(LocalFin, true)
  Ok(
    self.finish_actions(
      [SendFin(fetch.stream.unwrap(), bytes)] +
      self.terminate_fetch(
        fetch,
        [],
        Some(PeerFetchRejected(request, error)),
        RemoveFetchData,
      ),
    ),
  )
}

///|
/// Send an Object on an accepted peer FETCH.
pub fn ClientSession::send_fetch_object(
  self : ClientSession,
  request_id : RequestId,
  object : @protocol.FetchObject,
) -> Result[Array[SessionAction], ClientSessionError] {
  let request_id = request_id.to_uint64()
  let fetch = match self.fetches.get(request_id) {
    Some(value) if !value.locally_initiated && value.state.is_accepted() =>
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
  let encoder = match self.outgoing_fetch_streams.get(stream) {
    Some(value) if !value.finishing => value.encoder
    Some(_) => return Err(UnknownStream)
    None => return Err(UnknownStream)
  }
  let bytes = match encoder.encode(FetchDataObject(object)) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  self.outgoing_fetch_streams.get(stream).unwrap().pending_send_count += 1UL
  Ok(self.finish_actions([SendChunk(stream, bytes)]))
}

///|
/// Send an explicit unknown or nonexistent range marker on a peer FETCH.
pub fn ClientSession::send_fetch_range_end(
  self : ClientSession,
  request_id : RequestId,
  range_end : @protocol.FetchRangeEnd,
) -> Result[Array[SessionAction], ClientSessionError] {
  let request_id = request_id.to_uint64()
  let fetch = match self.fetches.get(request_id) {
    Some(value) if !value.locally_initiated && value.state.is_accepted() =>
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
  let outgoing = self.outgoing_fetch_streams.get(stream).unwrap()
  if outgoing.finishing {
    return Err(UnknownStream)
  }
  let encoder = outgoing.encoder
  let bytes = match encoder.encode(FetchDataRangeEnd(range_end)) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  self.outgoing_fetch_streams.get(stream).unwrap().pending_send_count += 1UL
  Ok(self.finish_actions([SendChunk(stream, bytes)]))
}

///|
/// End the Fetch data stream. The receiver reports success only after this FIN.
pub fn ClientSession::finish_fetch(
  self : ClientSession,
  request_id : RequestId,
) -> Result[Array[SessionAction], ClientSessionError] {
  let request_id = request_id.to_uint64()
  let fetch = match self.fetches.get(request_id) {
    Some(value) if !value.locally_initiated && value.state.is_accepted() =>
      value
    _ => return Err(UnknownRequest)
  }
  guard fetch.data_stream is Some(stream) else { return Err(UnknownStream) }
  match self.outgoing_fetch_streams.get(stream) {
    Some(outgoing) if !outgoing.finishing => {
      outgoing.finishing = true
      outgoing.pending_send_count += 1UL
    }
    _ => return Ok([])
  }
  Ok(self.finish_actions([SendFin(stream, b"")]))
}

///|
/// Cancel a local standalone FETCH.
pub fn ClientSession::cancel_fetch(
  self : ClientSession,
  request_id : RequestId,
) -> Result[Array[SessionAction], ClientSessionError] {
  let request_id = request_id.to_uint64()
  let fetch = match self.fetches.get(request_id) {
    Some(value) if value.locally_initiated => value
    _ => return Err(UnknownRequest)
  }
  if fetch.state.is_terminal() || fetch.lifetime.cancelled {
    return Ok([])
  }
  let update = fetch.lifetime.transition(Cancel(1UL), fetch.stream is Some(_))
  fetch.lifetime = update.state
  let effects = update.actions
  let actions : Array[SessionAction] = []
  match fetch.stream {
    Some(stream) => {
      if effects.abort_send {
        actions.push(AbortSend(stream, 1UL))
      }
      if effects.stop_receiving {
        actions.push(StopReceiving(stream, 1UL))
      }
    }
    None => ()
  }
  Ok(
    self.finish_actions(
      self.terminate_fetch(
        fetch,
        actions,
        Some(LocalFetchCancelled(RequestId(request_id), 1UL)),
        StopFetchData(1UL),
      ),
    ),
  )
}

///|
/// Send a permitted REQUEST_UPDATE on an active Fetch request.
pub fn ClientSession::update_fetch(
  self : ClientSession,
  request_id : RequestId,
  parameters : Array[@protocol.MessageParameter],
) -> Result[(RequestId, Array[SessionAction]), ClientSessionError] {
  let request_id = request_id.to_uint64()
  match self.ensure_new_request_allowed() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let fetch = match self.fetches.get(request_id) {
    Some(value) if value.locally_initiated && value.state.is_accepted() => value
    _ => return Err(UnknownRequest)
  }
  let stream = fetch.stream.unwrap()
  if fetch.pending_update_id is Some(_) {
    return Err(RequestUpdatePending)
  }
  let update_id = @lifecycle.peek_request_id(self.next_request_id)
  let encoded = match
    @protocol.encode_request_update_for(
      { request_id: update_id, parameters, },
      FetchRequestStream,
    ) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  fetch.pending_update_id = Some(update_id)
  fetch.pending_update_parameters = parameters
  ignore(self.allocate_request_id())
  Ok((RequestId(update_id), self.finish_actions([SendChunk(stream, encoded)])))
}

///|
fn ClientSession::complete_inbound_fetch_if_ready(
  self : ClientSession,
  fetch : ClientFetch,
) -> Array[SessionAction] {
  if fetch.state.is_accepted() &&
    fetch.data_finished &&
    !fetch.terminal_notified {
    return self.terminate_fetch(
      fetch,
      [],
      Some(LocalFetchFinished(RequestId(fetch.request_id))),
      KeepFetchData,
    )
  }
  []
}

///|
fn ClientSession::start_inbound_fetch_data(
  self : ClientSession,
  stream : Int64,
  request_id : UInt64,
) -> Result[Array[SessionAction], ClientSessionError] {
  let fetch = match self.fetches.get(request_id) {
    Some(value) if value.locally_initiated => value
    _ => return Err(UnknownRequest)
  }
  if fetch.lifetime.cancelled || fetch.state.is_terminal() {
    self.inbound_stream_kinds[stream] = Discarded
    return Ok([])
  }
  if fetch.fill {
    let request = match self.requests.get(fetch.drain_owner()) {
      Some(request) => request
      None => {
        self.inbound_stream_kinds[stream] = Discarded
        return Ok([])
      }
    }
    let active = !request.lifetime.cancelled &&
      (!request.is_terminal() || request.object_drain.has_pending_done())
    if !active {
      self.inbound_stream_kinds[stream] = Discarded
      return Ok([])
    }
    if !request.object_drain.can_observe_stream() {
      self.inbound_stream_kinds[stream] = Discarded
      return Ok([StopReceiving(stream, close_protocol_violation)])
    }
  }
  if fetch.data_finished ||
    self.inbound_fetch_request_ids.get(request_id) is Some(_) ||
    fetch.data_stream is Some(_) {
    return Err(DuplicateRequestId)
  }
  fetch.data_stream = Some(stream)
  if fetch.fill && fetch.locally_initiated {
    self.note_request_object_stream_opened(fetch.drain_owner())
  }
  let decoder = @protocol.FetchDataDecoder::new(
    ClientSession::fetch_group_order(fetch.parameters),
  )
  self.inbound_fetch_request_ids[request_id] = stream
  self.inbound_fetch_streams[stream] = {
    request_id,
    buffer: b"",
    decoder: Some(decoder),
  }
  Ok([])
}

///|
fn ClientSession::start_outbound_fetch_data(
  self : ClientSession,
  stream : Int64,
  request_id : UInt64,
) -> Result[Array[SessionAction], ClientSessionError] {
  let fetch = match self.fetches.get(request_id) {
    Some(value) if !value.locally_initiated && value.state.is_accepted() =>
      value
    Some(value) if value.state.is_terminal() || value.lifetime.cancelled => {
      let error_code = value.lifetime.cancel_error_code.unwrap_or(1UL)
      return Ok([
        if value.locally_initiated {
          StopReceiving(stream, error_code)
        } else {
          AbortSend(stream, error_code)
        },
      ])
    }
    _ => return Err(UnknownRequest)
  }
  if fetch.data_stream is Some(_) ||
    self.outgoing_fetch_streams.get(stream) is Some(_) {
    return Err(DuplicateStream)
  }
  fetch.data_stream = Some(stream)
  self.outgoing_fetch_streams[stream] = {
    request_id,
    encoder: @protocol.FetchDataEncoder::new(
      ClientSession::fetch_group_order(fetch.parameters),
    ),
    finishing: false,
    pending_send_count: 1UL,
  }
  Ok([SendChunk(stream, @protocol.encode_fetch_header({ request_id, }))])
}

///|
fn ClientSession::finish_inbound_fetch_data(
  self : ClientSession,
  stream : Int64,
) -> Result[Array[SessionAction], ClientSessionError] {
  guard self.inbound_fetch_streams.get(stream) is Some(inbound) else {
    return Err(UnknownStream)
  }
  let fetch = self.fetches.get(inbound.request_id).unwrap()
  if fetch.lifetime.cancelled || fetch.state.is_terminal() {
    self.clear_fetch_data_stream(fetch, stream, false)
    return Ok([])
  }
  if !inbound.buffer.is_empty() || inbound.decoder is None {
    self.clear_fetch_data_stream(fetch, stream, false)
    return Err(Track(IncompleteObjectStream))
  }
  fetch.data_finished = true
  self.clear_fetch_data_stream(fetch, stream, false)
  Ok(self.complete_inbound_fetch_if_ready(fetch))
}

///|
fn ClientSession::reset_inbound_fetch_data(
  self : ClientSession,
  stream : Int64,
  error_code : UInt64,
) -> Result[Array[SessionAction], ClientSessionError] {
  guard self.inbound_fetch_streams.get(stream) is Some(inbound) else {
    return Err(UnknownStream)
  }
  let fetch = self.fetches.get(inbound.request_id).unwrap()
  Ok(
    self.terminate_fetch(
      fetch,
      [],
      Some(
        LocalFetchReset(
          RequestId(inbound.request_id),
          StreamId(stream),
          error_code,
        ),
      ),
      RemoveFetchData,
    ),
  )
}

///|
fn ClientSession::receive_fetch_data(
  self : ClientSession,
  stream : Int64,
  bytes : Bytes,
) -> Result[Array[SessionAction], ClientSessionError] {
  guard self.inbound_fetch_streams.get(stream) is Some(data) else {
    return Err(UnknownStream)
  }
  let fetch = self.fetches.get(data.request_id).unwrap()
  if fetch.lifetime.cancelled || fetch.state.is_terminal() {
    return Ok([])
  }
  if bytes.length() > 1024 * 1024 - data.buffer.length() {
    return Err(BufferLimitExceeded)
  }
  data.buffer = data.buffer + bytes
  let actions : Array[SessionAction] = []
  while !data.buffer.is_empty() {
    let decoder = data.decoder.unwrap()
    match decoder.decode_next(data.buffer) {
      Incomplete => return Ok(actions)
      Invalid(_) => return Err(Track(InvalidControlMessage))
      Complete(frame, consumed) => {
        data.buffer = data.buffer[consumed:].to_owned()
        match frame {
          FetchDataObject(object) => {
            if !fetch_object_in_range(fetch, object) {
              return Err(InvalidFetchRange)
            }
            self.emit_notice(
              FetchObjectReceived(RequestId(data.request_id), object),
            )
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
              FetchRangeEnded(RequestId(data.request_id), range_end),
            )
          }
        }
      }
    }
  }
  Ok(actions)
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
  let after_start = location.group > fetch.start.group ||
    (
      location.group == fetch.start.group &&
      location.object >= fetch.start.object
    )
  after_start &&
  fetch_location_before(location, fetch.end_location.unwrap_or(fetch.end))
}

///|
fn fetch_location_before(
  location : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
) -> Bool {
  location.group < end.group ||
  (
    location.group == end.group &&
    (end.object == 0UL || location.object < end.object)
  )
}

///|
fn fetch_location_not_after(
  end : @protocol.FetchLocation,
  requested_end : @protocol.FetchLocation,
) -> Bool {
  end.group < requested_end.group ||
  (
    end.group == requested_end.group &&
    (
      requested_end.object == 0UL ||
      (end.object != 0UL && end.object <= requested_end.object)
    )
  )
}

///|

///|
fn ClientSession::receive_fetch_response(
  self : ClientSession,
  request_id : UInt64,
  stream : Int64,
  bytes : Bytes,
) -> Result[Array[SessionAction], ClientSessionError] {
  let fetch = self.fetches.get(request_id).unwrap()
  if fetch.stream != Some(stream) {
    return Err(UnexpectedMessage)
  }
  if fetch.lifetime.cancelled || fetch.state.is_terminal() {
    return Ok([])
  }
  if bytes.length() > 65546 - fetch.response_buffer.length() {
    return Err(BufferLimitExceeded)
  }
  fetch.response_buffer = fetch.response_buffer + bytes
  let decoded = @protocol.decode_control_with_context(
    fetch.response_buffer,
    FetchRequestStream,
  )
  match decoded {
    Incomplete => Ok([])
    Invalid(_) => Err(UnexpectedMessage)
    Complete(message, consumed) => {
      let trailing = fetch.response_buffer[consumed:].to_owned()
      fetch.response_buffer = b""
      let actions : Array[SessionAction] = match message {
        FetchOk(response) if fetch.state.is_pending() => {
          let end_location = exclusive_end_from_inclusive(response.end_location)
          if end_location.group < fetch.start.group ||
            (
              end_location.group == fetch.start.group &&
              end_location.object != 0UL &&
              end_location.object < fetch.start.object
            ) {
            return Err(InvalidFetchRange)
          }
          if !fetch_location_not_after(end_location, fetch.end) {
            return Err(InvalidFetchRange)
          }
          fetch.end_location = Some(end_location)
          fetch.end_of_track = response.end_of_track == 1
          fetch.state = Accepted
          self.emit_notice(
            LocalFetchAccepted(RequestId(request_id), StreamId(stream)),
          )
          self.emit_notice(
            LocalFetchResponseAccepted(
              RequestId(request_id),
              StreamId(stream),
              response,
            ),
          )
          if fetch.end_of_track {
            self.emit_notice(LocalFetchEndOfTrack(RequestId(request_id)))
          }
          self.complete_inbound_fetch_if_ready(fetch)
        }
        RequestError(error) if fetch.state.is_pending() =>
          self.terminate_fetch(
            fetch,
            [],
            Some(LocalFetchFailed(RequestId(request_id), error)),
            StopFetchData(error.code),
          )
        RequestUpdate(update) if !fetch.locally_initiated &&
          fetch.state.is_accepted() &&
          !fetch.lifetime.peer_send_closed => {
          if (update.request_id & 1UL) != 1UL {
            return Err(InvalidRequestId)
          }
          if self.peer_request_ids.get(update.request_id) is Some(_) {
            return Err(DuplicateRequestId)
          }
          self.peer_request_ids[update.request_id] = stream
          if fetch.pending_update_id is Some(_) {
            return Err(UnexpectedMessage)
          }
          fetch.pending_update_id = Some(update.request_id)
          fetch.pending_update_parameters = update.parameters
          if self.control_goaway_sent {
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
            fetch.pending_update_id = None
            fetch.pending_update_parameters = []
            return Ok([SendChunk(stream, error_bytes)])
          }
          self.emit_notice(
            PeerFetchUpdateRequested(
              InboundRequestUpdate::new(
                RequestId(request_id),
                RequestId(update.request_id),
                StreamId(stream),
              ),
              update.parameters,
            ),
          )
          []
        }
        RequestOk(response) if fetch.locally_initiated &&
          fetch.pending_update_id is Some(update_id) => {
          if (update_id & 1UL) != 0UL {
            return Err(UnexpectedMessage)
          }
          fetch.pending_update_id = None
          fetch.parameters = merge_subscription_parameters(
            fetch.parameters,
            fetch.pending_update_parameters,
          )
          fetch.pending_update_parameters = []
          self.emit_notice(
            LocalFetchUpdateAccepted(
              RequestId(request_id),
              RequestId(update_id),
              response,
            ),
          )
          []
        }
        RequestError(error) if fetch.locally_initiated &&
          fetch.pending_update_id is Some(_) => {
          let update_id = fetch.pending_update_id.unwrap()
          fetch.pending_update_id = None
          fetch.pending_update_parameters = []
          self.emit_notice(
            LocalFetchUpdateRejected(
              RequestId(request_id),
              RequestId(update_id),
              error,
            ),
          )
          []
        }
        GoAway(goaway) => self.receive_request_goaway(stream, goaway)
        _ => return Err(UnexpectedMessage)
      }
      if self.state == Closed {
        return Ok(actions)
      }
      if trailing.is_empty() {
        Ok(actions)
      } else {
        match self.receive_fetch_response(request_id, stream, trailing) {
          Ok(more) => Ok(actions + more)
          Err(error) => Err(error)
        }
      }
    }
  }
}

///|
/// Accept a pending FETCH_UPDATE and send REQUEST_OK on the request stream.
pub fn ClientSession::accept_fetch_update(
  self : ClientSession,
  update : InboundRequestUpdate,
) -> Result[Array[SessionAction], ClientSessionError] {
  let request_id = update.request_id.to_uint64()
  let update_id = update.update_id.to_uint64()
  let stream = update.stream.to_int64()
  let fetch = match self.fetches.get(request_id) {
    Some(value) if !value.locally_initiated && value.state.is_accepted() =>
      value
    _ => return Err(UnknownRequest)
  }
  if fetch.stream != Some(stream) {
    return Err(UnknownStream)
  }
  if (update_id & 1UL) == 0UL ||
    fetch.stream is None ||
    fetch.pending_update_id != Some(update_id) {
    return Err(InvalidRequestId)
  }
  fetch.pending_update_id = None
  fetch.parameters = merge_subscription_parameters(
    fetch.parameters,
    fetch.pending_update_parameters,
  )
  fetch.pending_update_parameters = []
  let encoded = match
    @protocol.encode_request_ok_for(
      { parameters: [], properties: b"", },
      FetchUpdate,
    ) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  Ok(self.finish_actions([SendChunk(fetch.stream.unwrap(), encoded)]))
}

///|
/// Reject a pending FETCH_UPDATE, send REQUEST_ERROR, and end the FETCH.
pub fn ClientSession::reject_fetch_update(
  self : ClientSession,
  update : InboundRequestUpdate,
  error : @protocol.RequestErrorMessage,
) -> Result[Array[SessionAction], ClientSessionError] {
  let request_id = update.request_id.to_uint64()
  let update_id = update.update_id.to_uint64()
  let stream = update.stream.to_int64()
  let fetch = match self.fetches.get(request_id) {
    Some(value) if !value.locally_initiated && value.state.is_accepted() =>
      value
    _ => return Err(UnknownRequest)
  }
  if fetch.stream != Some(stream) {
    return Err(UnknownStream)
  }
  if fetch.pending_update_id != Some(update_id) {
    return Err(UnknownRequest)
  }
  let encoded = match @protocol.encode_request_error(error) {
    Ok(value) => value
    Err(codec_error) => return Err(Encoding(codec_error))
  }
  let actions : Array[SessionAction] = [
    SendChunk(fetch.stream.unwrap(), encoded),
  ]
  fetch.pending_update_id = None
  fetch.pending_update_parameters = []
  Ok(
    self.finish_actions(
      self.terminate_fetch(
        fetch,
        actions,
        Some(PeerFetchUpdateRejected(update, error)),
        AbortFetchData(error.code),
      ),
    ),
  )
}

///|
fn ClientSession::fetch_group_order(
  parameters : Array[@protocol.MessageParameter],
) -> @protocol.FetchGroupOrder {
  for parameter in parameters {
    if parameter.kind == 0x22 {
      match parameter.value {
        Byte(2) => return Descending
        _ => return Ascending
      }
    }
  }
  Ascending
}

///|
fn valid_fetch_group_order(
  parameters : Array[@protocol.MessageParameter],
) -> Bool {
  for parameter in parameters {
    if parameter.kind == 0x22 {
      match parameter.value {
        Byte(1) | Byte(2) => ()
        _ => return false
      }
    }
  }
  true
}

///|
/// The nested parameter list carried by FILL_PARAMETERS, if present.
fn fill_parameter_list(
  parameters : Array[@protocol.MessageParameter],
) -> Array[@protocol.MessageParameter]? {
  for parameter in parameters {
    if parameter.kind == 0x23 {
      match parameter.value {
        FillParameters(inner) => return Some(inner)
        _ => ()
      }
    }
  }
  None
}

///|
/// The fill range filter: the LOCATION_FILTER inside FILL_PARAMETERS when
/// present, then the subscription's own LOCATION_FILTER.
fn fill_location_filter(
  fill : Array[@protocol.MessageParameter],
  subscription : Array[@protocol.MessageParameter],
) -> @protocol.LocationFilter {
  for parameter in fill {
    if parameter.kind == 0x21 {
      match parameter.value {
        LocationFilter(filter) => return filter
        _ => ()
      }
    }
  }
  fetch_location_filter(subscription)
}

///|
/// Resolve a fill filter to the d18-style [start, end) range its fetch stream
/// carries. None when nothing has been published or the range is empty.
fn resolve_fill_range(
  filter : @protocol.LocationFilter,
  largest : (UInt64, UInt64)?,
) -> (@protocol.FetchLocation, @protocol.FetchLocation)? {
  guard largest is Some(largest) else { return None }
  let (largest_group, largest_object) = largest
  let largest_location = fetch_location(largest_group, largest_object)
  let (start, inclusive_end) = match filter {
    Unfiltered => (fetch_location(0UL, 0UL), largest_location)
    RelativeStart(groups_back) => {
      let group = match relative_start_group(largest_group, groups_back) {
        Some(group) => group
        None => return None
      }
      (fetch_location(group, 0UL), largest_location)
    }
    NextObject => {
      let start = if largest_object < 0xffffffffffffffffUL {
        fetch_location(largest_group, largest_object + 1UL)
      } else if largest_group < 0xffffffffffffffffUL {
        fetch_location(largest_group + 1UL, 0UL)
      } else {
        return None
      }
      (start, largest_location)
    }
    AbsoluteStart(group, object) =>
      (fetch_location(group, object), largest_location)
    AbsoluteGroupRange(group, object, end_group) =>
      (
        fetch_location(group, object),
        fetch_location(end_group, 0xffffffffffffffffUL),
      )
    AbsoluteRange(group, object, end_group, end_object) =>
      (fetch_location(group, object), fetch_location(end_group, end_object))
  }
  let end = if inclusive_end.object == 0xffffffffffffffffUL {
    if inclusive_end.group == 0xffffffffffffffffUL {
      fetch_location(0xffffffffffffffffUL, 0UL)
    } else {
      fetch_location(inclusive_end.group + 1UL, 0UL)
    }
  } else {
    fetch_location(inclusive_end.group, inclusive_end.object + 1UL)
  }
  if start.group > end.group ||
    (
      start.group == end.group &&
      end.object != 0UL &&
      start.object >= end.object
    ) {
    return None
  }
  Some((start, end))
}

///|
/// Create the fetch state for a fill fetch stream. Fill streams have no
/// request stream and no FETCH_OK, so they start accepted.
fn ClientSession::register_fill_fetch(
  self : ClientSession,
  subscription_request_id : UInt64,
  request_id : UInt64,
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
  )
  fetch.state = Accepted
  fetch.fill = true
  fetch.fill_owner = Some(subscription_request_id)
  fetch.resolved_range_filters = resolve_range_filters(parameters, b"")
  self.fetches[request_id] = fetch
}

///|
/// Update a local fill fetch's range once SUBSCRIBE_OK reports Largest Object.
/// Remove the fetch when the resolved range is empty so no phantom fill stream
/// remains accepted.
fn ClientSession::update_local_fill_range(
  self : ClientSession,
  request_id : UInt64,
  track : @protocol.TrackName,
  subscription_parameters : Array[@protocol.MessageParameter],
) -> Array[SessionAction] {
  let fill = match self.fetches.get(request_id) {
    Some(value) if value.locally_initiated &&
      value.track == track &&
      value.state.is_accepted() => value
    _ => return []
  }
  let filter = fill_location_filter(fill.parameters, subscription_parameters)
  let largest = subscription_largest_location(subscription_parameters)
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
fn ClientSession::complete_fill_owner_publish_done(
  self : ClientSession,
  request_id : UInt64,
) -> Unit {
  guard self.requests.get(request_id) is Some(_) else { return }
  if self.take_ready_publish_done(request_id) is Some(done) {
    self.emit_notice(PublishDone(RequestId(request_id), done))
  }
}

///|
/// Stop fill fetches that already have an open data stream when PUBLISH_DONE
/// arrives. Unopened fill fetches stay accepted until their FetchHeader
/// arrives so their stream is still counted toward the subscription drain.
fn ClientSession::stop_open_fill_fetches_on_publish_done(
  self : ClientSession,
  subscription_request_id : UInt64,
) -> Array[SessionAction] {
  let actions : Array[SessionAction] = []
  for (_, fetch) in self.fetches {
    if !fetch.fill ||
      fetch.fill_owner != Some(subscription_request_id) ||
      fetch.state.is_terminal() ||
      fetch.lifetime.cancelled {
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
        fetch.state = Terminal
        fetch.lifetime = fetch.lifetime.advance(Cancel(0UL), false)
      }
      None => ()
    }
  }
  actions
}

///|
/// Discard unopened fill fetches once a subscription's PUBLISH_DONE drain has
/// completed so they cannot linger as stale accepted requests.
fn ClientSession::discard_unopened_fill_fetches(
  self : ClientSession,
  subscription_request_id : UInt64,
) -> Unit {
  for (_, fetch) in self.fetches {
    if fetch.fill &&
      fetch.fill_owner == Some(subscription_request_id) &&
      fetch.data_stream is None &&
      !fetch.state.is_terminal() {
      fetch.state = Terminal
      fetch.lifetime = fetch.lifetime.advance(Cancel(0UL), false)
    }
  }
}

///|
/// Terminate and release every fill fetch owned by a subscription. The
/// terminal fetch records remain as tombstones so late transport events for
/// their fetch Request IDs can still be rejected without ending the session.
fn ClientSession::remove_fill_fetches(
  self : ClientSession,
  subscription_request_id : UInt64,
  error_code : UInt64,
) -> Array[SessionAction] {
  let actions : Array[SessionAction] = []
  for (_, fetch) in self.fetches {
    if !fetch.fill || fetch.fill_owner != Some(subscription_request_id) {
      continue
    }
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
    fetch.state = Terminal
    fetch.lifetime = fetch.lifetime.advance(Cancel(error_code), false)
  }
  actions
}
