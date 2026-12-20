///|
priv struct PendingObjectStream {
  subscription_stream : StreamId
  header : @protocol.SubgroupHeader
  mut cancelled_error_code : UInt64?
  mut finish_requested : Bool
  mut finish_time_ms : UInt64?
}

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
  mut joining_location : @protocol.FetchLocation?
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
priv struct OutgoingObjectStream {
  subscription_stream : StreamId
  header : @protocol.SubgroupHeader
  token : ObjectStreamToken
  mut previous_object_id : UInt64?
  mut resolved_subgroup_id : UInt64?
  mut finishing : Bool
  mut abort_sent : Bool
  mut pending_send_count : UInt64
  mut delivery_deadline_ms : UInt64?
  mut partial_object : PartialObject?
}

///|
/// request_id, header, and decoder are set together once the header is routed.
priv struct IncomingObjectStream {
  mut request_id : RequestId?
  buffer : ByteQueue
  mut pending_frame_length : Int32?
  mut header : @protocol.SubgroupHeader?
  mut decoder : @protocol.SubgroupDecoder?
}

///|
priv struct IgnoredObjectStream {
  request_id : RequestId
  counted_active : Bool
}

///|
fn encode_outgoing_object(
  writer : OutgoingObjectStream,
  frame : @protocol.SubgroupFrame,
) -> Result[Bytes, TrackSessionError] {
  match writer.previous_object_id {
    Some(previous) if frame.object_id <= previous =>
      return Err(ObjectIdNotIncreasing)
    _ => ()
  }
  let encoded = match
    @protocol.encode_subgroup_frame(
      writer.header,
      writer.previous_object_id,
      frame,
    ) {
    Ok(value) => value
    Err(_) => return Err(InvalidControlMessage)
  }
  writer.previous_object_id = Some(frame.object_id)
  Ok(encoded)
}

///|
fn Session::has_pending_object_streams(
  self : Session,
  subscription_stream : StreamId,
) -> Bool {
  for (_, pending) in self.pending_object_streams {
    if pending.subscription_stream == subscription_stream {
      return true
    }
  }
  false
}

///|
fn subscription_allows_location(
  filter : ResolvedSubscriptionFilter?,
  group_id : UInt64,
  object_id : UInt64,
) -> Bool {
  match filter {
    None => true
    Some(window) => {
      if window.impossible ||
        group_id < window.start_group ||
        (group_id == window.start_group && object_id < window.start_object) {
        return false
      }
      match window.end_group {
        Some(end_group) if group_id > end_group => false
        Some(end_group) if group_id == end_group =>
          match window.end_object {
            Some(end_object) => object_id <= end_object
            None => true
          }
        _ => true
      }
    }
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
/// Start group for `RelativeStart(groups_back)` against `largest_group`:
/// `largest_group + 1 - groups_back`, clamped to 0. None when groups_back is
/// 0 and the next group after the UInt64 maximum is not representable.
fn relative_start_group(
  largest_group : UInt64,
  groups_back : UInt64,
) -> UInt64? {
  if largest_group == 0xffffffffffffffffUL {
    if groups_back == 0UL {
      None
    } else {
      Some(largest_group - (groups_back - 1UL))
    }
  } else {
    let next = largest_group + 1UL
    Some(if groups_back >= next { 0UL } else { next - groups_back })
  }
}

///|
fn resolve_subscription_filter(
  parameters : Array[@protocol.MessageParameter],
  largest : (UInt64, UInt64)?,
) -> ResolvedSubscriptionFilter? {
  for parameter in parameters {
    if parameter.kind == 0x21 {
      match parameter.value {
        LocationFilter(Unfiltered) => return None
        LocationFilter(RelativeStart(groups_back)) => {
          let (start_group, impossible) = match largest {
            None => (0UL, false)
            Some((group_id, _)) =>
              match relative_start_group(group_id, groups_back) {
                Some(group) => (group, false)
                None => (0UL, true)
              }
          }
          return Some({
            start_group,
            start_object: 0UL,
            end_group: None,
            end_object: None,
            impossible,
          })
        }
        LocationFilter(NextObject) => {
          let (start_group, start_object, impossible) = match largest {
            None => (0UL, 0UL, false)
            Some((group_id, object_id)) if object_id < 0xffffffffffffffffUL =>
              (group_id, object_id + 1UL, false)
            Some((group_id, _)) if group_id < 0xffffffffffffffffUL =>
              (group_id + 1UL, 0UL, false)
            Some(_) => (0UL, 0UL, true)
          }
          return Some({
            start_group,
            start_object,
            end_group: None,
            end_object: None,
            impossible,
          })
        }
        LocationFilter(AbsoluteStart(group_id, object_id)) =>
          return Some({
            start_group: group_id,
            start_object: object_id,
            end_group: None,
            end_object: None,
            impossible: false,
          })
        LocationFilter(AbsoluteGroupRange(group_id, object_id, end_group)) =>
          return Some({
            start_group: group_id,
            start_object: object_id,
            end_group: Some(end_group),
            end_object: None,
            impossible: end_group < group_id,
          })
        LocationFilter(
          AbsoluteRange(group_id, object_id, end_group, end_object),
        ) =>
          return Some({
            start_group: group_id,
            start_object: object_id,
            end_group: Some(end_group),
            end_object: Some(end_object),
            impossible: end_group < group_id ||
            (end_group == group_id && end_object < object_id),
          })
        _ => return None
      }
    }
  }
  None
}

///|
fn subscription_filter_parameter(
  parameters : Array[@protocol.MessageParameter],
) -> @protocol.MessageParameter? {
  parameters.iter().find_first(fn(parameter) { parameter.kind == 0x21 })
}

///|
fn subscription_largest_location(
  parameters : Array[@protocol.MessageParameter],
) -> (UInt64, UInt64)? {
  match parameters.iter().find_first(fn(parameter) { parameter.kind == 0x09 }) {
    Some({ value: Location(group_id, object_id), .. }) =>
      Some((group_id, object_id))
    _ => None
  }
}

///|
fn subscription_has_relative_filter(
  parameters : Array[@protocol.MessageParameter],
) -> Bool {
  match subscription_filter_parameter(parameters) {
    Some({ value: LocationFilter(RelativeStart(_)), .. }) => true
    Some({ value: LocationFilter(NextObject), .. }) => true
    _ => false
  }
}

///|
fn Session::close_outgoing_object_stream(
  self : Session,
  stream : StreamId,
) -> Unit {
  match self.outgoing_object_streams.get(stream) {
    Some(outgoing) => {
      if self.published_subscriptions.get(outgoing.subscription_stream)
        is Some(subscription) {
        subscription.open_stream_count = subscription.open_stream_count - 1UL
      }
      self.outgoing_object_streams.remove(stream)
      self.group_streams.remove(outgoing.token)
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
  if self.ignored_object_streams.get(stream) is Some(_) {
    return Ok([])
  }
  let state = self.incoming_object_streams.get_or_init(stream, fn() {
    {
      request_id: None,
      buffer: ByteQueue::new(),
      pending_frame_length: None,
      header: None,
      decoder: None,
    }
  })
  if state.buffer.length().to_uint64() > self.config.max_object_buffer_bytes ||
    bytes.length().to_uint64() >
    self.config.max_object_buffer_bytes - state.buffer.length().to_uint64() {
    return Err(BufferLimitExceeded)
  }
  state.buffer.append(bytes)
  self.process_incoming_object_stream(stream, state)
}

///|
fn Session::receive_subgroup_buffer(
  self : Session,
  stream : StreamId,
  incoming : ByteQueue,
) -> Result[Array[SessionAction], SessionError] {
  if self.ignored_object_streams.get(stream) is Some(_) {
    incoming.clear()
    return Ok([])
  }
  let state = self.incoming_object_streams.get_or_init(stream, fn() {
    {
      request_id: None,
      buffer: ByteQueue::new(),
      pending_frame_length: None,
      header: None,
      decoder: None,
    }
  })
  if state.buffer.length().to_uint64() > self.config.max_object_buffer_bytes ||
    incoming.length().to_uint64() >
    self.config.max_object_buffer_bytes - state.buffer.length().to_uint64() {
    incoming.clear()
    return Err(BufferLimitExceeded)
  }
  state.buffer.append_queue(incoming)
  self.process_incoming_object_stream(stream, state)
}

///|
fn Session::process_incoming_object_stream(
  self : Session,
  stream : StreamId,
  state : IncomingObjectStream,
) -> Result[Array[SessionAction], SessionError] {
  match state.header {
    None => {
      let header_bytes = state.buffer.peek_prefix(
        Int32::min(state.buffer.length(), 40),
      )
      match @protocol.decode_subgroup_header(header_bytes) {
        Incomplete => return Ok([])
        Invalid(_) => return Err(UnexpectedMessage)
        Complete(header, consumed) => {
          guard self.aliases.get(TrackAlias(header.track_alias))
            is Some(request_id) else {
            return Err(UnknownRequest)
          }
          let request = self.requests.get(request_id).unwrap()
          if request.lifetime.cancelled {
            // Cancellation retains the alias so delayed Object streams can be
            // attributed to this request and discarded.
            self.incoming_object_streams.remove(stream)
            self.ignored_object_streams[stream] = {
              request_id,
              counted_active: false,
            }
            return Ok([StopReceiving(stream, 1UL)])
          }
          if !request.object_drain.can_observe_stream() {
            return Err(UnexpectedMessage)
          }
          state.request_id = Some(request_id)
          state.header = Some(header)
          state.decoder = Some(@protocol.SubgroupDecoder::new(header))
          state.buffer.consume(consumed)
          state.pending_frame_length = None
          self.note_request_object_stream_opened(request_id)
        }
      }
    }
    Some(_) => ()
  }
  let request_id = state.request_id.unwrap()
  let header = state.header.unwrap()
  let decoder = state.decoder.unwrap()
  let frames : Array[@protocol.SubgroupFrame] = []
  while true {
    if state.buffer.is_empty() {
      break
    }
    let frame_length : Int32 = match state.pending_frame_length {
      Some(length) =>
        if state.buffer.length() < length {
          break
        } else {
          length
        }
      None =>
        match scan_subgroup_frame(state.buffer, header.has_properties) {
          FrameScanReady(scan) =>
            if state.buffer.length() >= scan.total_length {
              scan.total_length
            } else {
              match
                decoder.decode_next(
                  state.buffer.peek_prefix(scan.header_length),
                ) {
                Invalid(_) => return Err(Track(InvalidControlMessage))
                Complete(_, _) => return Err(Track(InvalidControlMessage))
                Incomplete => {
                  state.pending_frame_length = Some(scan.total_length)
                  break
                }
              }
            }
          FrameScanIncomplete(validation_length) => {
            if validation_length > 0 {
              match
                decoder.decode_next(state.buffer.peek_prefix(validation_length)) {
                Invalid(_) => return Err(Track(InvalidControlMessage))
                Complete(_, _) => return Err(Track(InvalidControlMessage))
                Incomplete => ()
              }
            }
            break
          }
        }
    }
    let frame_bytes = state.buffer.peek_prefix(frame_length)
    match decoder.decode_next(frame_bytes) {
      Incomplete => break
      Invalid(_) => return Err(Track(InvalidControlMessage))
      Complete(frame, consumed) => {
        state.buffer.consume(consumed)
        state.pending_frame_length = None
        frames.push(frame)
      }
    }
  }
  if frames.is_empty() {
    Ok([])
  } else {
    let request = self.requests.get(request_id).unwrap()
    if request.can_receive_object_data() {
      self.emit_notice(
        ObjectReceived(request_id, request.track, header, frames),
      )
    }
    Ok([])
  }
}

///|
fn Session::receive_object_datagram(
  self : Session,
  bytes : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  let datagram = match @protocol.decode_datagram(bytes) {
    Complete(Object(value), consumed) =>
      if consumed == bytes.length() {
        value
      } else {
        return Err(UnexpectedMessage)
      }
    Complete(Padding, consumed) =>
      if consumed == bytes.length() {
        return Ok([])
      } else {
        return Err(UnexpectedMessage)
      }
    _ => return Err(UnexpectedMessage)
  }
  guard self.aliases.get(TrackAlias(datagram.track_alias)) is Some(request_id) else {
    return Ok([])
  }
  let request = self.requests.get(request_id).unwrap()
  if !request.can_receive_object_data() {
    return Ok([])
  }
  self.emit_notice(ObjectDatagramReceived(request_id, request.track, datagram))
  Ok([])
}

///|
/// Ask the adapter to open an object stream for an accepted subscription,
/// whether this endpoint accepted an inbound SUBSCRIBE or sent a PUBLISH.
pub fn Session::open_object_stream(
  self : Session,
  subscription_stream : StreamId,
  header : @protocol.SubgroupHeader,
) -> Result[Array[SessionAction], SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let publisher_request_id = match
    self.request_stream_routes.get(subscription_stream) {
    Some(InboundSubscription(_)) => {
      let inbound = self.inbound_subscriptions.get(subscription_stream).unwrap()
      if !inbound.state.is_accepted() {
        return Err(SubscriptionNotAccepted)
      }
      inbound.publisher_request_id
    }
    Some(TrackResponse(request_id)) => {
      let request = self.requests.get(request_id).unwrap()
      if request.kind != Publishing ||
        !request.is_accepted() ||
        request.is_terminal() {
        return Err(SubscriptionNotAccepted)
      }
      request_id
    }
    Some(PublicationResponse(request_id)) => {
      let request = self.requests.get(request_id).unwrap()
      if request.kind != Publishing ||
        !request.is_accepted() ||
        request.is_terminal() {
        return Err(SubscriptionNotAccepted)
      }
      request_id
    }
    Some(_) => return Err(UnknownStream)
    None => return Err(UnknownStream)
  }
  let publisher_request = self.requests.get(publisher_request_id).unwrap()
  if !self.subscription_is_active(subscription_stream) {
    return Err(SubscriptionNotAccepted)
  }
  if TrackAlias(header.track_alias) != publisher_request.track_alias.unwrap() {
    return Err(Track(AliasMismatch))
  }
  if !self.stream_committed_supported {
    return Err(DeliveryTimeoutUnsupported)
  }
  if self.delivery_timeout(subscription_stream, 0x06UL) != 0UL &&
    (!self.stream_committed_supported || !self.abort_after_fin_supported) {
    return Err(DeliveryTimeoutUnsupported)
  }
  let token = ObjectStreamToken(self.next_object_token)
  self.next_object_token = token.to_uint64() + 1UL
  self.pending_object_streams[token] = {
    subscription_stream,
    header,
    cancelled_error_code: None,
    finish_requested: false,
    finish_time_ms: None,
  }
  Ok(self.finish_actions([OpenStream(Unidirectional, Object(token))]))
}

///|
/// Encode and send an Object on an open outgoing Subgroup stream. Timed
/// operations read the session clock source; raw Sans-I/O sessions without
/// one need a fresh Clock event immediately before this operation.
pub fn Session::send_object(
  self : Session,
  stream : StreamId,
  frame : @protocol.SubgroupFrame,
) -> Result[Array[SessionAction], SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  guard self.outgoing_object_streams.get(stream) is Some(outgoing) else {
    return Err(UnknownStream)
  }
  if !self.subscription_is_active(outgoing.subscription_stream) {
    return Err(SubscriptionNotAccepted)
  }
  if outgoing.finishing || outgoing.partial_object is Some(_) {
    return Err(UnexpectedMessage)
  }
  let subscription = self.published_subscriptions
    .get(outgoing.subscription_stream)
    .unwrap()
  let subgroup_id = outgoing_subgroup_id(
    outgoing.header,
    outgoing.resolved_subgroup_id,
    frame.object_id,
  )
  if !subscription_allows_object(
      subscription.resolved_filter,
      subscription.resolved_range_filters,
      outgoing.header.group_id,
      frame.object_id,
      subgroup_id,
      outgoing.header.publisher_priority,
      frame.properties,
    ) {
    return Err(SubscriptionNotAccepted)
  }
  if outgoing.resolved_subgroup_id is None {
    outgoing.resolved_subgroup_id = subgroup_id
  }
  match self.ensure_delivery_clock(outgoing.subscription_stream) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let now_ms = self.current_time()
  let bytes = match encode_outgoing_object(outgoing, frame) {
    Ok(value) => value
    Err(error) => return Err(Track(error))
  }
  let publisher_request_id = self
    .publisher_request_for_subscription(outgoing.subscription_stream)
    .unwrap()
  self.note_published_location(
    publisher_request_id,
    outgoing.header.group_id,
    frame.object_id,
  )
  outgoing.pending_send_count = outgoing.pending_send_count + 1UL
  Ok(
    self.finish_actions([
      self.object_chunk_action(
        stream,
        outgoing.subscription_stream,
        bytes,
        now_ms,
      ),
    ]),
  )
}

///|
/// Send one Object Datagram for an active local or peer subscription. Returns
/// the token identifying this send; `DatagramQueued` and
/// `DatagramLocalWriteFailed` notices refer to the same token.
pub fn Session::send_object_datagram(
  self : Session,
  subscription_stream : StreamId,
  datagram : @protocol.ObjectDatagram,
) -> Result[(DatagramToken, Array[SessionAction]), SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if !self.subscription_is_active(subscription_stream) {
    return Err(SubscriptionNotAccepted)
  }
  let publisher_request_id = match
    self.request_stream_routes.get(subscription_stream) {
    Some(InboundSubscription(_)) => {
      let inbound = self.inbound_subscriptions.get(subscription_stream).unwrap()
      if !inbound.state.is_accepted() {
        return Err(SubscriptionNotAccepted)
      }
      inbound.publisher_request_id
    }
    Some(TrackResponse(request_id)) => {
      let request = self.requests.get(request_id).unwrap()
      if request.kind != Publishing ||
        !request.is_accepted() ||
        request.is_terminal() {
        return Err(SubscriptionNotAccepted)
      }
      request_id
    }
    Some(PublicationResponse(request_id)) => {
      let request = self.requests.get(request_id).unwrap()
      if request.kind != Publishing ||
        !request.is_accepted() ||
        request.is_terminal() {
        return Err(SubscriptionNotAccepted)
      }
      request_id
    }
    Some(_) => return Err(UnknownStream)
    None => return Err(UnknownStream)
  }
  let publisher = self.requests.get(publisher_request_id).unwrap()
  if TrackAlias(datagram.track_alias) != publisher.track_alias.unwrap() {
    return Err(Track(AliasMismatch))
  }
  let subscription = self.published_subscriptions
    .get(subscription_stream)
    .unwrap()
  if !subscription_allows_object(
      subscription.resolved_filter,
      subscription.resolved_range_filters,
      datagram.group_id,
      datagram.object_id,
      None,
      datagram.publisher_priority,
      datagram.properties,
    ) {
    return Err(SubscriptionNotAccepted)
  }
  let bytes = match @protocol.encode_object_datagram(datagram) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  if !self.datagram_send_enabled {
    return Err(DatagramSendUnavailable)
  }
  if bytes.length() > self.max_datagram_length {
    return Err(DatagramTooLarge(bytes.length(), self.max_datagram_length))
  }
  match self.ensure_delivery_clock(subscription_stream) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let now_ms = self.current_time()
  self.note_published_location(
    publisher_request_id,
    datagram.group_id,
    datagram.object_id,
  )
  let token = DatagramToken(self.next_datagram_token)
  self.next_datagram_token = token.to_uint64() + 1UL
  self.emit_notice(DatagramQueued(token))
  Ok(
    (
      token,
      self.finish_actions([
        self.object_datagram_action(token, subscription_stream, bytes, now_ms),
      ]),
    ),
  )
}

///|
/// Send one Object Datagram to every active forwarding subscription of a
/// published track. The Track Alias is rewritten for each subscription; a
/// subscription that does not forward or whose filter excludes the Object is
/// skipped. Returns the tokens for the Datagrams that were queued; the token
/// list is empty when every subscription is skipped.
pub fn Session::send_object_datagram_for_track(
  self : Session,
  track : @protocol.TrackName,
  datagram : @protocol.ObjectDatagram,
) -> Result[(Array[DatagramToken], Array[SessionAction]), SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let mut publisher_request_id : RequestId? = None
  for (request_id, request) in self.requests {
    if request.kind == Publishing &&
      request.is_accepted() &&
      !request.is_terminal() &&
      request.track == track {
      publisher_request_id = Some(request_id)
    }
  }
  guard publisher_request_id is Some(publisher_request_id) else {
    return Err(UnknownRequest)
  }
  let publisher = self.requests.get(publisher_request_id).unwrap()
  guard publisher.track_alias is Some(base_alias) else {
    return Err(UnknownRequest)
  }
  if !self.datagram_send_enabled {
    return Err(DatagramSendUnavailable)
  }
  let probe = match
    @protocol.encode_object_datagram({
      ..datagram,
      track_alias: base_alias.to_uint64(),
    }) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  if probe.length() > self.max_datagram_length {
    return Err(DatagramTooLarge(probe.length(), self.max_datagram_length))
  }
  let tokens : Array[DatagramToken] = []
  let actions : Array[SessionAction] = []
  let queued_notices : Array[SessionNotice] = []
  let now_ms = self.current_time()
  for (subscription_stream, subscription) in self.published_subscriptions {
    // The local PUBLISH request also has a published_subscriptions entry; it
    // is the publisher's own state, not a peer subscription.
    guard self.request_stream_routes.get(subscription_stream)
      is Some(InboundSubscription(_)) else {
      continue
    }
    let inbound = self.inbound_subscriptions.get(subscription_stream).unwrap()
    if inbound.publisher_request_id != publisher_request_id ||
      !self.subscription_is_active(subscription_stream) ||
      !subscription_forward(subscription.parameters) ||
      !subscription_allows_object(
        subscription.resolved_filter,
        subscription.resolved_range_filters,
        datagram.group_id,
        datagram.object_id,
        None,
        datagram.publisher_priority,
        datagram.properties,
      ) {
      continue
    }
    match self.ensure_delivery_clock(subscription_stream) {
      Ok(_) => ()
      Err(error) => return Err(error)
    }
    let track_alias = self
      .subscription_publisher_alias(subscription_stream)
      .unwrap_or(base_alias)
    let bytes = match
      @protocol.encode_object_datagram({
        ..datagram,
        track_alias: track_alias.to_uint64(),
      }) {
      Ok(value) => value
      Err(error) => return Err(Encoding(error))
    }
    if bytes.length() > self.max_datagram_length {
      return Err(DatagramTooLarge(bytes.length(), self.max_datagram_length))
    }
    let token = DatagramToken(self.next_datagram_token)
    self.next_datagram_token = token.to_uint64() + 1UL
    tokens.push(token)
    actions.push(
      self.object_datagram_action(token, subscription_stream, bytes, now_ms),
    )
    queued_notices.push(DatagramQueued(token))
  }
  self.note_published_location(
    publisher_request_id,
    datagram.group_id,
    datagram.object_id,
  )
  for notice in queued_notices {
    self.emit_notice(notice)
  }
  Ok((tokens, self.finish_actions(actions)))
}

///|
fn Session::subscription_publisher_alias(
  self : Session,
  subscription_stream : StreamId,
) -> TrackAlias? {
  guard self.publisher_request_for_subscription(subscription_stream)
    is Some(publisher_request_id) else {
    return None
  }
  match self.requests.get(publisher_request_id) {
    Some(request) => request.track_alias
    None => None
  }
}

///|
fn Session::note_published_location(
  self : Session,
  publisher_request_id : RequestId,
  group_id : UInt64,
  object_id : UInt64,
) -> Unit {
  match self.largest_published_locations.get(publisher_request_id) {
    Some((previous_group, previous_object)) if previous_group > group_id ||
      (previous_group == group_id && previous_object >= object_id) => ()
    _ =>
      self.largest_published_locations[publisher_request_id] = (
        group_id, object_id,
      )
  }
  for (stream, subscription) in self.published_subscriptions {
    let matches_publisher = match self.request_stream_routes.get(stream) {
      Some(InboundSubscription(_)) =>
        self.inbound_subscriptions.get(stream).unwrap().publisher_request_id ==
        publisher_request_id
      _ => subscription.request_id == publisher_request_id
    }
    if matches_publisher &&
      subscription.joining_location is None &&
      subscription_forward(subscription.parameters) {
      subscription.joining_location = Some({
        group: group_id,
        object: object_id,
      })
    }
  }
}

///|
/// Finish an outgoing Subgroup stream after all of its Objects have been sent.
/// The Subgroup timer starts at the fresh session clock time; raw Sans-I/O
/// sessions without a clock source need a fresh Clock immediately beforehand.
pub fn Session::finish_object_stream(
  self : Session,
  stream : StreamId,
) -> Result[Array[SessionAction], SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  guard self.outgoing_object_streams.get(stream) is Some(outgoing) else {
    return Err(UnknownStream)
  }
  if outgoing.finishing || outgoing.partial_object is Some(_) {
    return Err(UnexpectedMessage)
  }
  if self.delivery_timeout(outgoing.subscription_stream, 0x06UL) != 0UL &&
    (!self.stream_committed_supported || !self.abort_after_fin_supported) {
    return Err(DeliveryTimeoutUnsupported)
  }
  match self.ensure_delivery_clock(outgoing.subscription_stream) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let now_ms = self.current_time()
  outgoing.finishing = true
  outgoing.delivery_deadline_ms = self.subgroup_deadline(
    outgoing.subscription_stream,
    now_ms,
  )
  outgoing.pending_send_count = outgoing.pending_send_count + 1UL
  Ok(self.finish_actions([SendFin(stream, b"")]))
}

///|
/// Send PUBLISH_DONE after all object streams for this subscription finish.
pub fn Session::publish_done(
  self : Session,
  subscription_stream : StreamId,
  code : UInt64,
  reason : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let (request_id, local_publish) = match
    self.request_stream_routes.get(subscription_stream) {
    Some(InboundSubscription(_)) => {
      let inbound = self.inbound_subscriptions.get(subscription_stream).unwrap()
      if !inbound.state.is_accepted() {
        return Err(SubscriptionNotAccepted)
      }
      (inbound.request_id, false)
    }
    Some(TrackResponse(request_id)) => {
      let request = self.requests.get(request_id).unwrap()
      if request.kind != Publishing ||
        !request.is_accepted() ||
        request.is_terminal() {
        return Err(SubscriptionNotAccepted)
      }
      (request_id, true)
    }
    Some(PublicationResponse(request_id)) => {
      let request = self.requests.get(request_id).unwrap()
      if request.kind != Publishing ||
        !request.is_accepted() ||
        request.is_terminal() {
        return Err(SubscriptionNotAccepted)
      }
      (request_id, true)
    }
    Some(_) => return Err(UnknownStream)
    None => return Err(UnknownStream)
  }
  guard self.published_subscriptions.get(subscription_stream)
    is Some(subscription) else {
    return Err(UnexpectedMessage)
  }
  if !subscription.pending_updates.is_empty() {
    return Err(RequestUpdatePending)
  }
  let mut fill_open = false
  for (_, fetch) in self.fetches {
    if fetch.fill &&
      fetch.fill_owner == Some(subscription.request_id) &&
      !fetch.state.is_terminal() {
      fill_open = true
    }
  }
  if subscription.open_stream_count != 0UL ||
    fill_open ||
    self.has_pending_object_streams(subscription_stream) {
    return Err(Track(ObjectStreamsStillOpen))
  }
  let message = @protocol.PublishDoneMessage::{
    code,
    stream_count: subscription.opened_stream_count,
    reason,
  }
  let bytes = match @protocol.encode_publish_done(message) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  if local_publish {
    let request = self.requests.get(request_id).unwrap()
    request.mark_terminal()
  } else {
    let inbound = self.inbound_subscriptions.get(subscription_stream).unwrap()
    inbound.state = Terminal
  }
  self.note_request_local_fin(subscription_stream)
  self.emit_notice(PublishDone(request_id, message))
  let fill_actions = self.remove_fill_fetches(subscription.request_id, 0UL)
  Ok(self.finish_actions(fill_actions + [SendFin(subscription_stream, bytes)]))
}
