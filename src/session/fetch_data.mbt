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
            self.streams.set_stream_kind(stream, Discarded)
            return Ok([])
          }
          None => return Err(UnknownRequest)
        }
      }
  }
  if fetch.core.lifetime.cancelled || fetch.core.state.is_terminal() {
    self.streams.set_stream_kind(stream, Discarded)
    return Ok([])
  }
  if fetch.fill {
    let request = match self.requests.track_request(fetch.drain_owner()) {
      Some(request) => request
      None => {
        self.streams.set_stream_kind(stream, Discarded)
        return Ok([])
      }
    }
    let active = !request.core.lifetime.cancelled &&
      (!request.is_terminal() || request.object_drain.has_pending_done())
    if !active {
      self.streams.set_stream_kind(stream, Discarded)
      return Ok([])
    }
    if !request.object_drain.can_observe_stream() {
      self.streams.set_stream_kind(stream, Discarded)
      return Ok([
        StopReceiving(stream, @protocol.session_error_protocol_violation),
      ])
    }
  }
  if fetch.data_finished ||
    self.streams.inbound_fetch_request_stream(request_id) is Some(_) ||
    fetch.data_stream is Some(_) {
    return Err(DuplicateRequestId)
  }
  fetch.data_stream = Some(stream)
  if fetch.fill && fetch.locally_initiated {
    match self.note_request_object_stream_opened(fetch.drain_owner()) {
      Ok(_) => ()
      Err(error) => return Err(error)
    }
  }
  let decoder = @protocol.FetchDataDecoder::new(self.fetch_group_order(fetch))
  self.streams.set_inbound_fetch(
    stream,
    {
      request_id,
      pending_frame_length: None,
      pending_header_validation_length: None,
      pending_scan_length: None,
      decoder: Some(decoder),
    },
    self.buffer_counter,
  )
  self.link_fetch_stream(request_id, stream)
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
    self.streams.outgoing_fetch(stream) is Some(_) {
    return Err(DuplicateStream)
  }
  fetch.data_stream = Some(stream)
  self.streams.set_outgoing_fetch(stream, {
    request_id,
    encoder: @protocol.FetchDataEncoder::new(self.fetch_group_order(fetch)),
    finishing: false,
  })
  self.link_fetch_stream(request_id, stream)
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
  guard self.streams.inbound_fetch(stream) is Some(inbound) else {
    return Err(UnknownStream)
  }
  let fetch = match self.requests.fetch_record(inbound.request_id) {
    Some(value) => value
    None => {
      self.release_inbound_fetch_stream(stream)
      return Ok([])
    }
  }
  if fetch.core.lifetime.cancelled || fetch.core.state.is_terminal() {
    self.clear_fetch_data_stream(fetch, stream, false)
    return Ok([])
  }
  if self.streams.has_inbound_buffer(stream) || inbound.decoder is None {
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
  guard self.streams.inbound_fetch(stream) is Some(inbound) else {
    return Err(UnknownStream)
  }
  let fetch = match self.requests.fetch_record(inbound.request_id) {
    Some(value) => value
    None => {
      self.release_inbound_fetch_stream(stream)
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
fn Session::process_inbound_fetch_data_for_stream(
  self : Session,
  stream : StreamId,
) -> Result[Array[SessionAction], SessionError] {
  guard self.streams.inbound_fetch(stream) is Some(data) else { return Ok([]) }
  let fetch = match self.requests.fetch_record(data.request_id) {
    Some(value) => value
    None => return Ok([])
  }
  if fetch.core.lifetime.cancelled || fetch.core.state.is_terminal() {
    return Ok([])
  }
  self.process_inbound_fetch_data(stream, data, fetch)
}

///|
fn Session::receive_fetch_data(
  self : Session,
  stream : StreamId,
  bytes : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  guard self.streams.inbound_fetch(stream) is Some(data) else {
    return Err(UnknownStream)
  }
  let fetch = match self.requests.fetch_record(data.request_id) {
    Some(value) => value
    None => {
      self.release_inbound_fetch_stream(stream)
      return Ok([])
    }
  }
  if fetch.core.lifetime.cancelled || fetch.core.state.is_terminal() {
    return Ok([])
  }
  let buffer = self.streams.ensure_buffer(stream, self.buffer_counter)
  if buffer_limit_exceeded(
      buffer.length(),
      bytes.length(),
      self.config.fetch_data_buffer_limit,
    ) {
    return Err(BufferLimitExceeded)
  }
  match self.ensure_session_buffer_budget(bytes.length()) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  buffer.append(bytes)
  self.process_inbound_fetch_data(stream, data, fetch)
}

///|
fn Session::process_inbound_fetch_data(
  self : Session,
  stream : StreamId,
  data : InboundFetchDataStream,
  fetch : ClientFetch,
) -> Result[Array[SessionAction], SessionError] {
  let buffer = self.streams.ensure_buffer(stream, self.buffer_counter)
  let actions : Array[SessionAction] = []
  while true {
    if buffer.is_empty() {
      return Ok(actions)
    }
    let decoder = match data.decoder {
      Some(decoder) => decoder
      None => return Ok(actions)
    }
    let (frame_length, frame_header_validation_length) : (Int32, Int32) = match
      data.pending_frame_length {
      Some(length) => {
        if buffer.length() < length {
          return Ok(actions)
        }
        (length, data.pending_header_validation_length.unwrap_or(length))
      }
      None => {
        match data.pending_scan_length {
          Some(needed) if buffer.length() < needed => return Ok(actions)
          _ => ()
        }
        match scan_fetch_data_frame(buffer) {
          FrameScanReady(scan) =>
            if buffer.length() >= scan.total_length {
              data.pending_scan_length = None
              (scan.total_length, scan.header_validation_length)
            } else {
              match
                decoder.decode_next_view(
                  buffer.peek_prefix_view(scan.header_validation_length),
                ) {
                Invalid(error) =>
                  match
                    self.fetch_object_properties_decode_malformed(fetch, error) {
                    Some(more) => {
                      data.pending_scan_length = None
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
                  data.pending_scan_length = None
                  return Ok(actions)
                }
              }
            }
          FrameScanIncomplete(needed) => {
            data.pending_scan_length = Some(needed)
            let validation_length = buffer.length()
            if validation_length > 0 {
              match
                decoder.decode_next_view(
                  buffer.peek_prefix_view(validation_length),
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
          FrameScanInvalid(error) => {
            data.pending_scan_length = None
            match self.fetch_object_properties_decode_malformed(fetch, error) {
              Some(more) => {
                actions.append(more)
                return Ok(actions)
              }
              None => return Err(Decode(error))
            }
          }
        }
      }
    }
    let decoded = match buffer.peek_contiguous_view(0, frame_length) {
      Some(view) => decoder.decode_next_view(view)
      None =>
        if frame_header_validation_length < frame_length {
          let header_view = buffer.peek_prefix_view(
            frame_header_validation_length,
          )
          let payload = buffer.peek_range(
            frame_header_validation_length,
            frame_length - frame_header_validation_length,
          )
          decoder.decode_next_with_payload(header_view, payload)
        } else {
          decoder.decode_next_view(buffer.peek_prefix_view(frame_length))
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
        buffer.consume(consumed)
        data.pending_frame_length = None
        data.pending_header_validation_length = None
        data.pending_scan_length = None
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
