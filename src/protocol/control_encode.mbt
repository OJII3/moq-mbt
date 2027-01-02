///|
fn begin_control_frame(writer : ByteWriter, kind : UInt64) -> Int32 {
  writer.write_vi64(kind)
  let length_offset = writer.length()
  for _ in 0..<control_frame_length_bytes {
    writer.write_byte(b'\x00')
  }
  length_offset
}

///|
fn finish_control_frame(
  writer : ByteWriter,
  length_offset : Int32,
  limits : CodecLimits,
) -> Result[Unit, EncodeError] {
  let payload_length = writer.length() -
    length_offset -
    control_frame_length_bytes
  if payload_length > control_frame_payload_limit(limits) {
    return Err(EncodeError::new(MessageTooLarge))
  }
  writer.set_u16_be(length_offset, payload_length)
  Ok(())
}

///|
fn write_subscribe_fields(
  writer : ByteWriter,
  kind : UInt64,
  message : SubscribeMessage,
  limits : CodecLimits,
) -> Result[Unit, EncodeError] {
  let length_offset = begin_control_frame(writer, kind)
  writer.write_vi64(message.request_id)
  match write_track_name(writer, message.track, limits) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match write_parameters(writer, message.parameters, limits) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  finish_control_frame(writer, length_offset, limits)
}

///|
fn write_namespace_request_fields(
  writer : ByteWriter,
  kind : UInt64,
  message : NamespaceRequestMessage,
  limits : CodecLimits,
) -> Result[Unit, EncodeError] {
  let length_offset = begin_control_frame(writer, kind)
  writer.write_vi64(message.request_id)
  match write_namespace(writer, message.track_namespace, limits) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match write_parameters(writer, message.parameters, limits) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  finish_control_frame(writer, length_offset, limits)
}

///|
fn write_namespace_suffix_fields(
  writer : ByteWriter,
  kind : UInt64,
  message : NamespaceSuffixMessage,
  limits : CodecLimits,
) -> Result[Unit, EncodeError] {
  let length_offset = begin_control_frame(writer, kind)
  match write_namespace(writer, message.track_namespace, limits) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  finish_control_frame(writer, length_offset, limits)
}

///|
fn write_request_ok_fields(
  writer : ByteWriter,
  message : RequestOkMessage,
  context : RequestOkContext,
  limits : CodecLimits,
) -> Result[Unit, EncodeError] {
  match validate_request_ok(message, context) {
    Ok(_) => ()
    Err(error) => return Err(EncodeError::new(error))
  }
  match validate_object_properties(message.properties, limits) {
    Ok(_) => ()
    Err(error) => return Err(EncodeError::from_decode(error))
  }
  let length_offset = begin_control_frame(writer, message_request_ok)
  match write_parameters(writer, message.parameters, limits) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  writer.write_bytes(message.properties)
  finish_control_frame(writer, length_offset, limits)
}

///|
fn write_control_message(
  writer : ByteWriter,
  message : ControlMessage,
  context : ControlStreamContext,
  limits : CodecLimits,
) -> Result[Unit, EncodeError] {
  match message {
    Subscribe(value) => {
      if context == ControlStream {
        return Err(EncodeError::new(MalformedControlMessage))
      }
      match validate_parameters_scope(value.parameters, ScopeSubscribe) {
        Ok(_) => ()
        Err(error) => return Err(EncodeError::new(error))
      }
      write_subscribe_fields(writer, message_subscribe, value, limits)
    }
    TrackStatus(value) => {
      if context == ControlStream {
        return Err(EncodeError::new(MalformedControlMessage))
      }
      match validate_parameters_scope(value.parameters, ScopeTrackStatus) {
        Ok(_) => ()
        Err(error) => return Err(EncodeError::new(error))
      }
      write_subscribe_fields(writer, message_track_status, value, limits)
    }
    Publish(value) => {
      if context == ControlStream {
        return Err(EncodeError::new(MalformedControlMessage))
      }
      match validate_parameters_scope(value.parameters, ScopePublish) {
        Ok(_) => ()
        Err(error) => return Err(EncodeError::new(error))
      }
      match validate_object_properties(value.properties, limits) {
        Ok(_) => ()
        Err(error) => return Err(EncodeError::from_decode(error))
      }
      let length_offset = begin_control_frame(writer, message_publish)
      writer.write_vi64(value.request_id)
      match write_track_name(writer, value.track, limits) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      writer.write_vi64(value.track_alias)
      match write_parameters(writer, value.parameters, limits) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      writer.write_bytes(value.properties)
      finish_control_frame(writer, length_offset, limits)
    }
    SubscribeOk(value) => {
      if context == ControlStream {
        return Err(EncodeError::new(MalformedControlMessage))
      }
      match validate_parameters_scope(value.parameters, ScopeSubscribeOk) {
        Ok(_) => ()
        Err(error) => return Err(EncodeError::new(error))
      }
      match validate_object_properties(value.properties, limits) {
        Ok(_) => ()
        Err(error) => return Err(EncodeError::from_decode(error))
      }
      let length_offset = begin_control_frame(writer, message_subscribe_ok)
      writer.write_vi64(value.track_alias)
      match write_parameters(writer, value.parameters, limits) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      writer.write_bytes(value.properties)
      finish_control_frame(writer, length_offset, limits)
    }
    RequestOk(message) => {
      let response_context = match context {
        RequestStreamFor(request_context) => Some(request_context)
        FetchRequestStream => Some(FetchUpdate)
        ControlStream | RequestStream =>
          return Err(EncodeError::new(MalformedControlMessage))
        AnyStream => None
      }
      match response_context {
        Some(request_context) =>
          write_request_ok_fields(writer, message, request_context, limits)
        None => {
          match validate_request_ok_any_stream(message) {
            Ok(_) => ()
            Err(error) => return Err(EncodeError::new(error))
          }
          match validate_object_properties(message.properties, limits) {
            Ok(_) => ()
            Err(error) => return Err(EncodeError::from_decode(error))
          }
          let length_offset = begin_control_frame(writer, message_request_ok)
          match write_parameters(writer, message.parameters, limits) {
            Ok(_) => ()
            Err(error) => return Err(error)
          }
          writer.write_bytes(message.properties)
          finish_control_frame(writer, length_offset, limits)
        }
      }
    }
    RequestUpdate(value) => {
      if context == ControlStream {
        return Err(EncodeError::new(MalformedControlMessage))
      }
      let scope : ParameterScope = if context == FetchRequestStream {
        ScopeFetchUpdate
      } else {
        ScopeRequestUpdate
      }
      match validate_parameters_scope(value.parameters, scope) {
        Ok(_) => ()
        Err(error) => return Err(EncodeError::new(error))
      }
      let length_offset = begin_control_frame(writer, message_request_update)
      writer.write_vi64(value.request_id)
      match write_parameters(writer, value.parameters, limits) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      finish_control_frame(writer, length_offset, limits)
    }
    Fetch(value) => {
      if context == ControlStream {
        return Err(EncodeError::new(MalformedControlMessage))
      }
      match validate_parameters_scope(value.parameters, ScopeFetch) {
        Ok(_) => ()
        Err(error) => return Err(EncodeError::new(error))
      }
      let length_offset = begin_control_frame(writer, message_fetch)
      writer.write_vi64(value.request_id)
      match write_track_name(writer, value.track, limits) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      match write_parameters(writer, value.parameters, limits) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      finish_control_frame(writer, length_offset, limits)
    }
    FetchOk(value) => {
      match context {
        AnyStream | FetchRequestStream => ()
        ControlStream | RequestStream | RequestStreamFor(_) =>
          return Err(EncodeError::new(MalformedControlMessage))
      }
      if value.end_of_track > 1 {
        return Err(EncodeError::new(InvalidEndOfTrack))
      }
      match validate_parameters_scope(value.parameters, ScopeFetchOk) {
        Ok(_) => ()
        Err(error) => return Err(EncodeError::new(error))
      }
      match validate_object_properties(value.track_properties, limits) {
        Ok(_) => ()
        Err(error) => return Err(EncodeError::from_decode(error))
      }
      let length_offset = begin_control_frame(writer, message_fetch_ok)
      writer.write_byte(value.end_of_track)
      writer.write_vi64(value.end_location.group)
      writer.write_vi64(value.end_location.object)
      match write_parameters(writer, value.parameters, limits) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      writer.write_bytes(value.track_properties)
      finish_control_frame(writer, length_offset, limits)
    }
    GoAway(value) => {
      if !goaway_uri_valid(value.uri, limits~) {
        return Err(EncodeError::new(InvalidGoAwayUri))
      }
      let length_offset = begin_control_frame(writer, message_goaway)
      writer.write_vi64(value.uri.length().to_uint64())
      writer.write_bytes(value.uri)
      writer.write_vi64(value.timeout_ms)
      finish_control_frame(writer, length_offset, limits)
    }
    RequestError(value) => {
      if context == ControlStream {
        return Err(EncodeError::new(MalformedControlMessage))
      }
      if value.reason.length() > reason_length_limit(limits) {
        return Err(EncodeError::new(MalformedControlMessage))
      }
      if value.code != request_error_redirect && !value.redirect.is_empty() {
        return Err(EncodeError::new(MalformedControlMessage))
      }
      let length_offset = begin_control_frame(writer, message_request_error)
      writer.write_vi64(value.code)
      writer.write_vi64(value.retry_interval)
      writer.write_vi64(value.reason.length().to_uint64())
      writer.write_bytes(value.reason)
      writer.write_bytes(value.redirect)
      finish_control_frame(writer, length_offset, limits)
    }
    PublishDone(value) => {
      if context == ControlStream {
        return Err(EncodeError::new(MalformedControlMessage))
      }
      if value.reason.length() > reason_length_limit(limits) {
        return Err(EncodeError::new(MalformedControlMessage))
      }
      let length_offset = begin_control_frame(writer, message_publish_done)
      writer.write_vi64(value.code)
      writer.write_vi64(value.stream_count)
      writer.write_vi64(value.reason.length().to_uint64())
      writer.write_bytes(value.reason)
      finish_control_frame(writer, length_offset, limits)
    }
    PublishNamespace(value) => {
      if context == ControlStream {
        return Err(EncodeError::new(MalformedControlMessage))
      }
      match validate_parameters_scope(value.parameters, ScopeNamespaceRequest) {
        Ok(_) => ()
        Err(error) => return Err(EncodeError::new(error))
      }
      write_namespace_request_fields(
        writer, message_publish_namespace, value, limits,
      )
    }
    SubscribeNamespace(value) => {
      if context == ControlStream {
        return Err(EncodeError::new(MalformedControlMessage))
      }
      match validate_parameters_scope(value.parameters, ScopeNamespaceRequest) {
        Ok(_) => ()
        Err(error) => return Err(EncodeError::new(error))
      }
      write_namespace_request_fields(
        writer, message_subscribe_namespace, value, limits,
      )
    }
    SubscribeTracks(value) => {
      if context == ControlStream {
        return Err(EncodeError::new(MalformedControlMessage))
      }
      match validate_parameters_scope(value.parameters, ScopeSubscribeTracks) {
        Ok(_) => ()
        Err(error) => return Err(EncodeError::new(error))
      }
      write_namespace_request_fields(
        writer, message_subscribe_tracks, value, limits,
      )
    }
    Namespace(value) => {
      if context == ControlStream {
        return Err(EncodeError::new(MalformedControlMessage))
      }
      write_namespace_suffix_fields(writer, message_namespace, value, limits)
    }
    NamespaceDone(value) => {
      if context == ControlStream {
        return Err(EncodeError::new(MalformedControlMessage))
      }
      write_namespace_suffix_fields(
        writer, message_namespace_done, value, limits,
      )
    }
    PublishSkipped(value) => {
      if context == ControlStream {
        return Err(EncodeError::new(MalformedControlMessage))
      }
      let length_offset = begin_control_frame(writer, message_publish_skipped)
      match write_namespace(writer, value.track_namespace_suffix, limits) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      match write_track_name_bytes(writer, value.track_name, limits) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      finish_control_frame(writer, length_offset, limits)
    }
    PublishStateNotify(value) => {
      if context == ControlStream {
        return Err(EncodeError::new(MalformedControlMessage))
      }
      match
        validate_parameters_scope(value.parameters, ScopePublishStateNotify) {
        Ok(_) => ()
        Err(error) => return Err(EncodeError::new(error))
      }
      let length_offset = begin_control_frame(
        writer, message_publish_state_notify,
      )
      match write_parameters(writer, value.parameters, limits) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      finish_control_frame(writer, length_offset, limits)
    }
  }
}

///|
/// `context` selects message placement and the parameter scope for REQUEST_OK and
/// REQUEST_UPDATE, mirroring `decode_control_with_context`.
pub fn encode_control(
  message : ControlMessage,
  context : ControlStreamContext,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Bytes, EncodeError] {
  let size = match control_message_encoded_size(message, context, limits) {
    Ok(size) => size
    Err(error) => return Err(error)
  }
  let writer = ByteWriter::new(capacity=size)
  match write_control_message(writer, message, context, limits) {
    Ok(_) => Ok(writer.finish())
    Err(error) => Err(error)
  }
}

///|
fn control_message_encoded_size(
  message : ControlMessage,
  context : ControlStreamContext,
  limits : CodecLimits,
) -> Result[Int32, EncodeError] {
  let writer = ByteWriter::new_counter()
  match write_control_message(writer, message, context, limits) {
    Ok(_) => Ok(writer.length())
    Err(error) => Err(error)
  }
}

///|
#warnings("-missing_doc")
pub fn encode_subscribe(
  message : SubscribeMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Bytes, EncodeError] {
  encode_control(Subscribe(message), RequestStream, limits~)
}

///|
/// TRACK_STATUS (Draft 22 §9.13) uses SUBSCRIBE's fields without creating
/// subscription state.
pub fn encode_track_status(
  message : SubscribeMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Bytes, EncodeError] {
  encode_control(TrackStatus(message), RequestStream, limits~)
}

///|
#warnings("-missing_doc")
pub fn encode_publish(
  message : PublishMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Bytes, EncodeError] {
  encode_control(Publish(message), RequestStream, limits~)
}

///|
#warnings("-missing_doc")
pub fn encode_subscribe_ok(
  message : SubscribeOkMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Bytes, EncodeError] {
  encode_control(SubscribeOk(message), RequestStream, limits~)
}

///|
#warnings("-missing_doc")
pub fn encode_request_ok(
  message : RequestOkMessage,
  context : RequestOkContext,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Bytes, EncodeError] {
  let stream_context = match context {
    FetchUpdate => FetchRequestStream
    other => RequestStreamFor(other)
  }
  encode_control(RequestOk(message), stream_context, limits~)
}

///|
/// Encode REQUEST_UPDATE on the bidirectional request stream. The request being
/// updated is identified by that stream, so the context must not be the control
/// stream.
pub fn encode_request_update(
  message : RequestUpdateMessage,
  context : ControlStreamContext,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Bytes, EncodeError] {
  encode_control(RequestUpdate(message), context, limits~)
}

///|
#warnings("-missing_doc")
pub fn encode_fetch(
  message : FetchMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Bytes, EncodeError] {
  encode_control(Fetch(message), RequestStream, limits~)
}

///|
#warnings("-missing_doc")
pub fn encode_fetch_ok(
  message : FetchOkMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Bytes, EncodeError] {
  encode_control(FetchOk(message), FetchRequestStream, limits~)
}

///|
#warnings("-missing_doc")
pub fn encode_goaway(
  message : GoAwayMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Bytes, EncodeError] {
  encode_control(GoAway(message), AnyStream, limits~)
}

///|
/// Whether a GOAWAY New Session URI fits the Draft 22 §9.2 8,192-byte limit.
pub fn goaway_uri_valid(
  uri : Bytes,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Bool {
  uri.length() <= goaway_uri_limit(limits)
}

///|
#warnings("-missing_doc")
pub fn encode_publish_namespace(
  message : NamespaceRequestMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Bytes, EncodeError] {
  encode_control(PublishNamespace(message), RequestStream, limits~)
}

///|
#warnings("-missing_doc")
pub fn encode_subscribe_namespace(
  message : NamespaceRequestMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Bytes, EncodeError] {
  encode_control(SubscribeNamespace(message), RequestStream, limits~)
}

///|
#warnings("-missing_doc")
pub fn encode_subscribe_tracks(
  message : NamespaceRequestMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Bytes, EncodeError] {
  encode_control(SubscribeTracks(message), RequestStream, limits~)
}

///|
#warnings("-missing_doc")
pub fn encode_namespace(
  message : NamespaceSuffixMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Bytes, EncodeError] {
  encode_control(Namespace(message), RequestStream, limits~)
}

///|
#warnings("-missing_doc")
pub fn encode_namespace_done(
  message : NamespaceSuffixMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Bytes, EncodeError] {
  encode_control(NamespaceDone(message), RequestStream, limits~)
}

///|
#warnings("-missing_doc")
pub fn encode_publish_skipped(
  message : PublishSkippedMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Bytes, EncodeError] {
  encode_control(PublishSkipped(message), RequestStream, limits~)
}

///|
#warnings("-missing_doc")
pub fn encode_publish_state_notify(
  message : PublishStateNotifyMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Bytes, EncodeError] {
  encode_control(PublishStateNotify(message), RequestStream, limits~)
}

///|
#warnings("-missing_doc")
pub fn encode_request_error(
  message : RequestErrorMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Bytes, EncodeError] {
  encode_control(RequestError(message), RequestStream, limits~)
}

///|
#warnings("-missing_doc")
pub fn encode_publish_done(
  message : PublishDoneMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Bytes, EncodeError] {
  encode_control(PublishDone(message), RequestStream, limits~)
}
