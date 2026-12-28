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
) -> Result[Unit, CodecError] {
  let payload_length = writer.length() -
    length_offset -
    control_frame_length_bytes
  if payload_length > max_control_frame_payload {
    return Err(MessageTooLarge)
  }
  writer.set_u16_be(length_offset, payload_length)
  Ok(())
}

///|
fn write_subscribe_fields(
  writer : ByteWriter,
  kind : UInt64,
  message : SubscribeMessage,
) -> Result[Unit, CodecError] {
  let length_offset = begin_control_frame(writer, kind)
  writer.write_vi64(message.request_id)
  match write_track_name(writer, message.track) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match write_parameters(writer, message.parameters) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  finish_control_frame(writer, length_offset)
}

///|
fn write_namespace_request_fields(
  writer : ByteWriter,
  kind : UInt64,
  message : NamespaceRequestMessage,
) -> Result[Unit, CodecError] {
  let length_offset = begin_control_frame(writer, kind)
  writer.write_vi64(message.request_id)
  match write_namespace(writer, message.track_namespace) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match write_parameters(writer, message.parameters) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  finish_control_frame(writer, length_offset)
}

///|
fn write_namespace_suffix_fields(
  writer : ByteWriter,
  kind : UInt64,
  message : NamespaceSuffixMessage,
) -> Result[Unit, CodecError] {
  let length_offset = begin_control_frame(writer, kind)
  match write_namespace(writer, message.track_namespace) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  finish_control_frame(writer, length_offset)
}

///|
fn write_request_ok_fields(
  writer : ByteWriter,
  message : RequestOkMessage,
  context : RequestOkContext,
) -> Result[Unit, CodecError] {
  match validate_request_ok(message, context) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let length_offset = begin_control_frame(writer, message_request_ok)
  match write_parameters(writer, message.parameters) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  writer.write_bytes(message.properties)
  finish_control_frame(writer, length_offset)
}

///|
fn write_control_message(
  writer : ByteWriter,
  message : ControlMessage,
  context : ControlStreamContext,
) -> Result[Unit, CodecError] {
  match message {
    Subscribe(value) => {
      if context == ControlStream {
        return Err(MalformedControlMessage)
      }
      match validate_parameters_scope(value.parameters, Subscribe) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      write_subscribe_fields(writer, message_subscribe, value)
    }
    TrackStatus(value) => {
      if context == ControlStream {
        return Err(MalformedControlMessage)
      }
      match validate_parameters_scope(value.parameters, TrackStatus) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      write_subscribe_fields(writer, message_track_status, value)
    }
    Publish(value) => {
      if context == ControlStream {
        return Err(MalformedControlMessage)
      }
      match validate_parameters_scope(value.parameters, Publish) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      if !valid_object_properties(value.properties) {
        return Err(InvalidTrackProperties)
      }
      let length_offset = begin_control_frame(writer, message_publish)
      writer.write_vi64(value.request_id)
      match write_track_name(writer, value.track) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      writer.write_vi64(value.track_alias)
      match write_parameters(writer, value.parameters) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      writer.write_bytes(value.properties)
      finish_control_frame(writer, length_offset)
    }
    SubscribeOk(value) => {
      if context == ControlStream {
        return Err(MalformedControlMessage)
      }
      match validate_parameters_scope(value.parameters, SubscribeOk) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      if !valid_object_properties(value.properties) {
        return Err(InvalidTrackProperties)
      }
      let length_offset = begin_control_frame(writer, message_subscribe_ok)
      writer.write_vi64(value.track_alias)
      match write_parameters(writer, value.parameters) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      writer.write_bytes(value.properties)
      finish_control_frame(writer, length_offset)
    }
    RequestOk(message) => {
      let response_context = match context {
        RequestStreamFor(request_context) => Some(request_context)
        FetchRequestStream => Some(FetchUpdate)
        ControlStream | RequestStream => return Err(MalformedControlMessage)
        AnyStream => None
      }
      match response_context {
        Some(request_context) =>
          write_request_ok_fields(writer, message, request_context)
        None => {
          match validate_request_ok_any_stream(message) {
            Ok(_) => ()
            Err(error) => return Err(error)
          }
          let length_offset = begin_control_frame(writer, message_request_ok)
          match write_parameters(writer, message.parameters) {
            Ok(_) => ()
            Err(error) => return Err(error)
          }
          writer.write_bytes(message.properties)
          finish_control_frame(writer, length_offset)
        }
      }
    }
    RequestUpdate(value) => {
      if context == ControlStream {
        return Err(MalformedControlMessage)
      }
      let scope : ParameterScope = if context == FetchRequestStream {
        FetchUpdate
      } else {
        RequestUpdate
      }
      match validate_parameters_scope(value.parameters, scope) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      let length_offset = begin_control_frame(writer, message_request_update)
      writer.write_vi64(value.request_id)
      match write_parameters(writer, value.parameters) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      finish_control_frame(writer, length_offset)
    }
    Fetch(value) => {
      if context == ControlStream {
        return Err(MalformedControlMessage)
      }
      match validate_parameters_scope(value.parameters, Fetch) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      let length_offset = begin_control_frame(writer, message_fetch)
      writer.write_vi64(value.request_id)
      match write_track_name(writer, value.track) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      match write_parameters(writer, value.parameters) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      finish_control_frame(writer, length_offset)
    }
    FetchOk(value) => {
      match context {
        AnyStream | FetchRequestStream => ()
        ControlStream | RequestStream | RequestStreamFor(_) =>
          return Err(MalformedControlMessage)
      }
      if value.end_of_track > 1 {
        return Err(InvalidEndOfTrack)
      }
      match validate_parameters_scope(value.parameters, FetchOk) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      if !valid_object_properties(value.track_properties) {
        return Err(InvalidTrackProperties)
      }
      let length_offset = begin_control_frame(writer, message_fetch_ok)
      writer.write_byte(value.end_of_track)
      writer.write_vi64(value.end_location.group)
      writer.write_vi64(value.end_location.object)
      match write_parameters(writer, value.parameters) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      writer.write_bytes(value.track_properties)
      finish_control_frame(writer, length_offset)
    }
    GoAway(value) => {
      if value.uri.length() > max_goaway_uri {
        return Err(InvalidGoAwayUri)
      }
      let length_offset = begin_control_frame(writer, message_goaway)
      writer.write_vi64(value.uri.length().to_uint64())
      writer.write_bytes(value.uri)
      writer.write_vi64(value.timeout_ms)
      finish_control_frame(writer, length_offset)
    }
    RequestError(value) => {
      if context == ControlStream {
        return Err(MalformedControlMessage)
      }
      if value.reason.length() > max_reason_length {
        return Err(MalformedControlMessage)
      }
      if value.code != request_error_code_redirect && !value.redirect.is_empty() {
        return Err(MalformedControlMessage)
      }
      let length_offset = begin_control_frame(writer, message_request_error)
      writer.write_vi64(value.code)
      writer.write_vi64(value.retry_interval)
      writer.write_vi64(value.reason.length().to_uint64())
      writer.write_bytes(value.reason)
      writer.write_bytes(value.redirect)
      finish_control_frame(writer, length_offset)
    }
    PublishDone(value) => {
      if context == ControlStream {
        return Err(MalformedControlMessage)
      }
      if value.reason.length() > max_reason_length {
        return Err(MalformedControlMessage)
      }
      let length_offset = begin_control_frame(writer, message_publish_done)
      writer.write_vi64(value.code)
      writer.write_vi64(value.stream_count)
      writer.write_vi64(value.reason.length().to_uint64())
      writer.write_bytes(value.reason)
      finish_control_frame(writer, length_offset)
    }
    PublishNamespace(value) => {
      if context == ControlStream {
        return Err(MalformedControlMessage)
      }
      match validate_parameters_scope(value.parameters, NamespaceRequest) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      write_namespace_request_fields(writer, message_publish_namespace, value)
    }
    SubscribeNamespace(value) => {
      if context == ControlStream {
        return Err(MalformedControlMessage)
      }
      match validate_parameters_scope(value.parameters, NamespaceRequest) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      write_namespace_request_fields(writer, message_subscribe_namespace, value)
    }
    SubscribeTracks(value) => {
      if context == ControlStream {
        return Err(MalformedControlMessage)
      }
      match validate_parameters_scope(value.parameters, SubscribeTracks) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      write_namespace_request_fields(writer, message_subscribe_tracks, value)
    }
    Namespace(value) => {
      if context == ControlStream {
        return Err(MalformedControlMessage)
      }
      write_namespace_suffix_fields(writer, message_namespace, value)
    }
    NamespaceDone(value) => {
      if context == ControlStream {
        return Err(MalformedControlMessage)
      }
      write_namespace_suffix_fields(writer, message_namespace_done, value)
    }
    PublishSkipped(value) => {
      if context == ControlStream {
        return Err(MalformedControlMessage)
      }
      let length_offset = begin_control_frame(writer, message_publish_skipped)
      match write_namespace(writer, value.track_namespace_suffix) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      writer.write_vi64(value.track_name.length().to_uint64())
      writer.write_bytes(value.track_name)
      finish_control_frame(writer, length_offset)
    }
    PublishStateNotify(value) => {
      if context == ControlStream {
        return Err(MalformedControlMessage)
      }
      match validate_parameters_scope(value.parameters, PublishStateNotify) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      let length_offset = begin_control_frame(
        writer, message_publish_state_notify,
      )
      match write_parameters(writer, value.parameters) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      finish_control_frame(writer, length_offset)
    }
  }
}

///|
/// Encode one control message. `context` selects message placement and the
/// parameter scope for REQUEST_OK and REQUEST_UPDATE, mirroring
/// `decode_control_with_context`.
pub fn encode_control(
  message : ControlMessage,
  context : ControlStreamContext,
) -> Result[Bytes, EncodeError] {
  let writer = ByteWriter::new(capacity=64)
  match write_control_message(writer, message, context) {
    Ok(_) => Ok(writer.finish())
    Err(error) => Err(EncodeError::new(error))
  }
}

///|
fn control_message_encoded_size(
  message : ControlMessage,
  context : ControlStreamContext,
) -> Result[Int32, EncodeError] {
  let writer = ByteWriter::new_counter()
  match write_control_message(writer, message, context) {
    Ok(_) => Ok(writer.length())
    Err(error) => Err(EncodeError::new(error))
  }
}

///|
/// Convenience wrapper for SUBSCRIBE, which is only sent on request streams.
#warnings("-missing_doc")
pub fn encode_subscribe(
  message : SubscribeMessage,
) -> Result[Bytes, EncodeError] {
  encode_control(Subscribe(message), RequestStream)
}

///|
/// TRACK_STATUS (Draft 22 §9.13) uses SUBSCRIBE's fields without creating
/// subscription state.
pub fn encode_track_status(
  message : SubscribeMessage,
) -> Result[Bytes, EncodeError] {
  encode_control(TrackStatus(message), RequestStream)
}

///|
/// Convenience wrapper for PUBLISH, which is only sent on request streams.
#warnings("-missing_doc")
pub fn encode_publish(message : PublishMessage) -> Result[Bytes, EncodeError] {
  encode_control(Publish(message), RequestStream)
}

///|
/// Convenience wrapper for SUBSCRIBE_OK, which is only sent on request streams.
#warnings("-missing_doc")
pub fn encode_subscribe_ok(
  message : SubscribeOkMessage,
) -> Result[Bytes, EncodeError] {
  encode_control(SubscribeOk(message), RequestStream)
}

///|
/// Encode REQUEST_OK for the request type that produced the response.
pub fn encode_request_ok(
  message : RequestOkMessage,
  context : RequestOkContext,
) -> Result[Bytes, EncodeError] {
  let stream_context = match context {
    FetchUpdate => FetchRequestStream
    other => RequestStreamFor(other)
  }
  encode_control(RequestOk(message), stream_context)
}

///|
/// Encode REQUEST_UPDATE on the bidirectional request stream. The request being
/// updated is identified by that stream, so the context must not be the control
/// stream.
pub fn encode_request_update(
  message : RequestUpdateMessage,
  context : ControlStreamContext,
) -> Result[Bytes, EncodeError] {
  encode_control(RequestUpdate(message), context)
}

///|
/// Convenience wrapper for FETCH, which is only sent on request streams.
#warnings("-missing_doc")
pub fn encode_fetch(message : FetchMessage) -> Result[Bytes, EncodeError] {
  encode_control(Fetch(message), RequestStream)
}

///|
/// Convenience wrapper for FETCH_OK, which is only sent on FETCH request
/// streams.
#warnings("-missing_doc")
pub fn encode_fetch_ok(message : FetchOkMessage) -> Result[Bytes, EncodeError] {
  encode_control(FetchOk(message), FetchRequestStream)
}

///|
/// Convenience wrapper for GOAWAY, which may appear on any control or request
/// stream.
#warnings("-missing_doc")
pub fn encode_goaway(message : GoAwayMessage) -> Result[Bytes, EncodeError] {
  encode_control(GoAway(message), AnyStream)
}

///|
/// Convenience wrapper for PUBLISH_NAMESPACE.
#warnings("-missing_doc")
pub fn encode_publish_namespace(
  message : NamespaceRequestMessage,
) -> Result[Bytes, EncodeError] {
  encode_control(PublishNamespace(message), RequestStream)
}

///|
/// Convenience wrapper for SUBSCRIBE_NAMESPACE.
#warnings("-missing_doc")
pub fn encode_subscribe_namespace(
  message : NamespaceRequestMessage,
) -> Result[Bytes, EncodeError] {
  encode_control(SubscribeNamespace(message), RequestStream)
}

///|
/// Convenience wrapper for SUBSCRIBE_TRACKS.
#warnings("-missing_doc")
pub fn encode_subscribe_tracks(
  message : NamespaceRequestMessage,
) -> Result[Bytes, EncodeError] {
  encode_control(SubscribeTracks(message), RequestStream)
}

///|
/// Convenience wrapper for NAMESPACE.
#warnings("-missing_doc")
pub fn encode_namespace(
  message : NamespaceSuffixMessage,
) -> Result[Bytes, EncodeError] {
  encode_control(Namespace(message), RequestStream)
}

///|
/// Convenience wrapper for NAMESPACE_DONE.
#warnings("-missing_doc")
pub fn encode_namespace_done(
  message : NamespaceSuffixMessage,
) -> Result[Bytes, EncodeError] {
  encode_control(NamespaceDone(message), RequestStream)
}

///|
/// Convenience wrapper for PUBLISH_SKIPPED.
#warnings("-missing_doc")
pub fn encode_publish_skipped(
  message : PublishSkippedMessage,
) -> Result[Bytes, EncodeError] {
  encode_control(PublishSkipped(message), RequestStream)
}

///|
/// Convenience wrapper for PUBLISH_STATE_NOTIFY.
#warnings("-missing_doc")
pub fn encode_publish_state_notify(
  message : PublishStateNotifyMessage,
) -> Result[Bytes, EncodeError] {
  encode_control(PublishStateNotify(message), RequestStream)
}

///|
/// Convenience wrapper for REQUEST_ERROR.
#warnings("-missing_doc")
pub fn encode_request_error(
  message : RequestErrorMessage,
) -> Result[Bytes, EncodeError] {
  encode_control(RequestError(message), RequestStream)
}

///|
/// Convenience wrapper for PUBLISH_DONE.
#warnings("-missing_doc")
pub fn encode_publish_done(
  message : PublishDoneMessage,
) -> Result[Bytes, EncodeError] {
  encode_control(PublishDone(message), RequestStream)
}
