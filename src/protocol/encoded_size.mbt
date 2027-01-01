///|
#warnings("-missing_doc")
pub fn TrackName::encoded_size(
  self : TrackName,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Int32, EncodeError] {
  let writer = ByteWriter::new_counter()
  match write_track_name(writer, self, limits) {
    Ok(_) => Ok(writer.length())
    Err(error) => Err(error)
  }
}

///|
#warnings("-missing_doc")
pub fn TrackNamespace::encoded_size(
  self : TrackNamespace,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Int32, EncodeError] {
  let writer = ByteWriter::new_counter()
  match write_namespace(writer, self, limits) {
    Ok(_) => Ok(writer.length())
    Err(error) => Err(error)
  }
}

///|
#warnings("-missing_doc")
pub fn parameters_encoded_size(
  parameters : Array[MessageParameter],
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Int32, EncodeError] {
  let writer = ByteWriter::new_counter()
  match write_parameters(writer, parameters, limits) {
    Ok(_) => Ok(writer.length())
    Err(error) => Err(error)
  }
}

///|
#warnings("-missing_doc")
pub fn Setup::encoded_size(
  self : Setup,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Int32, EncodeError] {
  setup_encoded_size(self, limits)
}

///|
#warnings("-missing_doc")
fn request_ok_stream_context(
  context : RequestOkContext,
) -> ControlStreamContext {
  match context {
    FetchUpdate => FetchRequestStream
    other => RequestStreamFor(other)
  }
}

///|
#warnings("-missing_doc")
pub fn SubscribeMessage::encoded_size(
  self : SubscribeMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(Subscribe(self), RequestStream, limits)
}

///|
#warnings("-missing_doc")
pub fn track_status_encoded_size(
  self : SubscribeMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(TrackStatus(self), RequestStream, limits)
}

///|
#warnings("-missing_doc")
pub fn PublishMessage::encoded_size(
  self : PublishMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(Publish(self), RequestStream, limits)
}

///|
#warnings("-missing_doc")
pub fn SubscribeOkMessage::encoded_size(
  self : SubscribeOkMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(SubscribeOk(self), RequestStream, limits)
}

///|
#warnings("-missing_doc")
pub fn RequestOkMessage::encoded_size(
  self : RequestOkMessage,
  context : RequestOkContext,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(
    RequestOk(self),
    request_ok_stream_context(context),
    limits,
  )
}

///|
#warnings("-missing_doc")
pub fn RequestUpdateMessage::encoded_size(
  self : RequestUpdateMessage,
  context : ControlStreamContext,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(RequestUpdate(self), context, limits)
}

///|
#warnings("-missing_doc")
pub fn FetchMessage::encoded_size(
  self : FetchMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(Fetch(self), RequestStream, limits)
}

///|
#warnings("-missing_doc")
pub fn FetchOkMessage::encoded_size(
  self : FetchOkMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(FetchOk(self), FetchRequestStream, limits)
}

///|
#warnings("-missing_doc")
pub fn GoAwayMessage::encoded_size(
  self : GoAwayMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(GoAway(self), AnyStream, limits)
}

///|
#warnings("-missing_doc")
pub fn RequestErrorMessage::encoded_size(
  self : RequestErrorMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(RequestError(self), RequestStream, limits)
}

///|
#warnings("-missing_doc")
pub fn PublishDoneMessage::encoded_size(
  self : PublishDoneMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(PublishDone(self), RequestStream, limits)
}

///|
#warnings("-missing_doc")
pub fn PublishStateNotifyMessage::encoded_size(
  self : PublishStateNotifyMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(PublishStateNotify(self), RequestStream, limits)
}

///|
#warnings("-missing_doc")
pub fn PublishSkippedMessage::encoded_size(
  self : PublishSkippedMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(PublishSkipped(self), RequestStream, limits)
}

///|
#warnings("-missing_doc")
pub fn publish_namespace_encoded_size(
  self : NamespaceRequestMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(PublishNamespace(self), RequestStream, limits)
}

///|
#warnings("-missing_doc")
pub fn subscribe_namespace_encoded_size(
  self : NamespaceRequestMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(SubscribeNamespace(self), RequestStream, limits)
}

///|
#warnings("-missing_doc")
pub fn subscribe_tracks_encoded_size(
  self : NamespaceRequestMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(SubscribeTracks(self), RequestStream, limits)
}

///|
#warnings("-missing_doc")
pub fn namespace_encoded_size(
  self : NamespaceSuffixMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(Namespace(self), RequestStream, limits)
}

///|
#warnings("-missing_doc")
pub fn namespace_done_encoded_size(
  self : NamespaceSuffixMessage,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(NamespaceDone(self), RequestStream, limits)
}

///|
/// The context fixes REQUEST_OK/REQUEST_UPDATE parameter scope and message
/// placement, matching `encode_control`.
pub fn ControlMessage::encoded_size(
  self : ControlMessage,
  context : ControlStreamContext,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(self, context, limits)
}
