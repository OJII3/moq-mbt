///|
/// Wire-size measurement derived from the encoders. Each size call runs the
/// same writer with a counting sink, so framing, vi64 widths, validation, and
/// error reporting cannot drift from the bytes `encode_*` produces.

///|
#warnings("-missing_doc")
pub fn TrackName::encoded_size(self : TrackName) -> Result[Int32, EncodeError] {
  let writer = ByteWriter::new_counter()
  match write_track_name(writer, self) {
    Ok(_) => Ok(writer.length())
    Err(error) => Err(EncodeError::new(error))
  }
}

///|
#warnings("-missing_doc")
pub fn TrackNamespace::encoded_size(
  self : TrackNamespace,
) -> Result[Int32, EncodeError] {
  let writer = ByteWriter::new_counter()
  match write_namespace(writer, self) {
    Ok(_) => Ok(writer.length())
    Err(error) => Err(EncodeError::new(error))
  }
}

///|
#warnings("-missing_doc")
pub fn parameters_encoded_size(
  parameters : Array[MessageParameter],
) -> Result[Int32, EncodeError] {
  let writer = ByteWriter::new_counter()
  match write_parameters(writer, parameters) {
    Ok(_) => Ok(writer.length())
    Err(error) => Err(EncodeError::new(error))
  }
}

///|
#warnings("-missing_doc")
pub fn Setup::encoded_size(self : Setup) -> Result[Int32, EncodeError] {
  setup_encoded_size(self)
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
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(Subscribe(self), RequestStream)
}

///|
/// Size of the TRACK_STATUS encoding of SUBSCRIBE fields.
pub fn track_status_encoded_size(
  self : SubscribeMessage,
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(TrackStatus(self), RequestStream)
}

///|
#warnings("-missing_doc")
pub fn PublishMessage::encoded_size(
  self : PublishMessage,
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(Publish(self), RequestStream)
}

///|
#warnings("-missing_doc")
pub fn SubscribeOkMessage::encoded_size(
  self : SubscribeOkMessage,
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(SubscribeOk(self), RequestStream)
}

///|
#warnings("-missing_doc")
pub fn RequestOkMessage::encoded_size(
  self : RequestOkMessage,
  context : RequestOkContext,
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(
    RequestOk(self),
    request_ok_stream_context(context),
  )
}

///|
#warnings("-missing_doc")
pub fn RequestUpdateMessage::encoded_size(
  self : RequestUpdateMessage,
  context : ControlStreamContext,
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(RequestUpdate(self), context)
}

///|
#warnings("-missing_doc")
pub fn FetchMessage::encoded_size(
  self : FetchMessage,
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(Fetch(self), RequestStream)
}

///|
#warnings("-missing_doc")
pub fn FetchOkMessage::encoded_size(
  self : FetchOkMessage,
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(FetchOk(self), FetchRequestStream)
}

///|
#warnings("-missing_doc")
pub fn GoAwayMessage::encoded_size(
  self : GoAwayMessage,
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(GoAway(self), AnyStream)
}

///|
#warnings("-missing_doc")
pub fn RequestErrorMessage::encoded_size(
  self : RequestErrorMessage,
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(RequestError(self), RequestStream)
}

///|
#warnings("-missing_doc")
pub fn PublishDoneMessage::encoded_size(
  self : PublishDoneMessage,
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(PublishDone(self), RequestStream)
}

///|
#warnings("-missing_doc")
pub fn PublishStateNotifyMessage::encoded_size(
  self : PublishStateNotifyMessage,
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(PublishStateNotify(self), RequestStream)
}

///|
#warnings("-missing_doc")
pub fn PublishSkippedMessage::encoded_size(
  self : PublishSkippedMessage,
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(PublishSkipped(self), RequestStream)
}

///|
/// Size of the PUBLISH_NAMESPACE encoding of namespace request fields.
pub fn publish_namespace_encoded_size(
  self : NamespaceRequestMessage,
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(PublishNamespace(self), RequestStream)
}

///|
/// Size of the SUBSCRIBE_NAMESPACE encoding of namespace request fields.
pub fn subscribe_namespace_encoded_size(
  self : NamespaceRequestMessage,
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(SubscribeNamespace(self), RequestStream)
}

///|
/// Size of the SUBSCRIBE_TRACKS encoding of namespace request fields.
pub fn subscribe_tracks_encoded_size(
  self : NamespaceRequestMessage,
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(SubscribeTracks(self), RequestStream)
}

///|
/// Size of the NAMESPACE encoding of namespace suffix fields.
pub fn namespace_encoded_size(
  self : NamespaceSuffixMessage,
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(Namespace(self), RequestStream)
}

///|
/// Size of the NAMESPACE_DONE encoding of namespace suffix fields.
pub fn namespace_done_encoded_size(
  self : NamespaceSuffixMessage,
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(NamespaceDone(self), RequestStream)
}

///|
/// Size of one control message in the given stream context. The context fixes
/// REQUEST_OK/REQUEST_UPDATE parameter scope and message placement, matching
/// `encode_control`.
pub fn ControlMessage::encoded_size(
  self : ControlMessage,
  context : ControlStreamContext,
) -> Result[Int32, EncodeError] {
  control_message_encoded_size(self, context)
}
