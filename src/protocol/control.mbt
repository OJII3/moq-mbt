///|
#warnings("-missing_doc")
#derive(Debug, Eq)
pub(all) struct SubscribeMessage {
  request_id : UInt64
  track : TrackName
  parameters : Array[MessageParameter]
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
pub(all) struct PublishMessage {
  request_id : UInt64
  track : TrackName
  track_alias : UInt64
  parameters : Array[MessageParameter]
  properties : Bytes
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
pub(all) struct SubscribeOkMessage {
  track_alias : UInt64
  parameters : Array[MessageParameter]
  properties : Bytes
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
pub(all) struct RequestOkMessage {
  parameters : Array[MessageParameter]
  properties : Bytes
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
pub(all) struct RequestUpdateMessage {
  request_id : UInt64
  parameters : Array[MessageParameter]
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
pub(all) struct FetchLocation {
  group : UInt64
  object : UInt64
}

///|
/// Draft 22 carries the range in a `LOCATION_FILTER` parameter rather than in
/// dedicated fields.
#derive(Debug, Eq)
pub(all) struct FetchMessage {
  request_id : UInt64
  track : TrackName
  parameters : Array[MessageParameter]
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
pub(all) struct FetchOkMessage {
  end_of_track : Byte
  end_location : FetchLocation
  parameters : Array[MessageParameter]
  track_properties : Bytes
}

///|
/// Sent on the control stream or on a request stream.
#derive(Debug, Eq)
pub(all) struct GoAwayMessage {
  uri : Bytes
  timeout_ms : UInt64
}

///|
/// Selects the permitted parameter scope for a REQUEST_OK.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum RequestOkContext {
  Publish
  RequestUpdate
  FetchUpdate
  TrackStatus
  Namespace
  SubscribeTracks
}

///|
/// Context affects only REQUEST_OK/REQUEST_UPDATE parameter scope and message
/// placement; GOAWAY has one layout (Draft 22 §9.2) and is not
/// context-validated.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum ControlStreamContext {
  /// Context is unknown; context-specific validation is skipped.
  AnyStream
  ControlStream
  RequestStream
  RequestStreamFor(RequestOkContext)
  /// A FETCH request stream, whose REQUEST_UPDATE uses the FETCH scope.
  FetchRequestStream
}

///|
priv enum ParameterScope {
  Subscribe
  TrackStatus
  Publish
  SubscribeOk
  RequestUpdate
  Fetch
  FetchUpdate
  FetchOk
  NamespaceRequest
  SubscribeTracks
  PublishStateNotify
  FillParameters
  RequestOk(RequestOkContext)
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
pub(all) struct RequestErrorMessage {
  code : UInt64
  retry_interval : UInt64
  reason : Bytes
  redirect : Bytes
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
pub(all) struct PublishDoneMessage {
  code : UInt64
  stream_count : UInt64
  reason : Bytes
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
pub(all) struct NamespaceRequestMessage {
  request_id : UInt64
  track_namespace : TrackNamespace
  parameters : Array[MessageParameter]
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
pub(all) struct PublishStateNotifyMessage {
  parameters : Array[MessageParameter]
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
pub(all) struct PublishSkippedMessage {
  track_namespace_suffix : TrackNamespace
  track_name : Bytes
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
pub(all) struct NamespaceSuffixMessage {
  track_namespace : TrackNamespace
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum ControlMessage {
  Subscribe(SubscribeMessage)
  TrackStatus(SubscribeMessage)
  Publish(PublishMessage)
  SubscribeOk(SubscribeOkMessage)
  RequestOk(RequestOkMessage)
  RequestUpdate(RequestUpdateMessage)
  Fetch(FetchMessage)
  FetchOk(FetchOkMessage)
  GoAway(GoAwayMessage)
  RequestError(RequestErrorMessage)
  PublishDone(PublishDoneMessage)
  PublishNamespace(NamespaceRequestMessage)
  SubscribeNamespace(NamespaceRequestMessage)
  SubscribeTracks(NamespaceRequestMessage)
  Namespace(NamespaceSuffixMessage)
  NamespaceDone(NamespaceSuffixMessage)
  PublishSkipped(PublishSkippedMessage)
  PublishStateNotify(PublishStateNotifyMessage)
}

///|
fn validate_parameters_scope(
  parameters : Array[MessageParameter],
  context : ParameterScope,
) -> Result[Unit, CodecError] {
  for parameter in parameters {
    if !parameter_allowed(parameter.kind, context) {
      return Err(InvalidParameterScope(parameter.kind))
    }
  }
  Ok(())
}

///|
fn parameter_allowed(kind : UInt64, context : ParameterScope) -> Bool {
  match context {
    Subscribe =>
      kind == 0x02 ||
      kind == 0x03 ||
      kind == 0x04 ||
      kind == 0x06 ||
      kind == 0x10 ||
      kind == 0x20 ||
      kind == 0x21 ||
      kind == 0x22 ||
      kind == 0x23 ||
      kind == 0x25 ||
      kind == 0x26 ||
      kind == 0x27 ||
      kind == 0x28 ||
      kind == 0x32 ||
      kind == 0x35
    TrackStatus => kind == 0x03 || kind == 0x35
    Publish =>
      kind == 0x02 ||
      kind == 0x03 ||
      kind == 0x06 ||
      kind == 0x08 ||
      kind == 0x09 ||
      kind == 0x10 ||
      kind == 0x20 ||
      kind == 0x21 ||
      kind == 0x22
    SubscribeOk => kind == 0x08 || kind == 0x09
    RequestUpdate =>
      kind == 0x02 ||
      kind == 0x03 ||
      kind == 0x06 ||
      kind == 0x10 ||
      kind == 0x20 ||
      kind == 0x21 ||
      kind == 0x23 ||
      kind == 0x25 ||
      kind == 0x26 ||
      kind == 0x27 ||
      kind == 0x28 ||
      kind == 0x29 ||
      kind == 0x32 ||
      kind == 0x34
    Fetch =>
      kind == 0x03 ||
      kind == 0x0a ||
      kind == 0x20 ||
      kind == 0x21 ||
      kind == 0x22 ||
      kind == 0x25 ||
      kind == 0x26 ||
      kind == 0x27 ||
      kind == 0x28 ||
      kind == 0x35
    FetchUpdate => kind == 0x03 || kind == 0x20
    FetchOk => false
    NamespaceRequest => kind == 0x03
    SubscribeTracks =>
      kind == 0x02 ||
      kind == 0x03 ||
      kind == 0x04 ||
      kind == 0x06 ||
      kind == 0x10 ||
      kind == 0x20 ||
      kind == 0x21 ||
      kind == 0x22 ||
      kind == 0x23 ||
      kind == 0x25 ||
      kind == 0x26 ||
      kind == 0x27 ||
      kind == 0x28 ||
      kind == 0x29 ||
      kind == 0x32 ||
      kind == 0x35
    PublishStateNotify => kind == 0x09 || kind == 0x10 || kind == 0x21
    FillParameters =>
      kind == 0x0a ||
      kind == 0x20 ||
      kind == 0x21 ||
      kind == 0x22 ||
      kind == 0x25 ||
      kind == 0x26 ||
      kind == 0x27 ||
      kind == 0x28
    RequestOk(context) =>
      match context {
        Publish => kind == 0x08
        RequestUpdate => kind == 0x08 || kind == 0x09
        FetchUpdate => false
        TrackStatus => kind == 0x09
        Namespace => kind == 0x08
        SubscribeTracks => kind == 0x08
      }
  }
}

///|
fn validate_request_ok(
  message : RequestOkMessage,
  context : RequestOkContext,
) -> Result[Unit, CodecError] {
  match validate_parameters_scope(message.parameters, RequestOk(context)) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if context != TrackStatus && !message.properties.is_empty() {
    return Err(InvalidRequestOkProperties)
  }
  if !valid_object_properties(message.properties) {
    return Err(InvalidTrackProperties)
  }
  Ok(())
}

///|
fn validate_request_ok_any_stream(
  message : RequestOkMessage,
) -> Result[Unit, CodecError] {
  for parameter in message.parameters {
    if parameter.kind != 0x08 && parameter.kind != 0x09 {
      return Err(InvalidParameterScope(parameter.kind))
    }
    if !message.properties.is_empty() && parameter.kind != 0x09 {
      return Err(InvalidParameterScope(parameter.kind))
    }
  }
  if !valid_object_properties(message.properties) {
    return Err(InvalidTrackProperties)
  }
  Ok(())
}

///|
pub extend SubscribeMessage with Debug::{to_repr}

///|
pub extend SubscribeMessage with Eq::{equal, not_equal}

///|
pub extend PublishMessage with Debug::{to_repr}

///|
pub extend PublishMessage with Eq::{equal, not_equal}

///|
pub extend SubscribeOkMessage with Debug::{to_repr}

///|
pub extend SubscribeOkMessage with Eq::{equal, not_equal}

///|
pub extend RequestOkMessage with Debug::{to_repr}

///|
pub extend RequestOkMessage with Eq::{equal, not_equal}

///|
pub extend RequestUpdateMessage with Debug::{to_repr}

///|
pub extend RequestUpdateMessage with Eq::{equal, not_equal}

///|
pub extend FetchLocation with Debug::{to_repr}

///|
pub extend FetchLocation with Eq::{equal, not_equal}

///|
pub extend FetchMessage with Debug::{to_repr}

///|
pub extend FetchMessage with Eq::{equal, not_equal}

///|
pub extend FetchOkMessage with Debug::{to_repr}

///|
pub extend FetchOkMessage with Eq::{equal, not_equal}

///|
pub extend GoAwayMessage with Debug::{to_repr}

///|
pub extend GoAwayMessage with Eq::{equal, not_equal}

///|
pub extend RequestOkContext with Debug::{to_repr}

///|
pub extend RequestOkContext with Eq::{equal, not_equal}

///|
pub extend ControlStreamContext with Debug::{to_repr}

///|
pub extend ControlStreamContext with Eq::{equal, not_equal}

///|
pub extend RequestErrorMessage with Debug::{to_repr}

///|
pub extend RequestErrorMessage with Eq::{equal, not_equal}

///|
pub extend PublishDoneMessage with Debug::{to_repr}

///|
pub extend PublishDoneMessage with Eq::{equal, not_equal}

///|
pub extend NamespaceRequestMessage with Debug::{to_repr}

///|
pub extend NamespaceRequestMessage with Eq::{equal, not_equal}

///|
pub extend PublishStateNotifyMessage with Debug::{to_repr}

///|
pub extend PublishStateNotifyMessage with Eq::{equal, not_equal}

///|
pub extend PublishSkippedMessage with Debug::{to_repr}

///|
pub extend PublishSkippedMessage with Eq::{equal, not_equal}

///|
pub extend NamespaceSuffixMessage with Debug::{to_repr}

///|
pub extend NamespaceSuffixMessage with Eq::{equal, not_equal}

///|
pub extend ControlMessage with Debug::{to_repr}

///|
pub extend ControlMessage with Eq::{equal, not_equal}
