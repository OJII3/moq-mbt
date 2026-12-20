///|
/// A SUBSCRIBE request identifying the track to subscribe to.
#derive(Debug, Eq)
pub(all) struct SubscribeMessage {
  request_id : UInt64
  track : TrackName
  parameters : Array[MessageParameter]
}

///|
/// A PUBLISH request that announces a track and the alias used by its data streams.
#derive(Debug, Eq)
pub(all) struct PublishMessage {
  request_id : UInt64
  track : TrackName
  track_alias : UInt64
  parameters : Array[MessageParameter]
  properties : Bytes
}

///|
/// A SUBSCRIBE_OK response carrying the Track Alias assigned by the publisher.
#derive(Debug, Eq)
pub(all) struct SubscribeOkMessage {
  track_alias : UInt64
  parameters : Array[MessageParameter]
  properties : Bytes
}

///|
/// A REQUEST_OK response carrying request-scoped parameters and properties.
#derive(Debug, Eq)
pub(all) struct RequestOkMessage {
  parameters : Array[MessageParameter]
  properties : Bytes
}

///|
/// A REQUEST_UPDATE that supplies a new Request ID and replacement parameters.
#derive(Debug, Eq)
pub(all) struct RequestUpdateMessage {
  request_id : UInt64
  parameters : Array[MessageParameter]
}

///|
/// A Group and Object position in a FETCH range.
#derive(Debug, Eq)
pub(all) struct FetchLocation {
  group : UInt64
  object : UInt64
}

///|
/// A FETCH request for Objects in a track. Draft 22 carries the range in a
/// LOCATION_FILTER parameter rather than in dedicated fields.
#derive(Debug, Eq)
pub(all) struct FetchMessage {
  request_id : UInt64
  track : TrackName
  parameters : Array[MessageParameter]
}

///|
/// A FETCH_OK response with the end location and track properties.
#derive(Debug, Eq)
pub(all) struct FetchOkMessage {
  end_of_track : Byte
  end_location : FetchLocation
  parameters : Array[MessageParameter]
  track_properties : Bytes
}

///|
/// A GOAWAY sent on the control stream or on a request stream.
#derive(Debug, Eq)
pub(all) struct GoAwayMessage {
  uri : Bytes
  timeout_ms : UInt64
}

///|
/// The request type answered by a REQUEST_OK, used to select its parameter scope.
#derive(Debug, Eq)
pub(all) enum RequestOkContext {
  Publish
  RequestUpdate
  FetchUpdate
  TrackStatus
  Namespace
  SubscribeTracks
}

///|
/// Where a control message was read from, and which request a response answers.
/// Context matters for REQUEST_OK parameter scope and for GOAWAY fields that
/// are only present on request streams.
#derive(Debug, Eq)
pub(all) enum ControlStreamContext {
  /// Context is unknown; context-specific validation is skipped.
  AnyStream
  ControlStream
  RequestStream
  /// A response on a request stream; identifies the request type.
  RequestStreamFor(RequestOkContext)
  /// A FETCH request stream, whose REQUEST_UPDATE uses the FETCH scope.
  FetchRequestStream
}

///|
/// The parameter set permitted in a message.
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
/// A REQUEST_ERROR response with a code, retry interval, reason, and redirect.
#derive(Debug, Eq)
pub(all) struct RequestErrorMessage {
  code : UInt64
  retry_interval : UInt64
  reason : Bytes
  redirect : Bytes
}

///|
/// A PUBLISH_DONE notification that ends a subscription and reports its stream count.
#derive(Debug, Eq)
pub(all) struct PublishDoneMessage {
  code : UInt64
  stream_count : UInt64
  reason : Bytes
}

///|
/// A PUBLISH_NAMESPACE or SUBSCRIBE_NAMESPACE request.
#derive(Debug, Eq)
pub(all) struct NamespaceRequestMessage {
  request_id : UInt64
  track_namespace : TrackNamespace
  parameters : Array[MessageParameter]
}

///|
/// A PUBLISH_STATE_NOTIFY notification carrying the parameters that changed.
#derive(Debug, Eq)
pub(all) struct PublishStateNotifyMessage {
  parameters : Array[MessageParameter]
}

///|
/// A PUBLISH_SKIPPED notification for a track under a SUBSCRIBE_TRACKS prefix.
#derive(Debug, Eq)
pub(all) struct PublishSkippedMessage {
  track_namespace_suffix : TrackNamespace
  track_name : Bytes
}

///|
/// A NAMESPACE or NAMESPACE_DONE notification for a namespace suffix.
#derive(Debug, Eq)
pub(all) struct NamespaceSuffixMessage {
  track_namespace : TrackNamespace
}

///|
/// A control message decoded from a control stream or request stream.
#derive(Debug, Eq)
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
/// Validate a REQUEST_OK whose stream context is unknown. TrackStatus is the
/// only context that accepts properties and none of the contexts accept a
/// parameter kind outside EXPIRES (0x08) or LARGEST_OBJECT (0x09).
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
