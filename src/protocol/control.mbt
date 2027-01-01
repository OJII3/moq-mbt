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
/// Selects the parameter scope permitted in a REQUEST_OK.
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
/// The message or stream context that determines which Message Parameter types
/// are permitted (Draft 22 §9.20.1). `RequestOk` selects the request context
/// whose REQUEST_OK scope applies.
#derive(Debug, Eq)
pub(all) enum ParameterScope {
  ScopeSubscribe
  ScopeTrackStatus
  ScopePublish
  ScopeSubscribeOk
  ScopeRequestUpdate
  ScopeFetch
  ScopeFetchUpdate
  ScopeFetchOk
  ScopeNamespaceRequest
  ScopeSubscribeTracks
  ScopePublishStateNotify
  ScopeFillParameters
  ScopeRequestOk(RequestOkContext)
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
    let kind = parameter.kind()
    if !parameter_allowed_in_scope(kind, context) {
      return Err(InvalidParameterScope(kind))
    }
  }
  Ok(())
}

///|
/// Whether `kind` is permitted in `context`. The permitted scopes come from the
/// single `parameter_metas` table.
pub fn parameter_allowed_in_scope(
  kind : UInt64,
  context : ParameterScope,
) -> Bool {
  let bit = match context {
    ScopeSubscribe => scope_subscribe
    ScopeTrackStatus => scope_track_status
    ScopePublish => scope_publish
    ScopeSubscribeOk => scope_subscribe_ok
    ScopeRequestUpdate => scope_request_update
    ScopeFetch => scope_fetch
    ScopeFetchUpdate => scope_fetch_update
    ScopeFetchOk => scope_fetch_ok
    ScopeNamespaceRequest => scope_namespace_request
    ScopeSubscribeTracks => scope_subscribe_tracks
    ScopePublishStateNotify => scope_publish_state_notify
    ScopeFillParameters => scope_fill_parameters
    ScopeRequestOk(context) =>
      match context {
        Publish => scope_request_ok_publish
        RequestUpdate => scope_request_ok_request_update
        FetchUpdate => scope_request_ok_fetch_update
        TrackStatus => scope_request_ok_track_status
        Namespace => scope_request_ok_namespace
        SubscribeTracks => scope_request_ok_subscribe_tracks
      }
  }
  match parameter_meta(kind) {
    Some(meta) => (meta.scopes & bit) != 0UL
    None => false
  }
}

///|
/// Returns the parameters whose types are permitted in `context`, in input
/// order. Callers that need wire order should pass a normalized array (see
/// `sort_parameters` / `merge_parameters`).
pub fn parameters_in_scope(
  parameters : Array[MessageParameter],
  context : ParameterScope,
) -> Array[MessageParameter] {
  let result : Array[MessageParameter] = []
  for parameter in parameters {
    if parameter_allowed_in_scope(parameter.kind(), context) {
      result.push(parameter)
    }
  }
  result
}

///|
fn validate_request_ok(
  message : RequestOkMessage,
  context : RequestOkContext,
) -> Result[Unit, CodecError] {
  match validate_parameters_scope(message.parameters, ScopeRequestOk(context)) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if context != TrackStatus && !message.properties.is_empty() {
    return Err(InvalidRequestOkProperties)
  }
  Ok(())
}

///|
fn validate_request_ok_any_stream(
  message : RequestOkMessage,
) -> Result[Unit, CodecError] {
  for parameter in message.parameters {
    let kind = parameter.kind()
    let is_expires = parameter is Expires(_)
    let is_largest_object = parameter is LargestObject(_, _)
    if !is_expires && !is_largest_object {
      return Err(InvalidParameterScope(kind))
    }
    if !message.properties.is_empty() && !is_largest_object {
      return Err(InvalidParameterScope(kind))
    }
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
