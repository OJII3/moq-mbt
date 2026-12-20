///|
/// Why a driver-owned session operation did not complete.
#derive(Debug, Eq)
pub(all) enum SessionOperationError {
  /// The session rejected the operation itself.
  Session(@session.SessionError)
  /// The owning driver entered its terminal failure state.
  Driver(SessionDriverFailureReason)
}

///|
/// Return a user-facing description of the operation error.
pub fn SessionOperationError::message(self : SessionOperationError) -> String {
  match self {
    Session(error) => error.message()
    Driver(SessionError(error)) => error.message()
    Driver(Transport(error)) =>
      match error {
        Closed => "Transport is closed"
        Unavailable => "Transport is unavailable"
        QueueOverflow => "Transport queue overflowed"
        Internal => "Transport failed internally"
        Backend(code) => "Transport backend failed with code \{code}"
      }
    Driver(PendingOverflow) => "Driver pending queue overflow"
  }
}

///|
pub impl Show for SessionOperationError with fn output(self, logger) {
  logger.write_string(self.message())
}

///|
pub extend SessionOperationError with Show::{output}

///|
pub extend SessionOperationError with Show::{to_string}

///|
/// A non-generic handle for running session operations through an owning
/// `SessionDriver`. Notices emitted by every operation are drained into the
/// driver, the shared clock is advanced at operation boundaries, and emitted
/// actions are routed through the driver's bounded queue and pump instead of
/// being returned to the caller.
///
/// `Session` remains the raw Sans-I/O API for callers that manage actions
/// themselves.
struct SessionOperations {
  session : @session.Session
  prepare : () -> SessionOperationError?
  commit : (Array[@session.SessionAction]) -> SessionOperationError?
  fail : (@session.SessionError) -> SessionOperationError
}

///|
fn[T : SessionTransport] SessionDriver::prepare_session_operation(
  self : SessionDriver[T],
) -> SessionOperationError? {
  self.drain_session_notices()
  if self.failed {
    self.notify_update()
    return Some(Driver(self.failure_reason.unwrap()))
  }
  ignore(self.advance_session_clock())
  if self.failed {
    self.notify_update()
    return Some(Driver(self.failure_reason.unwrap()))
  }
  None
}

///|
fn[T : SessionTransport] SessionDriver::commit_session_operation(
  self : SessionDriver[T],
  actions : Array[@session.SessionAction],
) -> SessionOperationError? {
  self.drain_session_notices()
  self.route_session_actions(actions)
  self.pump()
  if self.failed {
    self.notify_update()
    Some(Driver(self.failure_reason.unwrap()))
  } else {
    self.notify_update()
    None
  }
}

///|
fn[T : SessionTransport] SessionDriver::fail_session_operation(
  self : SessionDriver[T],
  error : @session.SessionError,
) -> SessionOperationError {
  self.drain_session_notices()
  self.pump()
  self.notify_update()
  if self.failed {
    Driver(self.failure_reason.unwrap())
  } else {
    Session(error)
  }
}

///|
/// Return a driver-owned handle for running session operations. The handle is
/// independent of the transport type and keeps the owning driver's notice,
/// clock, queue, and pump behavior.
pub fn[T : SessionTransport] SessionDriver::operations(
  self : SessionDriver[T],
) -> SessionOperations {
  let session = self.session
  {
    session,
    prepare: fn() { self.prepare_session_operation() },
    commit: fn(actions) { self.commit_session_operation(actions) },
    fail: fn(error) { self.fail_session_operation(error) },
  }
}

///|
fn[A] SessionOperations::run_with_actions(
  self : SessionOperations,
  operation : () -> Result[
    (A, Array[@session.SessionAction]),
    @session.SessionError,
  ],
) -> Result[A, SessionOperationError] {
  match (self.prepare)() {
    Some(error) => Err(error)
    None =>
      match operation() {
        Ok((value, actions)) =>
          match (self.commit)(actions) {
            None => Ok(value)
            Some(error) => Err(error)
          }
        Err(error) => Err((self.fail)(error))
      }
  }
}

///|
fn SessionOperations::run_actions(
  self : SessionOperations,
  operation : () -> Result[Array[@session.SessionAction], @session.SessionError],
) -> Result[Unit, SessionOperationError] {
  self.run_with_actions(fn() {
    match operation() {
      Ok(actions) => Ok(((), actions))
      Err(error) => Err(error)
    }
  })
}

///|
fn[A] SessionOperations::run_query(
  self : SessionOperations,
  operation : () -> Result[A, @session.SessionError],
) -> Result[A, SessionOperationError] {
  match (self.prepare)() {
    Some(error) => Err(error)
    None =>
      match operation() {
        Ok(value) =>
          match (self.commit)([]) {
            None => Ok(value)
            Some(error) => Err(error)
          }
        Err(error) => Err((self.fail)(error))
      }
  }
}

///|
/// Run `Session::start` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::start(
  self : SessionOperations,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() { session.start() })
}

///|
/// Run `Session::close` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::close(
  self : SessionOperations,
  code : UInt64,
  reason : Bytes,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  match (self.prepare)() {
    Some(error) => Err(error)
    None =>
      match (self.commit)(session.close(code, reason)) {
        None => Ok(())
        Some(error) => Err(error)
      }
  }
}

///|
/// Run `Session::publish_track` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::publish_track(
  self : SessionOperations,
  track : @protocol.TrackName,
  track_alias : @session.TrackAlias,
  properties~ : Bytes = b"",
  parameters~ : Array[@protocol.MessageParameter] = [],
) -> Result[@session.RequestId, SessionOperationError] {
  let session = self.session
  self.run_with_actions(fn() {
    session.publish_track(track, track_alias, properties~, parameters~)
  })
}

///|
/// Run `Session::publish_namespace` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::publish_namespace(
  self : SessionOperations,
  track_namespace : @protocol.TrackNamespace,
  parameters : Array[@protocol.MessageParameter],
) -> Result[@session.RequestId, SessionOperationError] {
  let session = self.session
  self.run_with_actions(fn() {
    session.publish_namespace(track_namespace, parameters)
  })
}

///|
/// Run `Session::update_published_namespace` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::update_published_namespace(
  self : SessionOperations,
  request_id : @session.RequestId,
  parameters : Array[@protocol.MessageParameter],
) -> Result[@session.RequestId, SessionOperationError] {
  let session = self.session
  self.run_with_actions(fn() {
    session.update_published_namespace(request_id, parameters)
  })
}

///|
/// Run `Session::publish_application_namespace` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::publish_application_namespace(
  self : SessionOperations,
  track_namespace : @protocol.TrackNamespace,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() {
    session.publish_application_namespace(track_namespace)
  })
}

///|
/// Run `Session::withdraw_application_namespace` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::withdraw_application_namespace(
  self : SessionOperations,
  track_namespace : @protocol.TrackNamespace,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() {
    session.withdraw_application_namespace(track_namespace)
  })
}

///|
/// Run `Session::subscribe_track` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::subscribe_track(
  self : SessionOperations,
  track : @protocol.TrackName,
  parameters~ : Array[@protocol.MessageParameter] = [],
) -> Result[@session.RequestId, SessionOperationError] {
  let session = self.session
  self.run_with_actions(fn() { session.subscribe_track(track, parameters~) })
}

///|
/// Run `Session::subscribe_namespace` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::subscribe_namespace(
  self : SessionOperations,
  prefix : @protocol.TrackNamespace,
) -> Result[@session.RequestId, SessionOperationError] {
  let session = self.session
  self.run_with_actions(fn() { session.subscribe_namespace(prefix) })
}

///|
/// Run `Session::update_namespace_subscription` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::update_namespace_subscription(
  self : SessionOperations,
  request_id : @session.RequestId,
  prefix : @protocol.TrackNamespace,
) -> Result[@session.RequestId, SessionOperationError] {
  let session = self.session
  self.run_with_actions(fn() {
    session.update_namespace_subscription(request_id, prefix)
  })
}

///|
/// Run `Session::subscribe_tracks` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::subscribe_tracks(
  self : SessionOperations,
  prefix : @protocol.TrackNamespace,
  parameters~ : Array[@protocol.MessageParameter] = [],
) -> Result[@session.RequestId, SessionOperationError] {
  let session = self.session
  self.run_with_actions(fn() { session.subscribe_tracks(prefix, parameters~) })
}

///|
/// Run `Session::update_subscribe_tracks` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::update_subscribe_tracks(
  self : SessionOperations,
  request_id : @session.RequestId,
  prefix : @protocol.TrackNamespace,
) -> Result[@session.RequestId, SessionOperationError] {
  let session = self.session
  self.run_with_actions(fn() {
    session.update_subscribe_tracks(request_id, prefix)
  })
}

///|
/// Run `Session::update_subscription` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::update_subscription(
  self : SessionOperations,
  request_id : @session.RequestId,
  parameters : Array[@protocol.MessageParameter],
) -> Result[@session.RequestId, SessionOperationError] {
  let session = self.session
  self.run_with_actions(fn() {
    session.update_subscription(request_id, parameters)
  })
}

///|
/// Run `Session::finish_subscription_updates` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::finish_subscription_updates(
  self : SessionOperations,
  request_id : @session.RequestId,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() { session.finish_subscription_updates(request_id) })
}

///|
/// Run `Session::cancel_request` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::cancel_request(
  self : SessionOperations,
  request_id : @session.RequestId,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() { session.cancel_request(request_id) })
}

///|
/// Run `Session::publish_skipped` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::publish_skipped(
  self : SessionOperations,
  request_id : @session.RequestId,
  track : @protocol.TrackName,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() { session.publish_skipped(request_id, track) })
}

///|
/// Run `Session::fetch_track` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::fetch_track(
  self : SessionOperations,
  track : @protocol.TrackName,
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
  parameters : Array[@protocol.MessageParameter],
) -> Result[@session.RequestId, SessionOperationError] {
  let session = self.session
  self.run_with_actions(fn() {
    session.fetch_track(track, start, end, parameters)
  })
}

///|
/// Run `Session::update_fetch` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::update_fetch(
  self : SessionOperations,
  request_id : @session.RequestId,
  parameters : Array[@protocol.MessageParameter],
) -> Result[@session.RequestId, SessionOperationError] {
  let session = self.session
  self.run_with_actions(fn() { session.update_fetch(request_id, parameters) })
}

///|
/// Run `Session::finish_fetch` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::finish_fetch(
  self : SessionOperations,
  request_id : @session.RequestId,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() { session.finish_fetch(request_id) })
}

///|
/// Run `Session::cancel_fetch` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::cancel_fetch(
  self : SessionOperations,
  request_id : @session.RequestId,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() { session.cancel_fetch(request_id) })
}

///|
/// Run `Session::send_fetch_object` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::send_fetch_object(
  self : SessionOperations,
  request_id : @session.RequestId,
  object : @protocol.FetchObject,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() { session.send_fetch_object(request_id, object) })
}

///|
/// Run `Session::send_fetch_range_end` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::send_fetch_range_end(
  self : SessionOperations,
  request_id : @session.RequestId,
  range_end : @protocol.FetchRangeEnd,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() { session.send_fetch_range_end(request_id, range_end) })
}

///|
/// Run `Session::track_status` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::track_status(
  self : SessionOperations,
  track : @protocol.TrackName,
  parameters~ : Array[@protocol.MessageParameter] = [],
) -> Result[@session.RequestId, SessionOperationError] {
  let session = self.session
  self.run_with_actions(fn() { session.track_status(track, parameters~) })
}

///|
/// Run `Session::accept_fetch` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::accept_fetch(
  self : SessionOperations,
  request : @session.InboundRequest,
  response : @protocol.FetchOkMessage,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() { session.accept_fetch(request, response) })
}

///|
/// Run `Session::accept_fetch_update` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::accept_fetch_update(
  self : SessionOperations,
  update : @session.InboundRequestUpdate,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() { session.accept_fetch_update(update) })
}

///|
/// Run `Session::accept_namespace_publication` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::accept_namespace_publication(
  self : SessionOperations,
  request : @session.InboundRequest,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() { session.accept_namespace_publication(request) })
}

///|
/// Run `Session::accept_namespace_subscription` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::accept_namespace_subscription(
  self : SessionOperations,
  request : @session.InboundRequest,
  application_namespaces : Array[@protocol.TrackNamespace],
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() {
    session.accept_namespace_subscription(request, application_namespaces)
  })
}

///|
/// Run `Session::accept_namespace_subscription_update` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::accept_namespace_subscription_update(
  self : SessionOperations,
  update : @session.InboundRequestUpdate,
  response : @protocol.RequestOkMessage,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() {
    session.accept_namespace_subscription_update(update, response)
  })
}

///|
/// Run `Session::accept_namespace_update` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::accept_namespace_update(
  self : SessionOperations,
  update : @session.InboundRequestUpdate,
  response : @protocol.RequestOkMessage,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() { session.accept_namespace_update(update, response) })
}

///|
/// Run `Session::accept_publication` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::accept_publication(
  self : SessionOperations,
  request : @session.InboundRequest,
  response~ : @protocol.RequestOkMessage = { parameters: [], properties: b"", },
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() { session.accept_publication(request, response~) })
}

///|
/// Run `Session::accept_subscribe_tracks` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::accept_subscribe_tracks(
  self : SessionOperations,
  request : @session.InboundRequest,
  response~ : @protocol.RequestOkMessage = { parameters: [], properties: b"", },
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() { session.accept_subscribe_tracks(request, response~) })
}

///|
/// Run `Session::accept_subscribe_tracks_update` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::accept_subscribe_tracks_update(
  self : SessionOperations,
  update : @session.InboundRequestUpdate,
  response : @protocol.RequestOkMessage,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() {
    session.accept_subscribe_tracks_update(update, response)
  })
}

///|
/// Run `Session::accept_subscription` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::accept_subscription(
  self : SessionOperations,
  request : @session.InboundRequest,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() { session.accept_subscription(request) })
}

///|
/// Run `Session::accept_subscription_update` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::accept_subscription_update(
  self : SessionOperations,
  update : @session.InboundRequestUpdate,
  response : @protocol.RequestOkMessage,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() { session.accept_subscription_update(update, response) })
}

///|
/// Run `Session::accept_track_status` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::accept_track_status(
  self : SessionOperations,
  request : @session.InboundRequest,
  response : @protocol.RequestOkMessage,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() { session.accept_track_status(request, response) })
}

///|
/// Run `Session::reject_fetch` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::reject_fetch(
  self : SessionOperations,
  request : @session.InboundRequest,
  error : @protocol.RequestErrorMessage,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() { session.reject_fetch(request, error) })
}

///|
/// Run `Session::reject_fetch_update` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::reject_fetch_update(
  self : SessionOperations,
  update : @session.InboundRequestUpdate,
  error : @protocol.RequestErrorMessage,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() { session.reject_fetch_update(update, error) })
}

///|
/// Run `Session::reject_namespace_publication` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::reject_namespace_publication(
  self : SessionOperations,
  request : @session.InboundRequest,
  error : @protocol.RequestErrorMessage,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() { session.reject_namespace_publication(request, error) })
}

///|
/// Run `Session::reject_namespace_subscription` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::reject_namespace_subscription(
  self : SessionOperations,
  request : @session.InboundRequest,
  error : @protocol.RequestErrorMessage,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() {
    session.reject_namespace_subscription(request, error)
  })
}

///|
/// Run `Session::reject_namespace_subscription_update` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::reject_namespace_subscription_update(
  self : SessionOperations,
  update : @session.InboundRequestUpdate,
  error : @protocol.RequestErrorMessage,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() {
    session.reject_namespace_subscription_update(update, error)
  })
}

///|
/// Run `Session::reject_namespace_update` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::reject_namespace_update(
  self : SessionOperations,
  update : @session.InboundRequestUpdate,
  error : @protocol.RequestErrorMessage,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() { session.reject_namespace_update(update, error) })
}

///|
/// Run `Session::reject_publication` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::reject_publication(
  self : SessionOperations,
  request : @session.InboundRequest,
  error : @protocol.RequestErrorMessage,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() { session.reject_publication(request, error) })
}

///|
/// Run `Session::reject_subscribe_tracks` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::reject_subscribe_tracks(
  self : SessionOperations,
  request : @session.InboundRequest,
  error : @protocol.RequestErrorMessage,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() { session.reject_subscribe_tracks(request, error) })
}

///|
/// Run `Session::reject_subscribe_tracks_update` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::reject_subscribe_tracks_update(
  self : SessionOperations,
  update : @session.InboundRequestUpdate,
  error : @protocol.RequestErrorMessage,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() {
    session.reject_subscribe_tracks_update(update, error)
  })
}

///|
/// Run `Session::reject_subscription` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::reject_subscription(
  self : SessionOperations,
  request : @session.InboundRequest,
  error : @protocol.RequestErrorMessage,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() { session.reject_subscription(request, error) })
}

///|
/// Run `Session::reject_subscription_update` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::reject_subscription_update(
  self : SessionOperations,
  update : @session.InboundRequestUpdate,
  error : @protocol.RequestErrorMessage,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() { session.reject_subscription_update(update, error) })
}

///|
/// Run `Session::reject_track_status` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::reject_track_status(
  self : SessionOperations,
  request : @session.InboundRequest,
  error : @protocol.RequestErrorMessage,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() { session.reject_track_status(request, error) })
}

///|
/// Run `Session::send_goaway` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::send_goaway(
  self : SessionOperations,
  timeout_ms : UInt64,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() { session.send_goaway(timeout_ms) })
}

///|
/// Run `Session::open_object_group` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::open_object_group(
  self : SessionOperations,
  subscription_stream : @session.StreamId,
  group_id : UInt64,
  end_of_group~ : Bool = false,
  has_properties~ : Bool = false,
) -> Result[SessionObjectGroupWriter, SessionOperationError] {
  let session = self.session
  match
    self.run_with_actions(fn() {
      session.open_object_group(
        subscription_stream,
        group_id,
        end_of_group~,
        has_properties~,
      )
    }) {
    Ok(writer) => Ok({ writer, operations: self, })
    Err(error) => Err(error)
  }
}

///|
/// Run `Session::open_object_stream` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::open_object_stream(
  self : SessionOperations,
  subscription_stream : @session.StreamId,
  header : @protocol.SubgroupHeader,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() {
    session.open_object_stream(subscription_stream, header)
  })
}

///|
/// Run `Session::send_object` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::send_object(
  self : SessionOperations,
  stream : @session.StreamId,
  frame : @protocol.SubgroupFrame,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() { session.send_object(stream, frame) })
}

///|
/// Run `Session::send_object_datagram` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::send_object_datagram(
  self : SessionOperations,
  subscription_stream : @session.StreamId,
  datagram : @protocol.ObjectDatagram,
) -> Result[@session.DatagramToken, SessionOperationError] {
  let session = self.session
  self.run_with_actions(fn() {
    session.send_object_datagram(subscription_stream, datagram)
  })
}

///|
/// Run `Session::send_object_datagram_for_track` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::send_object_datagram_for_track(
  self : SessionOperations,
  track : @protocol.TrackName,
  datagram : @protocol.ObjectDatagram,
) -> Result[Array[@session.DatagramToken], SessionOperationError] {
  let session = self.session
  self.run_with_actions(fn() {
    session.send_object_datagram_for_track(track, datagram)
  })
}

///|
/// Run `Session::finish_object_stream` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::finish_object_stream(
  self : SessionOperations,
  stream : @session.StreamId,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() { session.finish_object_stream(stream) })
}

///|
/// Run `Session::publish_done` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::publish_done(
  self : SessionOperations,
  subscription_stream : @session.StreamId,
  code : UInt64,
  reason : Bytes,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() {
    session.publish_done(subscription_stream, code, reason)
  })
}

///|
/// Run `Session::forget_desired_subscriptions` through the driver, routing emitted actions and draining notices.
pub fn SessionOperations::forget_desired_subscriptions(
  self : SessionOperations,
  track : @protocol.TrackName,
) -> Result[Unit, SessionOperationError] {
  let session = self.session
  self.run_actions(fn() {
    session.forget_desired_subscriptions(track)
    Ok([])
  })
}

///|
/// Run the session query through the driver without mutating session state.
pub fn SessionOperations::subscribe_tracks_allows_track(
  self : SessionOperations,
  request_id : @session.RequestId,
  track_properties : Bytes,
) -> Result[Bool, SessionOperationError] {
  let session = self.session
  self.run_query(fn() {
    session.subscribe_tracks_allows_track(request_id, track_properties)
  })
}

///|
/// Forward `Session::state` to the underlying session state.
pub fn SessionOperations::state(
  self : SessionOperations,
) -> @session.SessionState {
  self.session.state()
}

///|
/// Forward `Session::desired_subscriptions` to the underlying session state.
pub fn SessionOperations::desired_subscriptions(
  self : SessionOperations,
) -> Array[@session.DesiredSubscription] {
  self.session.desired_subscriptions()
}

///|
/// Forward `Session::max_datagram_length` to the underlying session state.
pub fn SessionOperations::max_datagram_length(
  self : SessionOperations,
) -> Int32 {
  self.session.max_datagram_length()
}

///|
/// Forward `Session::track_for_request` to the underlying session state.
pub fn SessionOperations::track_for_request(
  self : SessionOperations,
  request_id : @session.RequestId,
) -> @protocol.TrackName? {
  self.session.track_for_request(request_id)
}

///|
/// Forward `Session::track_alias_for_request` to the underlying session state.
pub fn SessionOperations::track_alias_for_request(
  self : SessionOperations,
  request_id : @session.RequestId,
) -> @session.TrackAlias? {
  self.session.track_alias_for_request(request_id)
}

///|
/// Forward `Session::subscription_track` to the underlying session state.
pub fn SessionOperations::subscription_track(
  self : SessionOperations,
  subscription_stream : @session.StreamId,
) -> @protocol.TrackName? {
  self.session.subscription_track(subscription_stream)
}

///|
/// Driver-owned handle for an `ObjectGroupWriter`. Every action-producing
/// operation is routed through the owning driver instead of returning actions.
struct SessionObjectGroupWriter {
  writer : @session.ObjectGroupWriter
  operations : SessionOperations
}

///|
/// Return the current Object stream token without routing actions.
pub fn SessionObjectGroupWriter::token(
  self : SessionObjectGroupWriter,
) -> @session.ObjectStreamToken {
  self.writer.token()
}

///|
/// Run `SessionObjectGroupWriter::send` through the owning driver and route emitted actions.
pub fn SessionObjectGroupWriter::send(
  self : SessionObjectGroupWriter,
  payload : Bytes,
) -> Result[Unit, SessionOperationError] {
  let writer = self.writer
  self.operations.run_actions(fn() { writer.send(payload) })
}

///|
/// Run `SessionObjectGroupWriter::send_frame` through the owning driver and route emitted actions.
pub fn SessionObjectGroupWriter::send_frame(
  self : SessionObjectGroupWriter,
  frame : @protocol.SubgroupFrame,
) -> Result[Unit, SessionOperationError] {
  let writer = self.writer
  self.operations.run_actions(fn() { writer.send_frame(frame) })
}

///|
/// Run `SessionObjectGroupWriter::begin_object` through the owning driver and route emitted actions.
pub fn SessionObjectGroupWriter::begin_object(
  self : SessionObjectGroupWriter,
  payload_length : UInt64,
  properties~ : Bytes = b"",
) -> Result[SessionObjectWriter, SessionOperationError] {
  let writer = self.writer
  let operations = self.operations
  match
    operations.run_with_actions(fn() {
      writer.begin_object(payload_length, properties~)
    }) {
    Ok(object_writer) => Ok({ writer: object_writer, operations, })
    Err(error) => Err(error)
  }
}

///|
/// Run `SessionObjectGroupWriter::rotate` through the owning driver and route emitted actions.
pub fn SessionObjectGroupWriter::rotate(
  self : SessionObjectGroupWriter,
) -> Result[Unit, SessionOperationError] {
  let writer = self.writer
  self.operations.run_actions(fn() { writer.rotate() })
}

///|
/// Run `SessionObjectGroupWriter::finish` through the owning driver and route emitted actions.
pub fn SessionObjectGroupWriter::finish(
  self : SessionObjectGroupWriter,
) -> Result[Unit, SessionOperationError] {
  let writer = self.writer
  self.operations.run_actions(fn() { writer.finish() })
}

///|
/// Run `SessionObjectGroupWriter::abort` through the owning driver and route emitted actions.
pub fn SessionObjectGroupWriter::abort(
  self : SessionObjectGroupWriter,
  code : UInt64,
) -> Result[Unit, SessionOperationError] {
  let writer = self.writer
  self.operations.run_actions(fn() { writer.abort(code) })
}

///|
/// Driver-owned handle for an `ObjectWriter`. Writes and finish are routed
/// through the owning driver, and every call rechecks the driver's state.
struct SessionObjectWriter {
  writer : @session.ObjectWriter
  operations : SessionOperations
}

///|
/// Run `SessionObjectWriter::write` through the owning driver and route emitted actions.
pub fn SessionObjectWriter::write(
  self : SessionObjectWriter,
  chunk : Bytes,
) -> Result[Unit, SessionOperationError] {
  let writer = self.writer
  self.operations.run_actions(fn() { writer.write(chunk) })
}

///|
/// Run `SessionObjectWriter::finish` through the owning driver and route emitted actions.
pub fn SessionObjectWriter::finish(
  self : SessionObjectWriter,
) -> Result[Unit, SessionOperationError] {
  let writer = self.writer
  self.operations.run_actions(fn() { writer.finish() })
}
