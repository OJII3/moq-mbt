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
  if !self.failed {
    self.route_session_actions(actions)
  }
  if self.failed || self.pumping {
    self.notify_update()
  } else {
    self.pump_inner(true)
    self.notify_update()
  }
  if self.failed {
    Some(Driver(self.failure_reason.unwrap()))
  } else {
    None
  }
}

///|
fn[T : SessionTransport] SessionDriver::fail_session_operation(
  self : SessionDriver[T],
  error : @session.SessionError,
) -> SessionOperationError {
  self.drain_session_notices()
  if self.failed || self.pumping {
    self.notify_update()
  } else {
    self.pump_inner(true)
    self.notify_update()
  }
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
/// Driver-owned handle for an `ObjectGroupWriter`. Every action-producing
/// operation is routed through the owning driver instead of returning actions.
struct SessionObjectGroupWriter {
  writer : @session.ObjectGroupWriter
  operations : SessionOperations
}

///|
/// Driver-owned handle for an `ObjectWriter`. Writes and finish are routed
/// through the owning driver, and every call rechecks the driver's state.
struct SessionObjectWriter {
  writer : @session.ObjectWriter
  operations : SessionOperations
}
