///|
#warnings("-missing_doc")
#derive(Debug, Eq)
pub(all) enum SessionOperationError {
  Session(@session.SessionError)
  Driver(SessionDriverFailureReason)
}

///|
#warnings("-missing_doc")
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
        @session.TransportFailure::.. => "Transport failed"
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
/// Runs session operations through an owning `SessionDriver`: notices are
/// drained into the driver, the shared clock advances at operation boundaries,
/// and actions are routed through the driver's queue and pump instead of being
/// returned to the caller.
///
/// Effect-returning operations (including generated `_effects` wrappers) run
/// through `prepare` and `commit`: the clock is advanced and pending notices
/// are drained before the session call, and the returned effects are routed and
/// pumped afterwards. Operations generated as `direct` are pure reads of
/// session state: they do not produce actions or notices, do not advance the
/// clock, and never observe or record driver failure. Callers that need the
/// clock advanced or effects collected call an effect-returning operation or
/// `SessionDriver::pump`.
struct SessionOperations {
  session : @session.Session
  prepare : () -> SessionOperationError?
  commit : (@session.SessionEffects) -> SessionOperationError?
  fail : (@session.SessionError) -> SessionOperationError
  is_driver_closed : () -> Bool
  is_backpressured : () -> Bool
  is_driver_failed : () -> Bool
}

///|
/// Independent of the session's own closed state; `is_closed` reports either.
pub fn SessionOperations::failed(self : SessionOperations) -> Bool {
  (self.is_driver_failed)()
}

///|
/// While true, stop issuing new operations and drain notices, opened streams,
/// and pending work until this returns false. Operations already accepted are
/// retained in order and are never duplicated.
pub fn SessionOperations::backpressured(self : SessionOperations) -> Bool {
  (self.is_backpressured)()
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
  effects : @session.SessionEffects,
) -> SessionOperationError? {
  if !self.failed {
    self.route_session_effects(effects)
  } else {
    self.drain_session_notices()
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
#warnings("-missing_doc")
pub fn[T : SessionTransport] SessionDriver::operations(
  self : SessionDriver[T],
) -> SessionOperations {
  let session = self.session
  {
    session,
    prepare: fn() { self.prepare_session_operation() },
    commit: fn(effects) { self.commit_session_operation(effects) },
    fail: fn(error) { self.fail_session_operation(error) },
    is_driver_closed: fn() { self.is_closed() },
    is_backpressured: fn() { self.backpressured() },
    is_driver_failed: fn() { self.failed() },
  }
}

///|
fn[A] SessionOperations::run_with_effects(
  self : SessionOperations,
  operation : () -> Result[(A, @session.SessionEffects), @session.SessionError],
) -> Result[A, SessionOperationError] {
  match (self.prepare)() {
    Some(error) => Err(error)
    None =>
      match operation() {
        Ok((value, effects)) =>
          match (self.commit)(effects) {
            None => Ok(value)
            Some(error) => Err(error)
          }
        Err(error) => Err((self.fail)(error))
      }
  }
}

///|
fn SessionOperations::run_effects(
  self : SessionOperations,
  operation : () -> Result[@session.SessionEffects, @session.SessionError],
) -> Result[Unit, SessionOperationError] {
  self.run_with_effects(fn() {
    match operation() {
      Ok(effects) => Ok(((), effects))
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
          match (self.commit)(@session.SessionEffects::empty()) {
            None => Ok(value)
            Some(error) => Err(error)
          }
        Err(error) => Err((self.fail)(error))
      }
  }
}

///|
#warnings("-missing_doc")
struct SessionObjectGroupWriter {
  writer : @session.ObjectGroupWriter
  operations : SessionOperations
}

///|
#warnings("-missing_doc")
struct SessionObjectWriter {
  writer : @session.ObjectWriter
  operations : SessionOperations
}
