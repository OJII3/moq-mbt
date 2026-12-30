///|
/// The complete result of a state-changing session operation.
///
/// Ordering contract:
/// - `actions` are transport operations in dispatch order. The adapter must
///   execute them in this order.
/// - `notices` are application notifications in emission order, one per state
///   transition performed by the operation.
/// - A notice emitted by an operation is returned with that operation's
///   effects, never by a later call. A notice may name a token, request, or
///   stream from an action in the same value (for example
///   `DatagramQueuedNotice` carries the token of the returned `SendDatagram`).
/// - The two arrays are separate channels. Consumers must deliver all notices
///   and dispatch all actions from a value before starting the next
///   state-changing operation so the causal relationship between an action and
///   its notice is preserved.
/// - On `Err`, no effects are returned and notices emitted by the rejected
///   operation are discarded; a rejected operation never leaves queued notices.
#derive(Debug, Eq)
pub(all) struct SessionEffects {
  actions : Array[SessionAction]
  notices : Array[SessionNotice]
}

///|
#warnings("-missing_doc")
pub fn SessionEffects::actions(self : SessionEffects) -> Array[SessionAction] {
  self.actions
}

///|
#warnings("-missing_doc")
pub fn SessionEffects::notices(self : SessionEffects) -> Array[SessionNotice] {
  self.notices
}

///|
#warnings("-missing_doc")
pub fn SessionEffects::is_empty(self : SessionEffects) -> Bool {
  self.actions.is_empty() && self.notices.is_empty()
}

///|
#warnings("-missing_doc")
pub fn SessionEffects::empty() -> SessionEffects {
  { actions: [], notices: [], }
}

///|
fn Session::take_emitted_notices(
  self : Session,
  start : Int32,
) -> Array[SessionNotice] {
  self.notices.take_since(start)
}

///|
fn Session::effects_since(
  self : Session,
  start : Int32,
  actions : Array[SessionAction],
) -> SessionEffects {
  { actions, notices: self.take_emitted_notices(start), }
}
