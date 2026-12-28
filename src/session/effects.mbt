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
///
/// Operations return notices in this value instead of a separate queue, so a
/// caller cannot forget to drain them.
#derive(Debug, Eq)
pub(all) struct SessionEffects {
  actions : Array[SessionAction]
  notices : Array[SessionNotice]
}

///|
/// The transport actions to dispatch, in order.
pub fn SessionEffects::actions(self : SessionEffects) -> Array[SessionAction] {
  self.actions
}

///|
/// The notices to deliver to the application, in order.
pub fn SessionEffects::notices(self : SessionEffects) -> Array[SessionNotice] {
  self.notices
}

///|
/// Whether this result has neither actions nor notices.
pub fn SessionEffects::is_empty(self : SessionEffects) -> Bool {
  self.actions.is_empty() && self.notices.is_empty()
}

///|
/// An empty result with no actions and no notices.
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
