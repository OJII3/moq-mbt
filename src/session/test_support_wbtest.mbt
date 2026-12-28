///|
/// Test-only seams over the notice staging buffer: whitebox tests drive the
/// package-private action-only methods and drain the notices they leave
/// staged. The public effects API never leaves notices in the buffer.

///|
/// Drains notices left in the staging buffer by package-private action-only
/// methods. The public effects API returns notices with the actions that
/// produced them and leaves this buffer empty after every call, so this is an
/// internal seam for whitebox tests that drive the action-only methods.
fn Session::take_notices(self : Session) -> Array[SessionNotice] {
  self.notices.take_since(0)
}

///|
/// Number of notices left in the staging buffer by action-only calls. Notices
/// returned through `SessionEffects` are never left queued.
fn Session::pending_notice_count(self : Session) -> Int32 {
  self.notices.length()
}
