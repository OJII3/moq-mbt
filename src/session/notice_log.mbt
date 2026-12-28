///|
/// Staging buffer for notices emitted during one session operation. Operations
/// mark the log before mutating state, return the notices emitted since the
/// mark through `SessionEffects`, and roll the log back on rejection so a
/// failed call never leaves a notice queued.
priv struct NoticeLog {
  mut items : Array[SessionNotice]
}

///|
fn NoticeLog::new() -> NoticeLog {
  { items: [], }
}

///|
fn NoticeLog::length(self : NoticeLog) -> Int32 {
  self.items.length()
}

///|
fn NoticeLog::push(self : NoticeLog, notice : SessionNotice) -> Unit {
  self.items.push(notice)
}

///|
fn NoticeLog::rollback(self : NoticeLog, start : Int32) -> Unit {
  if self.items.length() > start {
    self.items = self.items[0:start].to_owned()
  }
}

///|
/// Remove and return every notice emitted after `start`.
fn NoticeLog::take_since(
  self : NoticeLog,
  start : Int32,
) -> Array[SessionNotice] {
  if self.items.length() <= start {
    return []
  }
  let emitted = self.items[start:].to_owned()
  if start == 0 {
    self.items = []
  } else {
    self.items = self.items[0:start].to_owned()
  }
  emitted
}
