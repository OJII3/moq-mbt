///|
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
