///|
fn Session::take_notices(self : Session) -> Array[SessionNotice] {
  self.notices.take_since(0)
}

///|
fn Session::pending_notice_count(self : Session) -> Int32 {
  self.notices.length()
}
