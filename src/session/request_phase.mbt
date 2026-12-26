///|
#derive(Eq)
priv enum RequestPhase {
  Pending
  Accepted
  Terminal
}

///|
fn RequestPhase::is_pending(self : RequestPhase) -> Bool {
  self == Pending
}

///|
fn RequestPhase::is_accepted(self : RequestPhase) -> Bool {
  self == Accepted
}

///|
fn RequestPhase::is_terminal(self : RequestPhase) -> Bool {
  self == Terminal
}
