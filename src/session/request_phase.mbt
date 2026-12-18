///|
/// Shared request lifecycle phase. Families use Pending before the peer
/// accepts the request, Accepted while the request is operational, and Terminal
/// once no protocol response or update can move it further.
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
