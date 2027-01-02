///|
/// Whether a MsQuic transport status describes a permanent TLS, certificate,
/// ALPN/version negotiation, or protocol failure. MsQuic encodes TLS alerts
/// and certificate errors at or above `TLS_ERROR_BASE` (200000000); below that
/// the POSIX errno values differ between Linux and macOS. Timeouts,
/// connection refusal, unreachable peers, idle closes, and internal/aborted
/// failures stay retryable.
pub fn transport_status_is_permanent(status : Int32) -> Bool {
  if status >= 200000000 {
    return true
  }
  match @async.platform {
    Linux =>
      status == 126 ||
      status == 103 ||
      status == 92 ||
      status == 93 ||
      status == 71
    MacOS =>
      status == 126 ||
      status == 53 ||
      status == 42 ||
      status == 43 ||
      status == 100
    _ => false
  }
}

///|
/// Whether a session transport failure is permanent rather than retryable.
/// Only `Backend(code)` can be permanent; the status classification is
/// delegated to `transport_status_is_permanent`.
pub fn transport_failure_is_permanent(
  failure : @session.TransportFailure,
) -> Bool {
  match failure {
    Backend(code) => transport_status_is_permanent(code.to_int())
    Closed | Unavailable | QueueOverflow | Internal => false
    @session.TransportFailure::.. => false
  }
}

///|
/// Whether a MoQ session end is terminal (a permanent transport/TLS failure)
/// rather than a retryable close. Local and peer closes are retryable; a
/// transport failure is terminal only when its backend status is permanent.
pub fn session_end_is_terminal(end : @session.SessionEnd) -> Bool {
  match end {
    Local(_, _) | Peer(_) => false
    Transport(failure) => transport_failure_is_permanent(failure)
    @session.SessionEnd::.. => false
  }
}
