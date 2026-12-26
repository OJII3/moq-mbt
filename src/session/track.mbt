///|
/// Errors from request-stream and track state handling.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum TrackSessionError {
  AliasMismatch
  UnexpectedMessage
  IncompleteObjectStream
  ObjectIdNotIncreasing
  ObjectStreamsStillOpen
}

///|
pub extend TrackSessionError with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend TrackSessionError with Eq::{equal, not_equal}
