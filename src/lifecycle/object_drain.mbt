///|
#warnings("-missing_doc")
pub struct ObjectDrainCounters {
  observed_streams : UInt64
  active_streams : UInt64
}

///|
/// Accounting state for the Object streams of a request that received
/// `PUBLISH_DONE`.
///
/// The fields are private and every transition is total: `note_open` and
/// `note_close` return `Err` instead of wrapping a counter, so a caller cannot
/// leave the state with `active_streams > observed_streams`. Callers hold this
/// value directly instead of keeping raw counters and rebuilding
/// `ObjectDrainCounters` with `from_counts`.
pub(all) struct ObjectDrainState {
  priv observed_streams : UInt64
  priv active_streams : UInt64
}

///|
/// Failure of an `ObjectDrainState` transition. The state is unchanged when a
/// transition fails.
#non_exhaustive
pub(all) enum ObjectDrainError {
  /// The observed stream count is already `2^64 - 1`.
  StreamCountExhausted
  /// `note_close` was called while no stream was active.
  NoActiveStream
}

///|
/// Proven outcome of an open transition. The proof prelude does not provide
/// the Why3 `result` constructors in logic, so the contracts attach to this
/// outcome type and the public `Result` API maps it directly.
priv enum ObjectDrainOpenOutcome {
  Opened(ObjectDrainState)
  OpenExhausted
}

///|
/// Proven outcome of a close transition; see `ObjectDrainOpenOutcome`.
priv enum ObjectDrainCloseOutcome {
  Closed(ObjectDrainState)
  CloseNoActiveStream
}

///|
#proof_pure
fn ObjectDrainCounters::observed_streams(self : ObjectDrainCounters) -> UInt64 {
  self.observed_streams
}

///|
#proof_pure
fn ObjectDrainCounters::active_streams(self : ObjectDrainCounters) -> UInt64 {
  self.active_streams
}

///|
/// Number of Object streams observed for the request.
#proof_pure
pub fn ObjectDrainState::observed_streams(self : ObjectDrainState) -> UInt64 {
  self.observed_streams
}

///|
/// Number of Object streams still active.
#proof_pure
pub fn ObjectDrainState::active_streams(self : ObjectDrainState) -> UInt64 {
  self.active_streams
}

///|
/// Accounting for counters that already satisfy
/// `active_streams <= observed_streams`.
///
/// This is a snapshot helper for callers that already own valid counters. New
/// code should hold an `ObjectDrainState` and use its transition methods so the
/// invariant is maintained by construction.
pub fn ObjectDrainCounters::from_counts(
  observed_streams : UInt64,
  active_streams : UInt64,
) -> ObjectDrainCounters where {
  proof_require: active_streams <= observed_streams,
  proof_ensure: result => {
    object_drain_from_counts_post(observed_streams, active_streams, result)
  },
} {
  { observed_streams, active_streams, }
}

///|
#warnings("-missing_doc")
pub fn ObjectDrainCounters::new() -> ObjectDrainCounters where {
  proof_ensure: result => object_drain_new_post(result),
} {
  { observed_streams: 0UL, active_streams: 0UL, }
}

///|
#warnings("-missing_doc")
pub fn ObjectDrainCounters::note_open(
  self : ObjectDrainCounters,
) -> ObjectDrainCounters where {
  proof_require: object_drain_inv(self),
  proof_require: self.observed_streams() < 0xffffffffffffffffUL,
  proof_require: self.active_streams() < 0xffffffffffffffffUL,
  proof_ensure: result => object_drain_open_post(self, result),
} {
  {
    observed_streams: self.observed_streams + 1UL,
    active_streams: self.active_streams + 1UL,
  }
}

///|
#warnings("-missing_doc")
pub fn ObjectDrainCounters::note_close(
  self : ObjectDrainCounters,
) -> ObjectDrainCounters where {
  proof_require: object_drain_inv(self),
  proof_require: 0UL < self.active_streams(),
  proof_ensure: result => object_drain_close_post(self, result),
} {
  {
    observed_streams: self.observed_streams,
    active_streams: self.active_streams - 1UL,
  }
}

///|
#warnings("-missing_doc")
pub fn ObjectDrainCounters::can_observe_stream(
  self : ObjectDrainCounters,
  done_stream_count : UInt64,
) -> Bool where {
  proof_ensure: result => {
    result == object_drain_can_observe_stream_pred(self, done_stream_count)
  },
} {
  self.observed_streams < done_stream_count
}

///|
/// Returns false when `done_stream_count` is below `observed_streams`; such a
/// count is inconsistent.
pub fn ObjectDrainCounters::can_begin(
  self : ObjectDrainCounters,
  done_stream_count : UInt64,
) -> Bool where {
  proof_ensure: result => {
    result == object_drain_can_begin_pred(self, done_stream_count)
  },
} {
  done_stream_count >= self.observed_streams
}

///|
/// Whether a PUBLISH_DONE with `done_stream_count` can release subscription
/// state. Exact counts require every observed stream to match and no stream to
/// remain active. `2^64-1` (the publisher could not compute Stream Count)
/// releases as soon as `active_streams` is 0 because waiting for the maximum
/// is impossible; Draft 22 §9.9 allows a timer or other mechanism, and the
/// tradeoff is that streams opened after release are discarded.
pub fn ObjectDrainCounters::ready(
  self : ObjectDrainCounters,
  done_stream_count : UInt64,
) -> Bool where {
  proof_ensure: result => {
    result == object_drain_ready_pred(self, done_stream_count)
  },
} {
  (
    done_stream_count == 0xffffffffffffffffUL ||
    self.observed_streams == done_stream_count
  ) &&
  self.active_streams == 0UL
}

///|
#warnings("-missing_doc")
pub fn ObjectDrainCounters::has_work(
  self : ObjectDrainCounters,
  has_pending_done : Bool,
) -> Bool where {
  proof_ensure: result => {
    result == object_drain_has_work_pred(self, has_pending_done)
  },
} {
  self.active_streams > 0UL || has_pending_done
}

///|
/// Starts with no observed and no active Object streams.
pub fn ObjectDrainState::new() -> ObjectDrainState where {
  proof_ensure: result => object_drain_state_new_post(result),
} {
  { observed_streams: 0UL, active_streams: 0UL, }
}

///|
fn ObjectDrainState::open_outcome(
  self : ObjectDrainState,
) -> ObjectDrainOpenOutcome where {
  proof_require: object_drain_state_inv(self),
  proof_ensure: result => object_drain_state_open_post(self, result),
} {
  if self.observed_streams == 0xffffffffffffffffUL {
    OpenExhausted
  } else {
    Opened({
      observed_streams: self.observed_streams + 1UL,
      active_streams: self.active_streams + 1UL,
    })
  }
}

///|
/// Records a newly opened Object stream.
///
/// Returns `Err(StreamCountExhausted)` when `observed_streams` is already
/// `2^64 - 1`; the state is unchanged in that case.
pub fn ObjectDrainState::note_open(
  self : ObjectDrainState,
) -> Result[ObjectDrainState, ObjectDrainError] {
  match self.open_outcome() {
    Opened(next) => Ok(next)
    OpenExhausted => Err(StreamCountExhausted)
  }
}

///|
fn ObjectDrainState::close_outcome(
  self : ObjectDrainState,
) -> ObjectDrainCloseOutcome where {
  proof_require: object_drain_state_inv(self),
  proof_ensure: result => object_drain_state_close_post(self, result),
} {
  if self.active_streams == 0UL {
    CloseNoActiveStream
  } else {
    Closed({
      observed_streams: self.observed_streams,
      active_streams: self.active_streams - 1UL,
    })
  }
}

///|
/// Records a closed Object stream.
///
/// Returns `Err(NoActiveStream)` when no stream is active; the state is
/// unchanged in that case.
pub fn ObjectDrainState::note_close(
  self : ObjectDrainState,
) -> Result[ObjectDrainState, ObjectDrainError] {
  match self.close_outcome() {
    Closed(next) => Ok(next)
    CloseNoActiveStream => Err(NoActiveStream)
  }
}

///|
/// Returns an immutable snapshot for the counter predicates.
pub fn ObjectDrainState::counters(
  self : ObjectDrainState,
) -> ObjectDrainCounters where {
  proof_require: object_drain_state_inv(self),
  proof_ensure: result => object_drain_state_counters_post(self, result),
} {
  ObjectDrainCounters::from_counts(self.observed_streams, self.active_streams)
}

///|
/// Whether a stream can still be observed for `done_stream_count`.
pub fn ObjectDrainState::can_observe_stream(
  self : ObjectDrainState,
  done_stream_count : UInt64,
) -> Bool where {
  proof_require: object_drain_state_inv(self),
  proof_ensure: result => {
    result ==
    object_drain_state_can_observe_stream_pred(self, done_stream_count)
  },
} {
  self.observed_streams < done_stream_count
}

///|
/// Returns false when `done_stream_count` is below `observed_streams`; such a
/// count is inconsistent.
pub fn ObjectDrainState::can_begin(
  self : ObjectDrainState,
  done_stream_count : UInt64,
) -> Bool where {
  proof_require: object_drain_state_inv(self),
  proof_ensure: result => {
    result == object_drain_state_can_begin_pred(self, done_stream_count)
  },
} {
  done_stream_count >= self.observed_streams
}

///|
/// Whether a PUBLISH_DONE with `done_stream_count` can release subscription
/// state. See `ObjectDrainCounters::ready` for the `2^64-1` rule.
pub fn ObjectDrainState::ready(
  self : ObjectDrainState,
  done_stream_count : UInt64,
) -> Bool where {
  proof_require: object_drain_state_inv(self),
  proof_ensure: result => {
    result == object_drain_state_ready_pred(self, done_stream_count)
  },
} {
  (
    done_stream_count == 0xffffffffffffffffUL ||
    self.observed_streams == done_stream_count
  ) &&
  self.active_streams == 0UL
}

///|
/// Whether the drain still has active streams or a pending PUBLISH_DONE.
pub fn ObjectDrainState::has_work(
  self : ObjectDrainState,
  has_pending_done : Bool,
) -> Bool where {
  proof_require: object_drain_state_inv(self),
  proof_ensure: result => {
    result == object_drain_state_has_work_pred(self, has_pending_done)
  },
} {
  self.active_streams > 0UL || has_pending_done
}
