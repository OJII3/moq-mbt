///|
/// Object stream accounting for one request that drains before PUBLISH_DONE
/// is delivered.
///
/// The fields stay immutable so each transition returns the next accounting
/// state. The pending PUBLISH_DONE slot itself is owned by the caller.
pub struct ObjectDrainCounters {
  observed_streams : UInt64
  active_streams : UInt64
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
/// Accounting for counters that already satisfy the invariant
/// `active_streams <= observed_streams`.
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
/// Accounting with no observed Object streams.
pub fn ObjectDrainCounters::new() -> ObjectDrainCounters where {
  proof_ensure: result => object_drain_new_post(result),
} {
  { observed_streams: 0UL, active_streams: 0UL, }
}

///|
/// Account for a newly observed Object stream.
///
/// The preconditions keep both counters in UInt64 range; the transition
/// preserves `active_streams <= observed_streams`.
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
/// Account for a closed Object stream.
///
/// The precondition `active_streams > 0` prevents underflow and preserves
/// `active_streams <= observed_streams`.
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
/// Whether another Object stream may be observed before a pending
/// PUBLISH_DONE that counts `done_stream_count` streams. Callers use `true`
/// while no PUBLISH_DONE is pending.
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
/// Whether a PUBLISH_DONE counting `done_stream_count` streams may begin
/// draining. A count below `observed_streams` is inconsistent.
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
/// Whether every stream counted by PUBLISH_DONE has been observed and every
/// observed stream has closed.
pub fn ObjectDrainCounters::ready(
  self : ObjectDrainCounters,
  done_stream_count : UInt64,
) -> Bool where {
  proof_ensure: result => {
    result == object_drain_ready_pred(self, done_stream_count)
  },
} {
  self.observed_streams == done_stream_count && self.active_streams == 0UL
}

///|
/// Whether the request still has drain work: an active Object stream or a
/// pending PUBLISH_DONE awaiting completion.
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
