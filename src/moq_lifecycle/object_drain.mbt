///|
#warnings("-missing_doc")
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
/// Accounting for counters that already satisfy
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
