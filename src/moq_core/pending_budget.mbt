///|
/// Immutable pending-write budget state for admission and accounting.
pub struct PendingBudget {
  max_count : Int32
  max_bytes : Int32
  pending_count : Int32
  pending_bytes : Int32
}

///|
/// Configured maximum number of pending writes.
#proof_pure
pub fn PendingBudget::max_count(self : PendingBudget) -> Int32 {
  self.max_count
}

///|
/// Configured maximum number of pending bytes.
#proof_pure
pub fn PendingBudget::max_bytes(self : PendingBudget) -> Int32 {
  self.max_bytes
}

///|
/// Currently pending write count.
#proof_pure
pub fn PendingBudget::pending_count(self : PendingBudget) -> Int32 {
  self.pending_count
}

///|
/// Currently pending byte count.
#proof_pure
pub fn PendingBudget::pending_bytes(self : PendingBudget) -> Int32 {
  self.pending_bytes
}

///|
/// Start an empty budget within the given non-negative limits.
pub fn PendingBudget::new(
  max_count : Int32,
  max_bytes : Int32,
) -> PendingBudget where {
  proof_require: pending_budget_counts_inv(max_count, max_bytes, 0, 0),
  proof_ensure: result => {
    pending_budget_counts_inv(max_count, max_bytes, 0, 0) &&
    pending_budget_inv(result) &&
    result.max_count() == max_count &&
    result.max_bytes() == max_bytes &&
    result.pending_count() == 0 &&
    result.pending_bytes() == 0
  },
} {
  { max_count, max_bytes, pending_count: 0, pending_bytes: 0, }
}

///|
/// Rebuild a budget from state that already satisfies the accounting invariants.
pub fn PendingBudget::from_counts(
  max_count : Int32,
  max_bytes : Int32,
  pending_count : Int32,
  pending_bytes : Int32,
) -> PendingBudget where {
  proof_require: pending_budget_counts_inv(
    max_count, max_bytes, pending_count, pending_bytes,
  ),
  proof_ensure: result => {
    pending_budget_inv(result) &&
    result.max_count() == max_count &&
    result.max_bytes() == max_bytes &&
    result.pending_count() == pending_count &&
    result.pending_bytes() == pending_bytes
  },
} {
  { max_count, max_bytes, pending_count, pending_bytes, }
}

///|
/// Whether one more pending write of `size` bytes fits both count and byte
/// limits. A zero-byte write still needs a count slot.
pub fn PendingBudget::has_capacity(
  self : PendingBudget,
  size : Int32,
) -> Bool where {
  proof_require: pending_budget_inv(self) && 0 <= size,
  proof_ensure: result => {
    result == pending_budget_has_capacity_pred(self, size) &&
    (
      result →
      pending_budget_has_capacity_pred(self, size) &&
      self.pending_count() < self.max_count() &&
      size <= self.max_bytes() - self.pending_bytes()
    )
  },
} {
  self.pending_count < self.max_count &&
  size <= self.max_bytes - self.pending_bytes
}

///|
/// Account for one admitted pending write. Call only when `has_capacity` is
/// true so the resulting state remains within both limits.
pub fn PendingBudget::acquire(
  self : PendingBudget,
  size : Int32,
) -> PendingBudget where {
  proof_require: pending_budget_inv(self) &&
  0 <= size &&
  pending_budget_has_capacity_pred(self, size),
  proof_ensure: result => pending_budget_acquire_post(self, size, result),
} {
  {
    max_count: self.max_count,
    max_bytes: self.max_bytes,
    pending_count: self.pending_count + 1,
    pending_bytes: self.pending_bytes + size,
  }
}

///|
/// Release one pending write after it settles. The count and bytes being
/// released must be present in the current accounting.
pub fn PendingBudget::release(
  self : PendingBudget,
  size : Int32,
) -> PendingBudget where {
  proof_require: pending_budget_inv(self) &&
  0 <= size &&
  0 < self.pending_count &&
  size <= self.pending_bytes,
  proof_ensure: result => pending_budget_release_post(self, size, result),
} {
  {
    max_count: self.max_count,
    max_bytes: self.max_bytes,
    pending_count: self.pending_count - 1,
    pending_bytes: self.pending_bytes - size,
  }
}
