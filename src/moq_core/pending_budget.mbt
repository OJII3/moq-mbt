///|
#warnings("-missing_doc")
pub struct PendingBudget {
  max_count : Int32
  max_bytes : Int32
  pending_count : Int32
  pending_bytes : Int32
}

///|
#warnings("-missing_doc")
#proof_pure
pub fn PendingBudget::max_count(self : PendingBudget) -> Int32 {
  self.max_count
}

///|
#warnings("-missing_doc")
#proof_pure
pub fn PendingBudget::max_bytes(self : PendingBudget) -> Int32 {
  self.max_bytes
}

///|
#warnings("-missing_doc")
#proof_pure
pub fn PendingBudget::pending_count(self : PendingBudget) -> Int32 {
  self.pending_count
}

///|
#warnings("-missing_doc")
#proof_pure
pub fn PendingBudget::pending_bytes(self : PendingBudget) -> Int32 {
  self.pending_bytes
}

///|
/// Limits must be non-negative; the budget starts empty.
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
/// Requires state that already satisfies the accounting invariants.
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
/// Requires `0 <= size`. Reports whether one more pending write of `size` bytes
/// fits both count and byte limits.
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
/// Requires `0 <= size` and `has_capacity(size)`. Accounts for one admitted
/// pending write.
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
/// Requires `pending_count > 0`, `0 <= size`, and `size <= pending_bytes`.
/// Releases one pending write after it settles.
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
