///|
priv struct SendQueueBudget {
  max_count : Int32
  max_bytes : Int32
  mut pending_count : Int32
  mut pending_bytes : Int32
}

///|
priv struct SendQueueReservation {
  budget : SendQueueBudget
  size : Int32
  mut released : Bool
}

///|
fn SendQueueBudget::new(
  max_count : Int32,
  max_bytes : Int32,
) -> SendQueueBudget {
  let state = @moq_primitives.PendingBudget::new(max_count, max_bytes)
  {
    max_count,
    max_bytes,
    pending_count: state.pending_count(),
    pending_bytes: state.pending_bytes(),
  }
}

///|
fn SendQueueBudget::state(
  self : SendQueueBudget,
) -> @moq_primitives.PendingBudget {
  @moq_primitives.PendingBudget::from_counts(
    self.max_count,
    self.max_bytes,
    self.pending_count,
    self.pending_bytes,
  )
}

///|
fn SendQueueBudget::has_capacity(self : SendQueueBudget, size : Int32) -> Bool {
  self.state().has_capacity(size)
}

///|
fn SendQueueBudget::try_acquire(
  self : SendQueueBudget,
  size : Int32,
) -> SendQueueReservation? {
  let state = self.state()
  if !state.has_capacity(size) {
    return None
  }
  let next = state.acquire(size)
  self.pending_count = next.pending_count()
  self.pending_bytes = next.pending_bytes()
  Some({ budget: self, size, released: false, })
}

///|
fn SendQueueReservation::release(self : SendQueueReservation) -> Unit {
  if self.released {
    return
  }
  self.released = true
  let next = self.budget.state().release(self.size)
  self.budget.pending_count = next.pending_count()
  self.budget.pending_bytes = next.pending_bytes()
}
