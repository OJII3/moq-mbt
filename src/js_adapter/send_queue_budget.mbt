///|
priv struct SendQueueBudget {
  max_count : Int32
  max_bytes : Int32
  mut pending_count : Int32
  mut pending_bytes : Int32
}

///|
fn SendQueueBudget::new(
  max_count : Int32,
  max_bytes : Int32,
) -> SendQueueBudget {
  let state = @moq_core.PendingBudget::new(max_count, max_bytes)
  {
    max_count,
    max_bytes,
    pending_count: state.pending_count(),
    pending_bytes: state.pending_bytes(),
  }
}

///|
fn SendQueueBudget::state(self : SendQueueBudget) -> @moq_core.PendingBudget {
  @moq_core.PendingBudget::from_counts(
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
fn SendQueueBudget::acquire(self : SendQueueBudget, size : Int32) -> Unit {
  let next = self.state().acquire(size)
  self.pending_count = next.pending_count()
  self.pending_bytes = next.pending_bytes()
}

///|
fn SendQueueBudget::release(self : SendQueueBudget, size : Int32) -> Unit {
  let next = self.state().release(size)
  self.pending_count = next.pending_count()
  self.pending_bytes = next.pending_bytes()
}
