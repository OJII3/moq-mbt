///|
/// Browser send-queue budget backed directly by `@primitives.PendingBudget` so
/// the capacity and accounting rules have a single owner.
priv struct SendQueueBudget {
  mut state : @primitives.PendingBudget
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
  { state: @primitives.PendingBudget::new(max_count, max_bytes), }
}

///|
fn SendQueueBudget::has_capacity(self : SendQueueBudget, size : Int32) -> Bool {
  self.state.has_capacity(size)
}

///|
fn SendQueueBudget::try_acquire(
  self : SendQueueBudget,
  size : Int32,
) -> SendQueueReservation? {
  if !self.state.has_capacity(size) {
    return None
  }
  self.state = self.state.acquire(size)
  Some({ budget: self, size, released: false, })
}

///|
fn SendQueueReservation::release(self : SendQueueReservation) -> Unit {
  if self.released {
    return
  }
  self.released = true
  self.budget.state = self.budget.state.release(self.size)
}
