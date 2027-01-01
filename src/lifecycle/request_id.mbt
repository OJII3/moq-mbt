///|
/// Draft 22 §6.4.2.1 assigns even IDs starting at 0 to clients and odd IDs
/// starting at 1 to servers. Each allocation advances by two while preserving
/// the sender's parity, so callers replace their stored cursor with `next`
/// after sending the request that uses `request_id`.
pub struct RequestIdAllocation {
  request_id : UInt64
  next : UInt64
}

///|
#proof_pure
fn RequestIdAllocation::request_id(self : RequestIdAllocation) -> UInt64 {
  self.request_id
}

///|
#proof_pure
fn RequestIdAllocation::next(self : RequestIdAllocation) -> UInt64 {
  self.next
}

///|
/// The transport role that selects the Request ID parity: clients allocate even
/// IDs, servers allocate odd IDs (Draft 22 §6.4.2.1).
#derive(Eq, Debug)
pub(all) enum RequestIdRole {
  Client
  Server
}

///|
/// Failure of a Request ID allocation.
#non_exhaustive
pub(all) enum RequestIdError {
  /// The supplied cursor does not have the role's parity.
  ParityMismatch
  /// No Request ID with the role's parity remains allocatable.
  Exhausted
}

///|
/// Proven outcome of a role-aware allocation. The proof prelude does not
/// provide the Why3 `result` constructors in logic, so the contracts attach to
/// this outcome type and the public `Result` API maps it directly.
priv enum RequestIdRoleOutcome {
  RoleAllocated(RequestIdAllocation)
  RoleParityMismatch
  RoleExhausted
}

///|
/// Proven outcome of an allocator step; see `RequestIdRoleOutcome`.
priv enum RequestIdAllocatorOutcome {
  CursorAllocated(RequestIdAllocator)
  CursorExhausted
}

///|
/// Owns the Request ID cursor and its role parity. The fields are private and
/// `allocate` returns the advanced allocator, so callers cannot replace the
/// cursor with a value of the wrong parity or wrap past `2^64 - 1`.
pub(all) struct RequestIdAllocator {
  priv role : RequestIdRole
  priv next : UInt64
}

///|
#proof_pure
fn RequestIdAllocator::role(self : RequestIdAllocator) -> RequestIdRole {
  self.role
}

///|
#proof_pure
fn RequestIdAllocator::next(self : RequestIdAllocator) -> UInt64 {
  self.next
}

///|
#warnings("-missing_doc")
pub fn allocate_request_id(
  next : UInt64,
) -> RequestIdAllocation where {
  proof_require: request_id_cursor(next),
  proof_ensure: result => request_id_allocation_post(next, result),
} {
  { request_id: next, next: next + 2UL, }
}

///|
#warnings("-missing_doc")
pub fn peek_request_id(
  next : UInt64,
) -> UInt64 where {
  proof_ensure: result => result == next,
} {
  next
}

///|
fn allocate_request_id_for_role_outcome(
  role : RequestIdRole,
  next : UInt64,
) -> RequestIdRoleOutcome where {
  proof_ensure: result => request_id_role_allocation_post(role, next, result),
} {
  match role {
    Client =>
      if next % 2UL != 0UL {
        RoleParityMismatch
      } else if next > 0xfffffffffffffffdUL {
        RoleExhausted
      } else {
        RoleAllocated({ request_id: next, next: next + 2UL, })
      }
    Server =>
      if next % 2UL != 1UL {
        RoleParityMismatch
      } else if next > 0xfffffffffffffffdUL {
        RoleExhausted
      } else {
        RoleAllocated({ request_id: next, next: next + 2UL, })
      }
  }
}

///|
/// Allocates a Request ID for `role` from `next`.
///
/// The cursor must already have the role's parity; otherwise the allocation is
/// rejected with `Err(ParityMismatch)` and the caller's cursor is not advanced.
/// The returned `request_id` and `next` always have the role's parity.
/// Returns `Err(Exhausted)` when no allocatable ID remains without wrapping
/// the cursor.
pub fn allocate_request_id_for_role(
  role : RequestIdRole,
  next : UInt64,
) -> Result[RequestIdAllocation, RequestIdError] {
  match allocate_request_id_for_role_outcome(role, next) {
    RoleAllocated(allocation) => Ok(allocation)
    RoleParityMismatch => Err(ParityMismatch)
    RoleExhausted => Err(Exhausted)
  }
}

///|
/// Starts a Request ID allocator at the first ID for `role` (0 for clients, 1
/// for servers).
pub fn RequestIdAllocator::new(
  role : RequestIdRole,
) -> RequestIdAllocator where {
  proof_ensure: result => request_id_allocator_new_post(role, result),
} {
  {
    role,
    next: match role {
      Client => 0UL
      Server => 1UL
    },
  }
}

///|
/// Returns the ID that the next successful `allocate` will hand out.
pub fn RequestIdAllocator::peek(
  self : RequestIdAllocator,
) -> UInt64 where {
  proof_require: request_id_allocator_inv(self),
  proof_ensure: result => request_id_allocator_peek_post(self, result),
} {
  self.next
}

///|
fn RequestIdAllocator::allocate_outcome(
  self : RequestIdAllocator,
) -> RequestIdAllocatorOutcome where {
  proof_require: request_id_allocator_inv(self),
  proof_ensure: result => request_id_allocator_allocate_post(self, result),
} {
  if self.next > 0xfffffffffffffffdUL {
    CursorExhausted
  } else {
    CursorAllocated({ role: self.role, next: self.next + 2UL, })
  }
}

///|
/// Advances the allocator by two, preserving the role's parity.
///
/// The ID for a successful allocation is the value returned by `peek` before
/// this call. Returns `Err(Exhausted)` without advancing when the next ID
/// cannot be followed by another same-parity ID within `UInt64`.
pub fn RequestIdAllocator::allocate(
  self : RequestIdAllocator,
) -> Result[RequestIdAllocator, RequestIdError] {
  match self.allocate_outcome() {
    CursorAllocated(next) => Ok(next)
    CursorExhausted => Err(Exhausted)
  }
}
