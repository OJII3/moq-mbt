///|
test "request id allocation starts at zero" {
  let allocation = @lifecycle.allocate_request_id(0UL)
  assert_eq(allocation.request_id, 0UL)
  assert_eq(allocation.next, 2UL)
}

///|
test "request id allocation continues from two" {
  let first = @lifecycle.allocate_request_id(0UL)
  let second = @lifecycle.allocate_request_id(first.next)
  assert_eq(second.request_id, 2UL)
  assert_eq(second.next, 4UL)
}

///|
test "request id allocation accepts a large even cursor" {
  let allocation = @lifecycle.allocate_request_id(0xfffffffffffffffcUL)
  assert_eq(allocation.request_id, 0xfffffffffffffffcUL)
  assert_eq(allocation.next, 0xfffffffffffffffeUL)
}

///|
test "request ids are even and strictly increase" {
  let first = @lifecycle.allocate_request_id(0UL)
  let second = @lifecycle.allocate_request_id(first.next)
  let third = @lifecycle.allocate_request_id(second.next)
  assert_eq(first.request_id % 2UL, 0UL)
  assert_eq(second.request_id % 2UL, 0UL)
  assert_eq(third.request_id % 2UL, 0UL)
  assert_eq(first.next % 2UL, 0UL)
  assert_eq(second.next % 2UL, 0UL)
  assert_eq(third.next % 2UL, 0UL)
  assert_true(first.request_id < first.next)
  assert_true(second.request_id < second.next)
  assert_true(third.request_id < third.next)
  assert_true(first.request_id < second.request_id)
  assert_true(second.request_id < third.request_id)
  assert_eq(first.next, second.request_id)
  assert_eq(second.next, third.request_id)
}

///|
test "peek does not advance the cursor" {
  assert_eq(@lifecycle.peek_request_id(6UL), 6UL)
  assert_eq(@lifecycle.peek_request_id(6UL), 6UL)
  let allocation = @lifecycle.allocate_request_id(
    @lifecycle.peek_request_id(6UL),
  )
  assert_eq(allocation.request_id, 6UL)
  assert_eq(allocation.next, 8UL)
}

///|
test "server request id allocation keeps odd parity" {
  let first = @lifecycle.allocate_request_id(1UL)
  let second = @lifecycle.allocate_request_id(first.next)
  assert_eq(first.request_id, 1UL)
  assert_eq(first.next, 3UL)
  assert_eq(second.request_id, 3UL)
  assert_eq(second.next, 5UL)
  assert_eq(first.request_id % 2UL, 1UL)
  assert_eq(second.request_id % 2UL, 1UL)
}

///|
test "request id role allocation keeps client parity" {
  let first = @lifecycle.allocate_request_id_for_role(Client, 0UL).unwrap()
  assert_eq(first.request_id, 0UL)
  assert_eq(first.next, 2UL)
  let second = @lifecycle.allocate_request_id_for_role(Client, first.next).unwrap()
  assert_eq(second.request_id, 2UL)
  assert_eq(second.next, 4UL)
}

///|
test "request id role allocation keeps server parity" {
  let first = @lifecycle.allocate_request_id_for_role(Server, 1UL).unwrap()
  assert_eq(first.request_id, 1UL)
  assert_eq(first.next, 3UL)
  assert_true(
    @lifecycle.allocate_request_id_for_role(Server, 0UL) is Err(ParityMismatch),
  )
  assert_true(
    @lifecycle.allocate_request_id_for_role(Client, 1UL) is Err(ParityMismatch),
  )
}

///|
test "request id role allocation reports exhaustion without wrapping" {
  assert_true(
    @lifecycle.allocate_request_id_for_role(Client, 0xfffffffffffffffeUL)
    is Err(Exhausted),
  )
  assert_true(
    @lifecycle.allocate_request_id_for_role(Server, 0xffffffffffffffffUL)
    is Err(Exhausted),
  )
  let last_client = @lifecycle.allocate_request_id_for_role(
    Client,
    0xfffffffffffffffcUL,
  ).unwrap()
  assert_eq(last_client.request_id, 0xfffffffffffffffcUL)
  assert_eq(last_client.next, 0xfffffffffffffffeUL)
  let last_server = @lifecycle.allocate_request_id_for_role(
    Server,
    0xfffffffffffffffdUL,
  ).unwrap()
  assert_eq(last_server.request_id, 0xfffffffffffffffdUL)
  assert_eq(last_server.next, 0xffffffffffffffffUL)
}

///|
test "request id allocator advances preserving role parity" {
  let client = @lifecycle.RequestIdAllocator::new(Client)
  assert_eq(client.peek(), 0UL)
  let client_next = client.allocate().unwrap()
  assert_eq(client_next.peek(), 2UL)
  assert_eq(client_next.allocate().unwrap().peek(), 4UL)
  let server = @lifecycle.RequestIdAllocator::new(Server)
  assert_eq(server.peek(), 1UL)
  assert_eq(server.allocate().unwrap().peek(), 3UL)
}
