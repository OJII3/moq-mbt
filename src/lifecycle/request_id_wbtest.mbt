///|
test "request id allocator reports exhaustion at the last parity value" {
  let client_last = RequestIdAllocator::{
    role: Client,
    next: 0xfffffffffffffffeUL,
  }
  assert_true(client_last.allocate() is Err(Exhausted))
  let client_step = RequestIdAllocator::{
    role: Client,
    next: 0xfffffffffffffffcUL,
  }
  let after = client_step.allocate().unwrap()
  assert_eq(after.peek(), 0xfffffffffffffffeUL)
  assert_true(after.allocate() is Err(Exhausted))
  let server_step = RequestIdAllocator::{
    role: Server,
    next: 0xfffffffffffffffdUL,
  }
  let after_server = server_step.allocate().unwrap()
  assert_eq(after_server.peek(), 0xffffffffffffffffUL)
  assert_true(after_server.allocate() is Err(Exhausted))
}
