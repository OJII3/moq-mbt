///|
test "ByteQueue appends chunks and consumes prefixes without changing bytes" {
  let queue = ByteQueue::new()
  assert_true(queue.is_empty())
  queue.append(b"ab")
  queue.append(b"")
  queue.append(b"cdef")
  assert_eq(queue.length(), 6)
  assert_eq(queue.to_bytes(), b"abcdef")
  assert_eq(queue.peek_prefix(4), b"abcd")
  assert_eq(queue.peek_range(2, 3), b"cde")
  queue.consume(2)
  assert_eq(queue.length(), 4)
  assert_eq(queue.to_bytes(), b"cdef")
  assert_eq(queue.peek_prefix(1), b"c")
  queue.consume(4)
  assert_true(queue.is_empty())
  assert_eq(queue.to_bytes(), b"")
}

///|
test "ByteQueue keeps compaction and chunk handoff consistent" {
  let source = ByteQueue::new()
  source.append(b"abcdef")
  source.consume(2)
  assert_eq(source.peek_range(1, 3), b"def")
  let destination = ByteQueue::new()
  destination.append(b"01")
  destination.append_queue(source)
  assert_true(source.is_empty())
  assert_eq(destination.to_bytes(), b"01cdef")

  let remainder = destination.take_remainder()
  assert_true(destination.is_empty())
  assert_eq(remainder.length(), 6)
  let replacement = ByteQueue::new()
  replacement.append(b"xy")
  destination.replace_with(replacement)
  assert_true(replacement.is_empty())
  assert_eq(destination.to_bytes(), b"xy")
  assert_eq(remainder.to_bytes(), b"01cdef")
}

///|
test "ByteQueue handles many one-byte appends and partial consumes" {
  let expected = Bytes::makei(1024, fn(i) { (i % 251).to_byte() })
  let queue = ByteQueue::new()
  for i = 0; i < expected.length(); i = i + 1 {
    queue.append(expected[i:i + 1].to_owned())
  }
  assert_eq(queue.length(), expected.length())
  assert_eq(queue.to_bytes(), expected)
  queue.consume(17)
  queue.append(expected[:5].to_owned())
  assert_eq(queue.length(), expected.length() - 12)
  assert_eq(queue.peek_prefix(20), expected[17:37].to_owned())
  assert_eq(
    queue.to_bytes(),
    expected[17:].to_owned() + expected[:5].to_owned(),
  )
}
