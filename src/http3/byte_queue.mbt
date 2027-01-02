///|
priv struct ByteQueue {
  mut chunks : Array[Bytes]
  mut head : Int32
  mut head_offset : Int32
  mut total : Int32
}

///|
fn ByteQueue::new() -> ByteQueue {
  { chunks: [], head: 0, head_offset: 0, total: 0, }
}

///|
fn ByteQueue::length(self : ByteQueue) -> Int32 {
  self.total
}

///|
fn ByteQueue::clear(self : ByteQueue) -> Unit {
  self.chunks = []
  self.head = 0
  self.head_offset = 0
  self.total = 0
}

///|
fn ByteQueue::append(self : ByteQueue, bytes : Bytes) -> Unit {
  if bytes.is_empty() {
    return
  }
  self.chunks.push(bytes)
  self.total += bytes.length()
}

///|
fn ByteQueue::peek_prefix(self : ByteQueue, count : Int32) -> Bytes {
  let take = if count < self.total { count } else { self.total }
  if take <= 0 {
    return b""
  }
  let chunk = self.chunks[self.head]
  let available = chunk.length() - self.head_offset
  if available >= take {
    if self.head_offset == 0 && take == chunk.length() {
      return chunk
    }
    return chunk[self.head_offset:self.head_offset + take].to_owned()
  }
  let output = FixedArray::make(take, (0 : Byte))
  let mut index = self.head
  let mut offset = self.head_offset
  let mut copied_total = 0
  while copied_total < take {
    let chunk = self.chunks[index]
    let available = chunk.length() - offset
    let remaining = take - copied_total
    let copied = if available < remaining { available } else { remaining }
    output.blit_from_bytes(copied_total, chunk, offset, copied)
    copied_total += copied
    offset = 0
    index += 1
  }
  Bytes::from_array(output)
}

///|
fn ByteQueue::consume(self : ByteQueue, count : Int32) -> Unit {
  if count <= 0 {
    return
  }
  let mut remaining = count
  while remaining > 0 {
    let chunk = self.chunks[self.head]
    let available = chunk.length() - self.head_offset
    if remaining < available {
      self.head_offset += remaining
      self.total -= remaining
      return
    }
    remaining -= available
    self.total -= available
    self.head += 1
    self.head_offset = 0
  }
  if self.total == 0 {
    self.clear()
  } else if self.head > 0 && self.head * 2 >= self.chunks.length() {
    self.chunks = self.chunks[self.head:].to_owned()
    self.head = 0
  }
}

///|
fn ByteQueue::take(self : ByteQueue, count : Int32) -> Bytes {
  let taken = self.peek_prefix(count)
  self.consume(count)
  taken
}

///|
fn ByteQueue::take_all(self : ByteQueue) -> Bytes {
  if self.total == 0 {
    self.clear()
    return b""
  }
  if self.head + 1 == self.chunks.length() {
    let chunk = self.chunks[self.head]
    let result = if self.head_offset == 0 {
      chunk
    } else {
      chunk[self.head_offset:].to_owned()
    }
    self.clear()
    return result
  }
  let result = self.peek_prefix(self.total)
  self.clear()
  result
}
