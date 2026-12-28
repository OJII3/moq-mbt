///|
priv struct ByteQueue {
  mut chunks : Array[Bytes]
  mut head : Int32
  mut head_offset : Int32
  mut total_length : Int32
  mut retained_total : Int32
  counter : BufferCounter?
}

///|
fn ByteQueue::new() -> ByteQueue {
  {
    chunks: [],
    head: 0,
    head_offset: 0,
    total_length: 0,
    retained_total: 0,
    counter: None,
  }
}

///|
/// A queue whose retained bytes are added to `counter` at every mutation.
fn ByteQueue::tracked(counter : BufferCounter) -> ByteQueue {
  {
    chunks: [],
    head: 0,
    head_offset: 0,
    total_length: 0,
    retained_total: 0,
    counter: Some(counter),
  }
}

///|
fn ByteQueue::length(self : ByteQueue) -> Int32 {
  self.total_length
}

///|
fn ByteQueue::retained_bytes(self : ByteQueue) -> Int32 {
  self.retained_total
}

///|
fn ByteQueue::is_empty(self : ByteQueue) -> Bool {
  self.total_length == 0
}

///|
fn ByteQueue::clear(self : ByteQueue) -> Unit {
  let released = self.retained_total
  self.chunks = []
  self.head = 0
  self.head_offset = 0
  self.total_length = 0
  self.retained_total = 0
  match self.counter {
    Some(counter) => counter.subtract(released)
    None => ()
  }
}

///|
fn ByteQueue::append(self : ByteQueue, bytes : Bytes) -> Unit {
  if bytes.is_empty() {
    return
  }
  self.chunks.push(bytes)
  self.total_length += bytes.length()
  self.retained_total += bytes.length()
  match self.counter {
    Some(counter) => counter.add(bytes.length())
    None => ()
  }
}

///|
fn ByteQueue::append_queue(self : ByteQueue, other : ByteQueue) -> Unit {
  if other.is_empty() {
    other.clear()
    return
  }
  if self.is_empty() {
    let moved = other.retained_total
    self.chunks = other.chunks
    self.head = other.head
    self.head_offset = other.head_offset
    self.total_length = other.total_length
    self.retained_total = other.retained_total
    match self.counter {
      Some(counter) => counter.add(moved)
      None => ()
    }
    match other.counter {
      Some(counter) => counter.subtract(moved)
      None => ()
    }
    other.retained_total = 0
    other.clear()
    return
  }
  for i = other.head; i < other.chunks.length(); i = i + 1 {
    let chunk = other.chunks[i]
    let start = if i == other.head { other.head_offset } else { 0 }
    if start == 0 {
      self.append(chunk)
    } else if start < chunk.length() {
      self.append(chunk[start:].to_owned())
    }
  }
  other.clear()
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
      self.total_length -= remaining
      return
    }
    remaining -= available
    self.total_length -= available
    self.head += 1
    self.head_offset = 0
  }
  if self.total_length == 0 {
    self.clear()
  } else if self.head > 0 && self.head * 2 >= self.chunks.length() {
    let mut dropped = 0
    for i = 0; i < self.head; i = i + 1 {
      dropped += self.chunks[i].length()
    }
    self.chunks = self.chunks[self.head:].to_owned()
    self.head = 0
    self.retained_total -= dropped
    match self.counter {
      Some(counter) => counter.subtract(dropped)
      None => ()
    }
  }
}

///|
fn ByteQueue::peek_range(
  self : ByteQueue,
  offset : Int32,
  count : Int32,
) -> Bytes {
  if count <= 0 {
    return b""
  }
  let mut index = self.head
  let mut chunk_offset = self.head_offset + offset
  while index < self.chunks.length() {
    let chunk = self.chunks[index]
    if chunk_offset < chunk.length() {
      break
    }
    chunk_offset -= chunk.length()
    index += 1
  }
  if index < self.chunks.length() {
    let chunk = self.chunks[index]
    if chunk_offset + count <= chunk.length() {
      if chunk_offset == 0 && count == chunk.length() {
        return chunk
      }
      return chunk[chunk_offset:chunk_offset + count].to_owned()
    }
  }
  let result = FixedArray::make(count, (0 : Byte))
  let mut copied = 0
  while copied < count {
    let chunk = self.chunks[index]
    let available = chunk.length() - chunk_offset
    let take = Int32::min(available, count - copied)
    result.blit_from_bytes(copied, chunk, chunk_offset, take)
    copied += take
    chunk_offset = 0
    index += 1
  }
  Bytes::from_array(result)
}

///|
fn ByteQueue::peek_prefix(self : ByteQueue, count : Int32) -> Bytes {
  self.peek_range(0, count)
}

///|
fn ByteQueue::peek_contiguous_view(
  self : ByteQueue,
  offset : Int32,
  count : Int32,
) -> BytesView? {
  if count <= 0 {
    return Some(b"".exact_view())
  }
  let mut index = self.head
  let mut chunk_offset = self.head_offset + offset
  while index < self.chunks.length() {
    let chunk = self.chunks[index]
    if chunk_offset < chunk.length() {
      break
    }
    chunk_offset -= chunk.length()
    index += 1
  }
  if index >= self.chunks.length() {
    return None
  }
  let chunk = self.chunks[index]
  if chunk_offset + count > chunk.length() {
    return None
  }
  Some(chunk[chunk_offset:chunk_offset + count])
}

///|
fn ByteQueue::peek_prefix_view(self : ByteQueue, count : Int32) -> BytesView {
  match self.peek_contiguous_view(0, count) {
    Some(view) => view
    None => self.peek_prefix(count)
  }
}

///|
fn ByteQueue::to_bytes(self : ByteQueue) -> Bytes {
  if self.total_length == 0 {
    return b""
  }
  self.peek_prefix(self.total_length)
}

///|
fn ByteQueue::take_remainder(self : ByteQueue) -> ByteQueue {
  let remainder = ByteQueue::{
    chunks: self.chunks,
    head: self.head,
    head_offset: self.head_offset,
    total_length: self.total_length,
    retained_total: self.retained_total,
    counter: self.counter,
  }
  // The remainder owns the bytes now; the shared counter total is unchanged.
  self.chunks = []
  self.head = 0
  self.head_offset = 0
  self.total_length = 0
  self.retained_total = 0
  remainder
}

///|
fn ByteQueue::replace_with(self : ByteQueue, other : ByteQueue) -> Unit {
  let moved = other.retained_total
  self.chunks = other.chunks
  self.head = other.head
  self.head_offset = other.head_offset
  self.total_length = other.total_length
  self.retained_total = other.retained_total
  match self.counter {
    Some(counter) => counter.add(moved)
    None => ()
  }
  match other.counter {
    Some(counter) => counter.subtract(moved)
    None => ()
  }
  other.retained_total = 0
  other.clear()
}

///|
/// Return the whole buffered suffix as one contiguous view, coalescing chunks
/// when a frame spans them. Wire parsing never happens here; callers pass the
/// view to the protocol scanners and decoders.
fn ByteQueue::view(self : ByteQueue) -> BytesView {
  if self.total_length == 0 || self.head >= self.chunks.length() {
    return b"".exact_view()
  }
  if self.head == self.chunks.length() - 1 {
    let chunk = self.chunks[self.head]
    if self.head_offset == 0 {
      return chunk
    }
    return chunk[self.head_offset:]
  }
  let flat = FixedArray::make(self.total_length, (0 : Byte))
  let mut copied = 0
  for i = self.head; i < self.chunks.length(); i = i + 1 {
    let chunk = self.chunks[i]
    let start = if i == self.head { self.head_offset } else { 0 }
    let length = chunk.length() - start
    if length > 0 {
      flat.blit_from_bytes(copied, chunk, start, length)
      copied += length
    }
  }
  let bytes = Bytes::from_array(flat)
  self.chunks = [bytes]
  self.head = 0
  self.head_offset = 0
  bytes
}

///|
fn ByteQueue::peek_vi64(self : ByteQueue, offset : Int32) -> (UInt64, Int32)? {
  match @vi64.decode_vi64_view(self.view(), offset, self.total_length) {
    Some((value, end)) => Some((value, end - offset))
    None => None
  }
}

///|
fn decode_next_control_frame(
  buffer : ByteQueue,
  context : @protocol.ControlStreamContext,
) -> @protocol.DecodeResult[@protocol.ControlMessage] {
  match peek_next_control_frame(buffer, context) {
    Complete(message, consumed) => {
      buffer.consume(consumed)
      Complete(message, consumed)
    }
    Invalid(error) => Invalid(error)
    Incomplete(needed) => Incomplete(needed)
  }
}

///|
fn peek_next_control_frame(
  buffer : ByteQueue,
  context : @protocol.ControlStreamContext,
) -> @protocol.DecodeResult[@protocol.ControlMessage] {
  let view = buffer.view()
  match @protocol.control_frame_length_view(view) {
    Complete(frame_length, _) =>
      if view.length() < frame_length {
        Incomplete(frame_length)
      } else {
        @protocol.decode_control_with_context_view(view[:frame_length], context)
      }
    Incomplete(needed) => Incomplete(needed)
    Invalid(error) => Invalid(error)
  }
}

///|
fn buffer_has_timed_goaway(buffer : ByteQueue) -> Bool {
  let view = buffer.view()
  let mut offset = 0
  while offset < view.length() {
    match @protocol.control_frame_length_view(view[offset:]) {
      Complete(frame_length, _) => {
        if view.length() - offset < frame_length {
          return false
        }
        let frame = view[offset:offset + frame_length]
        match @protocol.decode_control_with_context_view(frame, AnyStream) {
          Complete(GoAway(goaway), _) if goaway.timeout_ms > 0UL => return true
          _ => ()
        }
        offset += frame_length
      }
      _ => return false
    }
  }
  false
}

///|
priv struct FrameScan {
  header_validation_length : Int32
  total_length : Int32
}

///|
priv enum FrameScanResult {
  FrameScanIncomplete(Int32)
  FrameScanReady(FrameScan)
  FrameScanInvalid(@protocol.DecodeError)
}

///|
fn scan_subgroup_frame(
  buffer : ByteQueue,
  has_properties : Bool,
) -> FrameScanResult {
  let view = buffer.view()
  match @protocol.scan_subgroup_frame_view(view, has_properties) {
    Complete(extent, _) =>
      FrameScanReady({
        header_validation_length: extent.header_validation_length,
        total_length: extent.total_length,
      })
    Incomplete(_) => FrameScanIncomplete(view.length())
    Invalid(error) => FrameScanInvalid(error)
  }
}

///|
fn scan_fetch_data_frame(buffer : ByteQueue) -> FrameScanResult {
  let view = buffer.view()
  match @protocol.scan_fetch_data_frame_view(view) {
    Complete(extent, _) =>
      FrameScanReady({
        header_validation_length: extent.header_validation_length,
        total_length: extent.total_length,
      })
    Incomplete(_) => FrameScanIncomplete(view.length())
    Invalid(error) => FrameScanInvalid(error)
  }
}
