///|
/// FIFO of immutable byte chunks backed by a cursor into the head chunk.
/// Appending a received chunk does not copy pending bytes, and consuming a
/// prefix only advances the cursor. Callers materialize contiguous `Bytes`
/// only when a decoder or handoff needs one.
priv struct ByteQueue {
  mut chunks : Array[Bytes]
  mut head : Int32
  mut head_offset : Int32
  mut total_length : Int32
}

///|
fn ByteQueue::new() -> ByteQueue {
  { chunks: [], head: 0, head_offset: 0, total_length: 0, }
}

///|
fn ByteQueue::length(self : ByteQueue) -> Int32 {
  self.total_length
}

///|
/// Bytes held by the queue's chunk array, including consumed prefixes of
/// chunks that are still referenced. `length` only reports unread bytes, so
/// callers that budget memory must use this value to account for partially
/// consumed chunks whose backing `Bytes` have not been released.
fn ByteQueue::retained_bytes(self : ByteQueue) -> Int32 {
  let mut total = 0
  for chunk in self.chunks {
    total += chunk.length()
  }
  total
}

///|
fn ByteQueue::is_empty(self : ByteQueue) -> Bool {
  self.total_length == 0
}

///|
fn ByteQueue::clear(self : ByteQueue) -> Unit {
  self.chunks = []
  self.head = 0
  self.head_offset = 0
  self.total_length = 0
}

///|
fn ByteQueue::append(self : ByteQueue, bytes : Bytes) -> Unit {
  if bytes.is_empty() {
    return
  }
  self.chunks.push(bytes)
  self.total_length += bytes.length()
}

///|
fn ByteQueue::append_queue(self : ByteQueue, other : ByteQueue) -> Unit {
  if other.is_empty() {
    other.clear()
    return
  }
  if self.is_empty() {
    self.chunks = other.chunks
    self.head = other.head
    self.head_offset = other.head_offset
    self.total_length = other.total_length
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
    self.chunks = self.chunks[self.head:].to_owned()
    self.head = 0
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
/// Return a zero-copy view when the requested range lies within one chunk.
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
/// Return a view of the queue prefix, materializing it once only when it spans
/// multiple chunks.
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
/// Remove all pending bytes into a detached queue without copying chunk data.
/// The receiver is left empty.
fn ByteQueue::take_remainder(self : ByteQueue) -> ByteQueue {
  let remainder = ByteQueue::{
    chunks: self.chunks,
    head: self.head,
    head_offset: self.head_offset,
    total_length: self.total_length,
  }
  self.clear()
  remainder
}

///|
/// Replace this queue's contents with `other`'s pending chunks without copying
/// chunk data. `other` is left empty.
fn ByteQueue::replace_with(self : ByteQueue, other : ByteQueue) -> Unit {
  self.chunks = other.chunks
  self.head = other.head
  self.head_offset = other.head_offset
  self.total_length = other.total_length
  other.clear()
}

///|
fn vi64_width_from_first_byte(first : Int32) -> Int32 {
  if first < 128 {
    1
  } else if first < 192 {
    2
  } else if first < 224 {
    3
  } else if first < 240 {
    4
  } else if first < 248 {
    5
  } else if first < 252 {
    6
  } else if first < 254 {
    7
  } else if first < 255 {
    8
  } else {
    9
  }
}

///|
/// Peek and decode a variable-length integer without materializing bytes.
fn ByteQueue::peek_vi64(self : ByteQueue, offset : Int32) -> (UInt64, Int32)? {
  let remaining = self.total_length - offset
  if remaining <= 0 {
    return None
  }
  if offset >= 0 && self.head < self.chunks.length() {
    let head_chunk = self.chunks[self.head]
    let head_pos = self.head_offset + offset
    if head_pos < head_chunk.length() {
      let first = head_chunk[head_pos].to_int()
      let width = vi64_width_from_first_byte(first)
      if remaining < width {
        return None
      }
      if head_pos + width <= head_chunk.length() {
        let mut value = (first & (0xff >> width)).to_uint64()
        let mut pos = head_pos + 1
        let end = head_pos + width
        while pos < end {
          value = (value << 8) | head_chunk[pos].to_uint64()
          pos += 1
        }
        return Some((value, width))
      }
    }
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
  let first = self.chunks[index][chunk_offset].to_int()
  let width = vi64_width_from_first_byte(first)
  if remaining < width {
    return None
  }
  let mut value = (first & (0xff >> width)).to_uint64()
  let mut read = 1
  let mut byte_index = index
  let mut byte_offset = chunk_offset + 1
  while read < width {
    while byte_index < self.chunks.length() &&
          byte_offset >= self.chunks[byte_index].length() {
      byte_index += 1
      byte_offset = 0
    }
    value = (value << 8) | self.chunks[byte_index][byte_offset].to_uint64()
    read += 1
    byte_offset += 1
  }
  Some((value, width))
}

///|
fn ByteQueue::peek_byte(self : ByteQueue, offset : Int32) -> Byte? {
  if offset < 0 || offset >= self.total_length {
    return None
  }
  if self.head < self.chunks.length() {
    let head_chunk = self.chunks[self.head]
    let head_pos = self.head_offset + offset
    if head_pos < head_chunk.length() {
      return Some(head_chunk[head_pos])
    }
  }
  let mut index = self.head
  let mut chunk_offset = self.head_offset + offset
  while index < self.chunks.length() {
    let chunk = self.chunks[index]
    if chunk_offset < chunk.length() {
      return Some(chunk[chunk_offset])
    }
    chunk_offset -= chunk.length()
    index += 1
  }
  None
}

///|
/// Decode one complete framed control message from the queue. Incomplete
/// frames are left untouched, and only a complete frame is materialized.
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
    Incomplete => Incomplete
  }
}

///|
/// Decode the next control frame without consuming it from `buffer`. Callers
/// use this to validate preconditions (such as clock initialization for a
/// timed GOAWAY) before the frame is removed from the stream buffer.
fn peek_next_control_frame(
  buffer : ByteQueue,
  context : @protocol.ControlStreamContext,
) -> @protocol.DecodeResult[@protocol.ControlMessage] {
  let frame_length = match buffer.peek_vi64(0) {
    None => return Incomplete
    Some((_, kind_width)) =>
      if buffer.length() < kind_width + 2 {
        return Incomplete
      } else {
        let high = match buffer.peek_byte(kind_width) {
          Some(value) => value.to_int()
          None => return Incomplete
        }
        let low = match buffer.peek_byte(kind_width + 1) {
          Some(value) => value.to_int()
          None => return Incomplete
        }
        kind_width + 2 + ((high << 8) | low)
      }
  }
  if buffer.length() < frame_length {
    return Incomplete
  }
  let frame = buffer.peek_prefix(frame_length)
  @protocol.decode_control_with_context(frame, context)
}

///|
/// Whether the buffered complete control frames include a GOAWAY with a
/// nonzero timeout. The scan is context-free for other frames and only
/// decodes GOAWAY frames, so callers can reject an event before processing
/// any of its frames when the session clock is not initialized.
fn buffer_has_timed_goaway(buffer : ByteQueue) -> Bool {
  let mut offset = 0
  while offset < buffer.length() {
    guard buffer.peek_vi64(offset) is Some((kind, kind_width)) else {
      return false
    }
    if buffer.length() - offset < kind_width + 2 {
      return false
    }
    let high = match buffer.peek_byte(offset + kind_width) {
      Some(value) => value.to_int()
      None => return false
    }
    let low = match buffer.peek_byte(offset + kind_width + 1) {
      Some(value) => value.to_int()
      None => return false
    }
    let frame_length = kind_width + 2 + ((high << 8) | low)
    if buffer.length() - offset < frame_length {
      return false
    }
    if kind == 0x10UL {
      let frame = buffer.peek_range(offset, frame_length)
      match @protocol.decode_control_with_context(frame, AnyStream) {
        Complete(GoAway(goaway), _) if goaway.timeout_ms > 0UL => return true
        _ => ()
      }
    }
    offset += frame_length
  }
  false
}

///|
/// Framing information for one complete incremental frame. `header_length`
/// stores the bytes needed to validate all header fields; `total_length` is the
/// complete frame length.
priv struct FrameScan {
  header_length : Int32
  total_length : Int32
}

///|
priv enum FrameScanResult {
  FrameScanIncomplete(Int32)
  FrameScanReady(FrameScan)
}

///|
fn read_vi64_from_view(view : BytesView, offset : Int32) -> (UInt64, Int32)? {
  let end = view.length()
  if offset >= end {
    return None
  }
  let first = view[offset].to_int()
  let width = vi64_width_from_first_byte(first)
  if end - offset < width {
    return None
  }
  let mut value = (first & (0xff >> width)).to_uint64()
  for i = 1; i < width; i = i + 1 {
    value = (value << 8) | view[offset + i].to_uint64()
  }
  Some((value, offset + width))
}

///|
fn scan_subgroup_frame_view(
  view : BytesView,
  has_properties : Bool,
) -> FrameScanResult {
  guard read_vi64_from_view(view, 0) is Some((_, delta_end)) else {
    return FrameScanIncomplete(0)
  }
  let validation_prefix = delta_end
  let mut offset = delta_end
  if has_properties {
    guard read_vi64_from_view(view, offset)
      is Some((properties_length, properties_start)) else {
      return FrameScanIncomplete(validation_prefix)
    }
    offset = properties_start
    let available = view.length().to_uint64() - offset.to_uint64()
    if properties_length > available {
      return FrameScanIncomplete(validation_prefix)
    }
    offset += properties_length.to_int()
  }
  guard read_vi64_from_view(view, offset)
    is Some((payload_length, payload_start)) else {
    return FrameScanIncomplete(validation_prefix)
  }
  if payload_length == 0UL {
    guard read_vi64_from_view(view, payload_start) is Some((_, total)) else {
      return FrameScanIncomplete(validation_prefix)
    }
    FrameScanReady({ header_length: total, total_length: total, })
  } else {
    let total = if payload_length > 2147483647UL - payload_start.to_uint64() {
      2147483647
    } else {
      payload_start + payload_length.to_int()
    }
    FrameScanReady({ header_length: payload_start, total_length: total, })
  }
}

///|
fn scan_subgroup_frame_chunks(
  buffer : ByteQueue,
  has_properties : Bool,
) -> FrameScanResult {
  guard buffer.peek_vi64(0) is Some((_, delta_width)) else {
    return FrameScanIncomplete(0)
  }
  let validation_prefix = delta_width
  let mut offset = delta_width
  if has_properties {
    guard buffer.peek_vi64(offset) is Some((properties_length, width)) else {
      return FrameScanIncomplete(validation_prefix)
    }
    offset += width
    let available = buffer.length().to_uint64() - offset.to_uint64()
    if properties_length > available {
      return FrameScanIncomplete(validation_prefix)
    }
    offset += properties_length.to_int()
  }
  guard buffer.peek_vi64(offset) is Some((payload_length, width)) else {
    return FrameScanIncomplete(validation_prefix)
  }
  let payload_start = offset + width
  if payload_length == 0UL {
    guard buffer.peek_vi64(payload_start) is Some((_, status_width)) else {
      return FrameScanIncomplete(validation_prefix)
    }
    let total = payload_start + status_width
    FrameScanReady({ header_length: total, total_length: total, })
  } else {
    let total = if payload_length > 2147483647UL - payload_start.to_uint64() {
      2147483647
    } else {
      payload_start + payload_length.to_int()
    }
    FrameScanReady({ header_length: payload_start, total_length: total, })
  }
}

///|
fn scan_subgroup_frame(
  buffer : ByteQueue,
  has_properties : Bool,
) -> FrameScanResult {
  match buffer.peek_contiguous_view(0, buffer.length()) {
    Some(view) => scan_subgroup_frame_view(view, has_properties)
    None => scan_subgroup_frame_chunks(buffer, has_properties)
  }
}

///|
fn scan_fetch_data_frame_view(view : BytesView) -> FrameScanResult {
  guard read_vi64_from_view(view, 0) is Some((flags, after_flags)) else {
    return FrameScanIncomplete(0)
  }
  let is_range_end = flags == 0x8cUL || flags == 0x10cUL || flags == 0x20cUL
  if (flags > 0x7fUL && !is_range_end) ||
    (is_range_end && ((flags & 0x08UL) == 0UL || (flags & 0x04UL) == 0UL)) {
    return FrameScanIncomplete(after_flags)
  }
  let has_group_delta = (flags & 0x08UL) != 0UL
  let has_object_delta = (flags & 0x04UL) != 0UL
  let subgroup_mode = flags & 0x03UL
  let mut offset = after_flags
  if has_group_delta {
    guard read_vi64_from_view(view, offset) is Some((_, next)) else {
      return FrameScanIncomplete(offset)
    }
    offset = next
  }
  if !is_range_end && (flags & 0x40UL) == 0UL && subgroup_mode == 3UL {
    guard read_vi64_from_view(view, offset) is Some((_, next)) else {
      return FrameScanIncomplete(offset)
    }
    offset = next
  }
  if has_object_delta {
    guard read_vi64_from_view(view, offset) is Some((_, next)) else {
      return FrameScanIncomplete(offset)
    }
    offset = next
  }
  if !is_range_end && (flags & 0x10UL) != 0UL {
    if offset >= view.length() {
      return FrameScanIncomplete(offset)
    }
    offset += 1
  }
  if !is_range_end && (flags & 0x20UL) != 0UL {
    guard read_vi64_from_view(view, offset)
      is Some((properties_length, properties_start)) else {
      return FrameScanIncomplete(offset)
    }
    let available = view.length().to_uint64() - properties_start.to_uint64()
    if properties_length > available {
      return FrameScanIncomplete(properties_start)
    }
    offset = properties_start + properties_length.to_int()
  }
  if is_range_end {
    return FrameScanReady({ header_length: offset, total_length: offset, })
  }
  guard read_vi64_from_view(view, offset)
    is Some((payload_length, payload_start)) else {
    return FrameScanIncomplete(offset)
  }
  let total = if payload_length > 2147483647UL - payload_start.to_uint64() {
    2147483647
  } else {
    payload_start + payload_length.to_int()
  }
  FrameScanReady({ header_length: payload_start, total_length: total, })
}

///|
fn scan_fetch_data_frame_chunks(buffer : ByteQueue) -> FrameScanResult {
  guard buffer.peek_vi64(0) is Some((flags, after_flags)) else {
    return FrameScanIncomplete(0)
  }
  let is_range_end = flags == 0x8cUL || flags == 0x10cUL || flags == 0x20cUL
  if (flags > 0x7fUL && !is_range_end) ||
    (is_range_end && ((flags & 0x08UL) == 0UL || (flags & 0x04UL) == 0UL)) {
    return FrameScanIncomplete(after_flags)
  }
  let has_group_delta = (flags & 0x08UL) != 0UL
  let has_object_delta = (flags & 0x04UL) != 0UL
  let subgroup_mode = flags & 0x03UL
  let mut offset = after_flags
  if has_group_delta {
    guard buffer.peek_vi64(offset) is Some((_, width)) else {
      return FrameScanIncomplete(offset)
    }
    offset += width
  }
  if !is_range_end && (flags & 0x40UL) == 0UL && subgroup_mode == 3UL {
    guard buffer.peek_vi64(offset) is Some((_, width)) else {
      return FrameScanIncomplete(offset)
    }
    offset += width
  }
  if has_object_delta {
    guard buffer.peek_vi64(offset) is Some((_, width)) else {
      return FrameScanIncomplete(offset)
    }
    offset += width
  }
  if !is_range_end && (flags & 0x10UL) != 0UL {
    if offset >= buffer.length() {
      return FrameScanIncomplete(offset)
    }
    offset += 1
  }
  if !is_range_end && (flags & 0x20UL) != 0UL {
    guard buffer.peek_vi64(offset) is Some((properties_length, width)) else {
      return FrameScanIncomplete(offset)
    }
    let properties_start = offset + width
    let available = buffer.length().to_uint64() - properties_start.to_uint64()
    if properties_length > available {
      return FrameScanIncomplete(properties_start)
    }
    offset = properties_start + properties_length.to_int()
  }
  if is_range_end {
    return FrameScanReady({ header_length: offset, total_length: offset, })
  }
  guard buffer.peek_vi64(offset) is Some((payload_length, width)) else {
    return FrameScanIncomplete(offset)
  }
  let payload_start = offset + width
  let total = if payload_length > 2147483647UL - payload_start.to_uint64() {
    2147483647
  } else {
    payload_start + payload_length.to_int()
  }
  FrameScanReady({ header_length: payload_start, total_length: total, })
}

///|
fn scan_fetch_data_frame(buffer : ByteQueue) -> FrameScanResult {
  match buffer.peek_contiguous_view(0, buffer.length()) {
    Some(view) => scan_fetch_data_frame_view(view)
    None => scan_fetch_data_frame_chunks(buffer)
  }
}
