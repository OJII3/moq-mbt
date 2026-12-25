///|
/// Fixed per-frame cost counted against a destination buffer even when a
/// frame carries no properties or payload bytes.
let frame_buffer_overhead_bytes : UInt64 = 16UL

///|
/// Whether adding `added` bytes to a buffer already holding `current` bytes
/// would exceed `cap`.
fn buffer_would_exceed(current : UInt64, added : UInt64, cap : UInt64) -> Bool {
  if added > cap {
    return true
  }
  current > cap - added
}

///|
/// Frame bytes counted against one destination's relay buffer.
fn subgroup_frame_bytes(frame : @protocol.SubgroupFrame) -> UInt64 {
  frame_buffer_overhead_bytes +
  frame.properties.length().to_uint64() +
  frame.payload.length().to_uint64()
}

///|
/// FETCH frame bytes counted against one destination's relay buffer.
fn upstream_fetch_frame_bytes(frame : UpstreamFetchFrame) -> UInt64 {
  frame_buffer_overhead_bytes +
  (match frame {
    UpstreamFetchObject(object) =>
      object.properties.length().to_uint64() +
      object.payload.length().to_uint64()
    UpstreamFetchRangeEnd(_) => 0UL
  })
}
