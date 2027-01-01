///|
let frame_buffer_overhead_bytes : UInt64 = 16UL

///|
fn buffer_would_exceed(current : UInt64, added : UInt64, cap : UInt64) -> Bool {
  if added > cap {
    return true
  }
  current > cap - added
}

///|
/// Accounting scope for `BufferBudget`: send-buffer bytes belong to one
/// connection and to the aggregate, track-cache bytes belong to the cache
/// budget and the aggregate retained total.
priv enum BufferScope {
  Connection(Int64)
  Cache
}

///|
/// Single accounting owner for the relay's aggregate send-buffer bytes, its
/// per-connection send-buffer bytes, and its track-cache bytes. Owners keep
/// their per-destination sub-budget fields and update them together with this
/// budget through `add` / `release`. Per-connection entries exist only while
/// that connection holds a non-zero send-buffer charge.
priv struct BufferBudget {
  mut buffered : UInt64
  mut cached : UInt64
  connections : Map[Int64, UInt64]
}

///|
fn BufferBudget::new() -> BufferBudget {
  { buffered: 0UL, cached: 0UL, connections: {}, }
}

///|
fn saturating_sub(current : UInt64, bytes : UInt64) -> UInt64 {
  if bytes >= current {
    0UL
  } else {
    current - bytes
  }
}

///|
fn BufferBudget::add(
  self : BufferBudget,
  scope : BufferScope,
  bytes : UInt64,
) -> Unit {
  if bytes == 0UL {
    return
  }
  match scope {
    Connection(connection_id) => {
      self.buffered = self.buffered + bytes
      let current = self.connections.get(connection_id).unwrap_or(0UL)
      self.connections[connection_id] = current + bytes
    }
    Cache => self.cached = self.cached + bytes
  }
}

///|
fn BufferBudget::release(
  self : BufferBudget,
  scope : BufferScope,
  bytes : UInt64,
) -> Unit {
  match scope {
    Connection(connection_id) => {
      self.buffered = saturating_sub(self.buffered, bytes)
      let current = self.connections.get(connection_id).unwrap_or(0UL)
      let remaining = saturating_sub(current, bytes)
      if remaining == 0UL {
        self.connections.remove(connection_id)
      } else {
        self.connections[connection_id] = remaining
      }
    }
    Cache => self.cached = saturating_sub(self.cached, bytes)
  }
}

///|
/// Releases any send-buffer bytes still recorded for `connection_id` and drops
/// its entry. Connection cleanup calls this after releasing the connection's
/// own buffers so no per-connection accounting entry survives the connection.
fn BufferBudget::remove_connection(
  self : BufferBudget,
  connection_id : Int64,
) -> Unit {
  match self.connections.remove_and_get(connection_id) {
    Some(bytes) => self.buffered = saturating_sub(self.buffered, bytes)
    None => ()
  }
}

///|
fn BufferBudget::connection_bytes(
  self : BufferBudget,
  connection_id : Int64,
) -> UInt64 {
  self.connections.get(connection_id).unwrap_or(0UL)
}

///|
fn BufferBudget::buffered_bytes(self : BufferBudget) -> UInt64 {
  self.buffered
}

///|
fn BufferBudget::cache_bytes(self : BufferBudget) -> UInt64 {
  self.cached
}

///|
fn BufferBudget::retained_bytes(self : BufferBudget) -> UInt64 {
  self.buffered + self.cached
}

///|
fn BufferBudget::clear(self : BufferBudget) -> Unit {
  self.buffered = 0UL
  self.cached = 0UL
  self.connections.clear()
}

///|
fn subgroup_frame_bytes(frame : @protocol.SubgroupFrame) -> UInt64 {
  frame_buffer_overhead_bytes +
  frame.properties.length().to_uint64() +
  frame.payload.length().to_uint64()
}

///|
fn object_datagram_bytes(datagram : @protocol.ObjectDatagram) -> UInt64 {
  frame_buffer_overhead_bytes +
  datagram.properties.length().to_uint64() +
  datagram.payload.length().to_uint64()
}

///|
fn upstream_fetch_frame_bytes(frame : UpstreamFetchFrame) -> UInt64 {
  frame_buffer_overhead_bytes +
  (match frame {
    UpstreamFetchObject(object, _) =>
      object.properties.length().to_uint64() +
      object.payload.length().to_uint64()
    UpstreamFetchRangeEnd(_) => 0UL
  })
}
