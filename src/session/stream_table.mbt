///|
#derive(Eq)
priv enum StreamLifecycle {
  Active
  ClosedRoute
  Discarded
}

///|
/// One stream's complete session-side state. A `StreamId` has exactly one
/// entry in `StreamTable`; the entry owns the receive buffer, the stream kind,
/// the purpose reported by `StreamOpened`, the request route, the lifecycle
/// marker, and the Object/Fetch stream payloads.
priv struct StreamEntry {
  mut kind : InboundStreamKind?
  mut buffer : ByteQueue?
  mut purpose : StreamPurpose?
  mut route : RequestStreamOwner?
  mut lifecycle : StreamLifecycle
  mut incoming : IncomingObjectStream?
  mut outgoing : OutgoingObjectStream?
  mut ignored : IgnoredObjectStream?
  mut inbound_fetch : InboundFetchDataStream?
  mut outbound_fetch : OutgoingFetchDataStream?
}

///|
fn StreamEntry::new() -> StreamEntry {
  {
    kind: None,
    buffer: None,
    purpose: None,
    route: None,
    lifecycle: Active,
    incoming: None,
    outgoing: None,
    ignored: None,
    inbound_fetch: None,
    outbound_fetch: None,
  }
}

///|
fn StreamEntry::is_empty(self : StreamEntry) -> Bool {
  self.kind is None &&
  self.buffer is None &&
  self.purpose is None &&
  self.route is None &&
  self.lifecycle == Active &&
  self.incoming is None &&
  self.outgoing is None &&
  self.ignored is None &&
  self.inbound_fetch is None &&
  self.outbound_fetch is None
}

///|
/// The single stream index. All per-`StreamId` state (route, kind, receive
/// buffer, purpose, lifecycle, Object/Fetch payloads) lives in one entry; the
/// closed/discarded route FIFOs, early Object stream order, and the fetch
/// request-to-stream reverse index are derived bookkeeping owned here.
priv struct StreamTable {
  entries : Map[StreamId, StreamEntry]
  closed_routes : Array[StreamId]
  discarded_routes : Array[StreamId]
  early_streams : Array[StreamId]
  inbound_fetch_request_ids : Map[RequestId, StreamId]
}

///|
fn StreamTable::new() -> StreamTable {
  {
    entries: {},
    closed_routes: [],
    discarded_routes: [],
    early_streams: [],
    inbound_fetch_request_ids: {},
  }
}

///|
fn StreamTable::clear(self : StreamTable) -> Unit {
  self.entries.clear()
  self.closed_routes.clear()
  self.discarded_routes.clear()
  self.early_streams.clear()
  self.inbound_fetch_request_ids.clear()
}

///|
fn StreamTable::ensure_entry(
  self : StreamTable,
  stream : StreamId,
) -> StreamEntry {
  self.entries.get_or_init(stream, fn() { StreamEntry::new() })
}

///|
fn StreamTable::cleanup(self : StreamTable, stream : StreamId) -> Unit {
  match self.entries.get(stream) {
    Some(entry) => if entry.is_empty() { self.entries.remove(stream) }
    None => ()
  }
}

///|
/// Whether `stream` already carries session state. Mirrors the former
/// multi-map duplicate check: kind, route, receive buffer, unclassified
/// buffer, inbound fetch stream, or incoming Object stream.
fn StreamTable::is_known(self : StreamTable, stream : StreamId) -> Bool {
  match self.entries.get(stream) {
    None => false
    Some(entry) =>
      entry.kind is Some(_) ||
      entry.route is Some(_) ||
      entry.incoming is Some(_) ||
      entry.inbound_fetch is Some(_) ||
      entry.ignored is Some(_) ||
      (entry.kind is None && entry.buffer is Some(_))
  }
}

///|
fn StreamTable::owner(
  self : StreamTable,
  stream : StreamId,
) -> RequestStreamOwner? {
  match self.entries.get(stream) {
    Some(entry) => entry.route
    None => None
  }
}

///|
fn StreamTable::set_owner(
  self : StreamTable,
  stream : StreamId,
  owner : RequestStreamOwner,
) -> Unit {
  self.ensure_entry(stream).route = Some(owner)
}

///|
fn StreamTable::has_route(self : StreamTable, stream : StreamId) -> Bool {
  match self.entries.get(stream) {
    Some(entry) => entry.route is Some(_)
    None => false
  }
}

///|
fn StreamTable::stream_kind(
  self : StreamTable,
  stream : StreamId,
) -> InboundStreamKind? {
  match self.entries.get(stream) {
    Some(entry) => entry.kind
    None => None
  }
}

///|
fn StreamTable::set_stream_kind(
  self : StreamTable,
  stream : StreamId,
  kind : InboundStreamKind,
) -> Unit {
  self.ensure_entry(stream).kind = Some(kind)
}

///|
fn StreamTable::clear_stream_kind(
  self : StreamTable,
  stream : StreamId,
) -> Unit {
  match self.entries.get(stream) {
    Some(entry) => {
      entry.kind = None
      self.cleanup(stream)
    }
    None => ()
  }
}

///|
fn StreamTable::set_purpose(
  self : StreamTable,
  stream : StreamId,
  purpose : StreamPurpose,
) -> Unit {
  self.ensure_entry(stream).purpose = Some(purpose)
}

///|
fn StreamTable::inbound_buffer(
  self : StreamTable,
  stream : StreamId,
) -> ByteQueue? {
  match self.entries.get(stream) {
    Some(entry) => entry.buffer
    None => None
  }
}

///|
fn StreamTable::set_inbound_buffer(
  self : StreamTable,
  stream : StreamId,
  buffer : ByteQueue,
) -> Unit {
  self.ensure_entry(stream).buffer = Some(buffer)
}

///|
fn StreamTable::ensure_buffer(
  self : StreamTable,
  stream : StreamId,
  counter : BufferCounter,
) -> ByteQueue {
  let entry = self.ensure_entry(stream)
  match entry.buffer {
    Some(buffer) => buffer
    None => {
      let buffer = ByteQueue::tracked(counter)
      entry.buffer = Some(buffer)
      buffer
    }
  }
}

///|
fn StreamTable::release_inbound_buffer(
  self : StreamTable,
  stream : StreamId,
) -> Unit {
  match self.entries.get(stream) {
    Some(entry) => {
      match entry.buffer {
        Some(buffer) => buffer.clear()
        None => ()
      }
      entry.buffer = None
      self.cleanup(stream)
    }
    None => ()
  }
}

///|
fn StreamTable::has_inbound_buffer(
  self : StreamTable,
  stream : StreamId,
) -> Bool {
  match self.entries.get(stream) {
    Some(entry) =>
      match entry.buffer {
        Some(buffer) => !buffer.is_empty()
        None => false
      }
    None => false
  }
}

///|
fn StreamTable::unclassified_buffer(
  self : StreamTable,
  stream : StreamId,
) -> ByteQueue? {
  match self.entries.get(stream) {
    Some(entry) if entry.kind is None => entry.buffer
    _ => None
  }
}

///|
fn StreamTable::set_unclassified_buffer(
  self : StreamTable,
  stream : StreamId,
  buffer : ByteQueue,
) -> Unit {
  let entry = self.ensure_entry(stream)
  entry.kind = None
  entry.buffer = Some(buffer)
}

///|
fn StreamTable::release_unclassified_buffer(
  self : StreamTable,
  stream : StreamId,
) -> Unit {
  match self.entries.get(stream) {
    Some(entry) => {
      match entry.buffer {
        Some(buffer) => buffer.clear()
        None => ()
      }
      entry.buffer = None
      self.cleanup(stream)
    }
    None => ()
  }
}

///|
fn StreamTable::incoming(
  self : StreamTable,
  stream : StreamId,
) -> IncomingObjectStream? {
  match self.entries.get(stream) {
    Some(entry) => entry.incoming
    None => None
  }
}

///|
fn StreamTable::incoming_or_init(
  self : StreamTable,
  stream : StreamId,
  counter : BufferCounter,
) -> IncomingObjectStream {
  let entry = self.ensure_entry(stream)
  match entry.buffer {
    Some(_) => ()
    None => entry.buffer = Some(ByteQueue::tracked(counter))
  }
  match entry.incoming {
    Some(state) => state
    None => {
      let state = IncomingObjectStream::new()
      entry.incoming = Some(state)
      state
    }
  }
}

///|
fn StreamTable::release_incoming(self : StreamTable, stream : StreamId) -> Unit {
  match self.entries.get(stream) {
    Some(entry) => {
      match entry.incoming {
        Some(state) => {
          match entry.buffer {
            Some(buffer) => buffer.clear()
            None => ()
          }
          entry.buffer = None
          if state.early {
            self.remove_early_stream(stream)
            state.early = false
          }
        }
        None => ()
      }
      entry.incoming = None
      self.cleanup(stream)
    }
    None => ()
  }
}

///|
fn StreamTable::incoming_streams_for(
  self : StreamTable,
  request_id : RequestId,
) -> Array[StreamId] {
  let streams : Array[StreamId] = []
  for (stream, entry) in self.entries {
    match entry.incoming {
      Some(state) =>
        match state.route {
          Some(route) =>
            if route.request_id == request_id {
              streams.push(stream)
            }
          None => ()
        }
      None => ()
    }
  }
  streams
}

///|
fn StreamTable::ignore_stream(
  self : StreamTable,
  stream : StreamId,
  request_id : RequestId,
  counted_active : Bool,
) -> Unit {
  self.ensure_entry(stream).ignored = Some({ request_id, counted_active, })
}

///|
fn StreamTable::is_ignored(self : StreamTable, stream : StreamId) -> Bool {
  match self.entries.get(stream) {
    Some(entry) => entry.ignored is Some(_)
    None => false
  }
}

///|
fn StreamTable::remove_ignored(
  self : StreamTable,
  stream : StreamId,
) -> IgnoredObjectStream? {
  match self.entries.get(stream) {
    Some(entry) =>
      match entry.ignored {
        Some(ignored) => {
          entry.ignored = None
          self.cleanup(stream)
          Some(ignored)
        }
        None => None
      }
    None => None
  }
}

///|
fn StreamTable::outgoing(
  self : StreamTable,
  stream : StreamId,
) -> OutgoingObjectStream? {
  match self.entries.get(stream) {
    Some(entry) => entry.outgoing
    None => None
  }
}

///|
fn StreamTable::register_outgoing(
  self : StreamTable,
  stream : StreamId,
  outgoing : OutgoingObjectStream,
) -> Unit {
  self.ensure_entry(stream).outgoing = Some(outgoing)
}

///|
fn StreamTable::close_outgoing(
  self : StreamTable,
  stream : StreamId,
) -> OutgoingObjectStream? {
  match self.entries.get(stream) {
    Some(entry) =>
      match entry.outgoing {
        Some(outgoing) => {
          entry.outgoing = None
          entry.purpose = None
          self.cleanup(stream)
          Some(outgoing)
        }
        None => None
      }
    None => None
  }
}

///|
fn StreamTable::outgoing_streams_for(
  self : StreamTable,
  subscription_stream : StreamId,
) -> Array[StreamId] {
  let streams : Array[StreamId] = []
  for (stream, entry) in self.entries {
    match entry.outgoing {
      Some(outgoing) =>
        if outgoing.subscription_stream == subscription_stream {
          streams.push(stream)
        }
      None => ()
    }
  }
  streams
}

///|
fn StreamTable::has_outgoing_for(
  self : StreamTable,
  subscription_stream : StreamId,
) -> Bool {
  for (_, entry) in self.entries {
    match entry.outgoing {
      Some(outgoing) =>
        if outgoing.subscription_stream == subscription_stream {
          return true
        }
      None => ()
    }
  }
  false
}

///|
fn StreamTable::inbound_fetch(
  self : StreamTable,
  stream : StreamId,
) -> InboundFetchDataStream? {
  match self.entries.get(stream) {
    Some(entry) => entry.inbound_fetch
    None => None
  }
}

///|
fn StreamTable::set_inbound_fetch(
  self : StreamTable,
  stream : StreamId,
  data : InboundFetchDataStream,
  counter : BufferCounter,
) -> Unit {
  let entry = self.ensure_entry(stream)
  match entry.buffer {
    Some(_) => ()
    None => entry.buffer = Some(ByteQueue::tracked(counter))
  }
  self.inbound_fetch_request_ids[data.request_id] = stream
  entry.inbound_fetch = Some(data)
}

///|
fn StreamTable::release_inbound_fetch(
  self : StreamTable,
  stream : StreamId,
) -> Unit {
  match self.entries.get(stream) {
    Some(entry) => {
      match entry.inbound_fetch {
        Some(data) =>
          if self.inbound_fetch_request_ids.get(data.request_id) == Some(stream) {
            self.inbound_fetch_request_ids.remove(data.request_id)
          }
        None => ()
      }
      match entry.buffer {
        Some(buffer) => buffer.clear()
        None => ()
      }
      entry.buffer = None
      entry.inbound_fetch = None
      self.cleanup(stream)
    }
    None => ()
  }
}

///|
fn StreamTable::inbound_fetch_request_stream(
  self : StreamTable,
  request_id : RequestId,
) -> StreamId? {
  self.inbound_fetch_request_ids.get(request_id)
}

///|
fn StreamTable::outgoing_fetch(
  self : StreamTable,
  stream : StreamId,
) -> OutgoingFetchDataStream? {
  match self.entries.get(stream) {
    Some(entry) => entry.outbound_fetch
    None => None
  }
}

///|
fn StreamTable::set_outgoing_fetch(
  self : StreamTable,
  stream : StreamId,
  data : OutgoingFetchDataStream,
) -> Unit {
  self.ensure_entry(stream).outbound_fetch = Some(data)
}

///|
fn StreamTable::remove_outgoing_fetch(
  self : StreamTable,
  stream : StreamId,
) -> Unit {
  match self.entries.get(stream) {
    Some(entry) => {
      entry.outbound_fetch = None
      entry.purpose = None
      self.cleanup(stream)
    }
    None => ()
  }
}

///|
fn StreamTable::has_outgoing_fetch(self : StreamTable) -> Bool {
  for (_, entry) in self.entries {
    if entry.outbound_fetch is Some(_) {
      return true
    }
  }
  false
}

///|
fn StreamTable::add_early_stream(self : StreamTable, stream : StreamId) -> Unit {
  if !self.early_streams.contains(stream) {
    self.early_streams.push(stream)
  }
}

///|
fn StreamTable::remove_early_stream(
  self : StreamTable,
  stream : StreamId,
) -> Unit {
  match self.early_streams.search(stream) {
    Some(index) => ignore(self.early_streams.remove(index))
    None => ()
  }
}

///|
fn StreamTable::early_streams(self : StreamTable) -> Array[StreamId] {
  self.early_streams.copy()
}

///|
fn StreamTable::early_stream_count(self : StreamTable) -> UInt64 {
  self.early_streams.length().to_uint64()
}

///|
fn StreamTable::is_closed_route(self : StreamTable, stream : StreamId) -> Bool {
  match self.entries.get(stream) {
    Some(entry) => entry.lifecycle == ClosedRoute
    None => false
  }
}

///|
fn StreamTable::mark_closed_route(
  self : StreamTable,
  stream : StreamId,
) -> Unit {
  let entry = self.ensure_entry(stream)
  if entry.lifecycle != ClosedRoute {
    entry.lifecycle = ClosedRoute
    self.closed_routes.push(stream)
  }
}

///|
fn StreamTable::evict_closed_routes(
  self : StreamTable,
  limit : UInt64,
) -> Array[StreamId] {
  let evicted : Array[StreamId] = []
  if limit == 0UL {
    return evicted
  }
  while self.closed_routes.length().to_uint64() > limit {
    let oldest = self.closed_routes.remove(0)
    let entry = self.ensure_entry(oldest)
    entry.route = None
    entry.kind = Some(Discarded)
    entry.lifecycle = Discarded
    entry.purpose = None
    match entry.buffer {
      Some(buffer) => buffer.clear()
      None => ()
    }
    entry.buffer = None
    self.discarded_routes.push(oldest)
    evicted.push(oldest)
  }
  while self.discarded_routes.length().to_uint64() > limit {
    let expired = self.discarded_routes.remove(0)
    match self.entries.get(expired) {
      Some(entry) if entry.lifecycle == Discarded =>
        self.entries.remove(expired)
      _ => ()
    }
  }
  evicted
}

///|
fn StreamTable::clear_discarded_stream(
  self : StreamTable,
  stream : StreamId,
) -> Unit {
  match self.entries.get(stream) {
    Some(entry) =>
      if entry.lifecycle == Discarded {
        self.entries.remove(stream)
      } else {
        if entry.kind is Some(Discarded) {
          entry.kind = None
        }
        match entry.buffer {
          Some(buffer) => buffer.clear()
          None => ()
        }
        entry.buffer = None
        self.cleanup(stream)
      }
    None => ()
  }
  match self.discarded_routes.search(stream) {
    Some(index) => ignore(self.discarded_routes.remove(index))
    None => ()
  }
}

///|
fn StreamTable::has_active_work(self : StreamTable) -> Bool {
  for (_, entry) in self.entries {
    match entry.incoming {
      Some(state) => if !state.early { return true }
      None => ()
    }
    if entry.ignored is Some(_) ||
      entry.outgoing is Some(_) ||
      entry.outbound_fetch is Some(_) {
      return true
    }
  }
  false
}

///|
fn StreamTable::metadata_entry_count(self : StreamTable) -> UInt64 {
  self.closed_routes.length().to_uint64() +
  self.discarded_routes.length().to_uint64()
}
