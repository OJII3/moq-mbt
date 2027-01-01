///|
priv struct TrackGroupIdCursor {
  track : @protocol.TrackName
  mut next : UInt64
}

///|
priv struct EvictedFetchTombstone {
  request_id : RequestId
  locally_initiated : Bool
  error_code : UInt64
}

///|
/// The single owner of every request record. `records` is indexed by
/// `RequestKey`; aliases, per-request published locations, joining locations,
/// and child links live on the record. `records_by_request_id` and `aliases`
/// are derived indexes maintained only by this table.
priv struct RequestTable {
  records : Map[RequestKey, RequestRecord]
  aliases : Map[TrackAlias, RequestId]
  records_by_request_id : Map[RequestId, Array[RequestKey]]
  group_id_cursors : Array[TrackGroupIdCursor]
  mut next_track_alias : UInt64
  evicted_fetches : Array[EvictedFetchTombstone]
  application_namespaces : Array[@protocol.TrackNamespace]
  peer_request_ids : Map[RequestId, StreamId]
  peer_update_ids : Map[RequestId, StreamId]
  peer_update_id_history : Array[RequestId]
}

///|
fn RequestTable::new() -> RequestTable {
  {
    records: {},
    aliases: {},
    records_by_request_id: {},
    group_id_cursors: [],
    next_track_alias: 1UL,
    evicted_fetches: [],
    application_namespaces: [],
    peer_request_ids: {},
    peer_update_ids: {},
    peer_update_id_history: [],
  }
}

///|
fn RequestTable::clear(self : RequestTable) -> Unit {
  self.records.clear()
  self.aliases.clear()
  self.records_by_request_id.clear()
  self.group_id_cursors.clear()
  self.evicted_fetches.clear()
  self.application_namespaces.clear()
  self.peer_request_ids.clear()
  self.peer_update_ids.clear()
  self.peer_update_id_history.clear()
}

///|
fn RequestTable::record(
  self : RequestTable,
  key : RequestKey,
) -> RequestRecord? {
  self.records.get(key)
}

///|
fn RequestTable::all_keys(self : RequestTable) -> Array[RequestKey] {
  let keys : Array[RequestKey] = []
  for (key, _) in self.records {
    keys.push(key)
  }
  keys
}

///|
fn RequestTable::insert(
  self : RequestTable,
  key : RequestKey,
  payload : RequestPayload,
  request_id : RequestId?,
) -> Unit {
  let record = RequestRecord::new(payload, request_id)
  self.records[key] = record
  match request_id {
    Some(id) =>
      match self.records_by_request_id.get(id) {
        Some(keys) => if !keys.contains(key) { keys.push(key) }
        None => self.records_by_request_id[id] = [key]
      }
    None => ()
  }
  self.on_record_inserted(key, record)
}

///|
fn RequestTable::on_record_inserted(
  self : RequestTable,
  key : RequestKey,
  record : RequestRecord,
) -> Unit {
  match key {
    PublishedSubscriptionRecord(stream) =>
      match record.payload {
        PublishedSubscriptionPayload(subscription) =>
          self.link_subscription_to_publisher(
            subscription.publisher_request_id,
            stream,
          )
        _ => ()
      }
    InboundSubscriptionRecord(stream) =>
      match record.payload {
        InboundSubscriptionPayload(inbound) =>
          if inbound.publisher_request_id is None &&
            !inbound.core.state.is_terminal() {
            self.link_pending_inbound_subscription(stream, inbound.track)
          }
        _ => ()
      }
    TrackRequestRecord(_) =>
      match record.payload {
        TrackRequestPayload(request) =>
          if request.kind == Publishing {
            self.link_publishing_track_to_pending_inbound(record, request)
          }
        _ => ()
      }
    FetchRecord(request_id) =>
      match record.payload {
        FetchPayload(fetch) =>
          if fetch.fill {
            match fetch.fill_owner {
              Some(owner) => self.link_child_fetch(owner, request_id)
              None => ()
            }
          }
        _ => ()
      }
    _ => ()
  }
}

///|
fn RequestTable::link_subscription_to_publisher(
  self : RequestTable,
  publisher_request_id : RequestId,
  stream : StreamId,
) -> Unit {
  match self.records.get(TrackRequestRecord(publisher_request_id)) {
    Some(record) => add_unique_stream(record.subscription_streams, stream)
    None => ()
  }
}

///|
fn RequestTable::link_pending_inbound_subscription(
  self : RequestTable,
  stream : StreamId,
  track : @protocol.TrackName,
) -> Unit {
  for (key, record) in self.records {
    match key {
      TrackRequestRecord(_) =>
        match record.payload {
          TrackRequestPayload(request) =>
            if request.kind == Publishing &&
              request.track == track &&
              request.is_accepted() &&
              !request.is_terminal() {
              add_unique_stream(record.subscription_streams, stream)
            }
          _ => ()
        }
      _ => ()
    }
  }
}

///|
fn RequestTable::link_publishing_track_to_pending_inbound(
  self : RequestTable,
  record : RequestRecord,
  request : ClientRequest,
) -> Unit {
  if !request.is_accepted() || request.is_terminal() {
    return
  }
  for (key, other) in self.records {
    match key {
      InboundSubscriptionRecord(stream) =>
        match other.payload {
          InboundSubscriptionPayload(inbound) =>
            if inbound.publisher_request_id is None &&
              inbound.track == request.track &&
              inbound.core.state.is_pending() {
              add_unique_stream(record.subscription_streams, stream)
            }
          _ => ()
        }
      _ => ()
    }
  }
}

///|
fn RequestTable::unlink_subscription_stream(
  self : RequestTable,
  stream : StreamId,
) -> Unit {
  for (_, record) in self.records {
    remove_stream_value(record.subscription_streams, stream)
  }
}

///|
fn RequestTable::unlink_stream_links(
  self : RequestTable,
  stream : StreamId,
) -> Unit {
  self.unlink_child_stream(stream)
  self.unlink_subscription_stream(stream)
}

///|
fn RequestTable::relink_inbound_subscription(
  self : RequestTable,
  stream : StreamId,
  publisher : RequestId?,
) -> Unit {
  self.unlink_subscription_stream(stream)
  match publisher {
    Some(request_id) => self.link_subscription_to_publisher(request_id, stream)
    None => ()
  }
}

///|
fn RequestTable::link_child_fetch(
  self : RequestTable,
  owner_request_id : RequestId,
  fetch_request_id : RequestId,
) -> Unit {
  match self.records_by_request_id.get(owner_request_id) {
    Some(keys) =>
      for key in keys {
        if key != FetchRecord(fetch_request_id) {
          match self.records.get(key) {
            Some(record) =>
              add_unique_request(record.child_fetches, fetch_request_id)
            None => ()
          }
        }
      }
    None => ()
  }
}

///|
fn RequestTable::unlink_child_fetch(
  self : RequestTable,
  fetch_request_id : RequestId,
) -> Unit {
  for (_, record) in self.records {
    remove_request_value(record.child_fetches, fetch_request_id)
  }
}

///|
fn RequestTable::link_child_stream(
  self : RequestTable,
  key : RequestKey,
  stream : StreamId,
) -> Unit {
  match self.records.get(key) {
    Some(record) => add_unique_stream(record.child_streams, stream)
    None => ()
  }
}

///|
fn RequestTable::link_child_stream_for_request(
  self : RequestTable,
  request_id : RequestId,
  stream : StreamId,
) -> Unit {
  self.link_child_stream(TrackRequestRecord(request_id), stream)
}

///|
fn RequestTable::link_fetch_stream(
  self : RequestTable,
  request_id : RequestId,
  stream : StreamId,
) -> Unit {
  self.link_child_stream(FetchRecord(request_id), stream)
}

///|
fn RequestTable::unlink_child_stream(
  self : RequestTable,
  stream : StreamId,
) -> Unit {
  for (_, record) in self.records {
    remove_stream_value(record.child_streams, stream)
  }
}

///|
fn RequestTable::link_pending_object_token(
  self : RequestTable,
  keys : Array[RequestKey],
  token : ObjectStreamToken,
) -> Unit {
  for key in keys {
    match self.records.get(key) {
      Some(record) => add_unique_token(record.pending_object_tokens, token)
      None => ()
    }
  }
}

///|
fn RequestTable::unlink_pending_object_token(
  self : RequestTable,
  token : ObjectStreamToken,
) -> Unit {
  for (_, record) in self.records {
    remove_token_value(record.pending_object_tokens, token)
  }
}

///|
fn RequestTable::register_track_alias(
  self : RequestTable,
  request_id : RequestId,
  track_alias : TrackAlias,
) -> Unit {
  self.aliases[track_alias] = request_id
  match self.records.get(TrackRequestRecord(request_id)) {
    Some(record) =>
      match record.payload {
        TrackRequestPayload(request) => request.track_alias = Some(track_alias)
        _ => ()
      }
    None => ()
  }
}

///|
fn RequestTable::clear_track_alias(
  self : RequestTable,
  request_id : RequestId,
) -> Unit {
  match self.records.get(TrackRequestRecord(request_id)) {
    Some(record) =>
      match record.payload {
        TrackRequestPayload(request) => {
          match request.track_alias {
            Some(track_alias) =>
              if self.aliases.get(track_alias) == Some(request_id) {
                self.aliases.remove(track_alias)
              }
            None => ()
          }
          request.track_alias = None
        }
        _ => ()
      }
    None => ()
  }
}

///|
fn RequestTable::track_request(
  self : RequestTable,
  request_id : RequestId,
) -> ClientRequest? {
  match self.records.get(TrackRequestRecord(request_id)) {
    Some(record) =>
      match record.payload {
        TrackRequestPayload(request) => Some(request)
        _ => None
      }
    None => None
  }
}

///|
fn RequestTable::insert_track_request(
  self : RequestTable,
  request_id : RequestId,
  request : ClientRequest,
) -> Unit {
  self.insert(
    TrackRequestRecord(request_id),
    TrackRequestPayload(request),
    Some(request_id),
  )
}

///|
fn RequestTable::inbound_subscription(
  self : RequestTable,
  stream : StreamId,
) -> InboundSubscription? {
  match self.records.get(InboundSubscriptionRecord(stream)) {
    Some(record) =>
      match record.payload {
        InboundSubscriptionPayload(inbound) => Some(inbound)
        _ => None
      }
    None => None
  }
}

///|
fn RequestTable::insert_inbound_subscription(
  self : RequestTable,
  stream : StreamId,
  inbound : InboundSubscription,
) -> Unit {
  self.insert(
    InboundSubscriptionRecord(stream),
    InboundSubscriptionPayload(inbound),
    Some(inbound.request_id),
  )
}

///|
fn RequestTable::published_subscription(
  self : RequestTable,
  stream : StreamId,
) -> PublishedSubscription? {
  match self.records.get(PublishedSubscriptionRecord(stream)) {
    Some(record) =>
      match record.payload {
        PublishedSubscriptionPayload(subscription) => Some(subscription)
        _ => None
      }
    None => None
  }
}

///|
fn RequestTable::insert_published_subscription(
  self : RequestTable,
  stream : StreamId,
  subscription : PublishedSubscription,
) -> Unit {
  self.insert(
    PublishedSubscriptionRecord(stream),
    PublishedSubscriptionPayload(subscription),
    Some(subscription.request_id),
  )
}

///|
fn RequestTable::track_alias_request(
  self : RequestTable,
  track_alias : TrackAlias,
) -> RequestId? {
  self.aliases.get(track_alias)
}

///|
fn RequestTable::largest_published_location(
  self : RequestTable,
  request_id : RequestId,
) -> (UInt64, UInt64)? {
  match self.records.get(TrackRequestRecord(request_id)) {
    Some(record) => record.largest_published_location
    None => None
  }
}

///|
fn RequestTable::set_largest_published_location(
  self : RequestTable,
  request_id : RequestId,
  location : (UInt64, UInt64),
) -> Unit {
  match self.records.get(TrackRequestRecord(request_id)) {
    Some(record) => record.largest_published_location = Some(location)
    None => ()
  }
}

///|
fn RequestTable::fetch_record(
  self : RequestTable,
  request_id : RequestId,
) -> ClientFetch? {
  match self.records.get(FetchRecord(request_id)) {
    Some(record) =>
      match record.payload {
        FetchPayload(fetch) => Some(fetch)
        _ => None
      }
    None => None
  }
}

///|
fn RequestTable::insert_fetch(
  self : RequestTable,
  request_id : RequestId,
  fetch : ClientFetch,
) -> Unit {
  self.insert(FetchRecord(request_id), FetchPayload(fetch), Some(request_id))
}

///|
fn RequestTable::namespace_request(
  self : RequestTable,
  request_id : RequestId,
) -> NamespaceRequest? {
  match self.records.get(NamespaceRequestRecord(request_id)) {
    Some(record) =>
      match record.payload {
        NamespaceRequestPayload(request) => Some(request)
        _ => None
      }
    None => None
  }
}

///|
fn RequestTable::insert_namespace_request(
  self : RequestTable,
  request_id : RequestId,
  request : NamespaceRequest,
) -> Unit {
  self.insert(
    NamespaceRequestRecord(request_id),
    NamespaceRequestPayload(request),
    Some(request_id),
  )
}

///|
fn RequestTable::namespace_subscription(
  self : RequestTable,
  request_id : RequestId,
) -> NamespaceSubscription? {
  match self.records.get(NamespaceSubscriptionRecord(request_id)) {
    Some(record) =>
      match record.payload {
        NamespaceSubscriptionPayload(request) => Some(request)
        _ => None
      }
    None => None
  }
}

///|
fn RequestTable::insert_namespace_subscription(
  self : RequestTable,
  request_id : RequestId,
  request : NamespaceSubscription,
) -> Unit {
  self.insert(
    NamespaceSubscriptionRecord(request_id),
    NamespaceSubscriptionPayload(request),
    Some(request_id),
  )
}

///|
fn RequestTable::inbound_namespace_subscription(
  self : RequestTable,
  stream : StreamId,
) -> InboundNamespaceSubscription? {
  match self.records.get(InboundNamespaceSubscriptionRecord(stream)) {
    Some(record) =>
      match record.payload {
        InboundNamespaceSubscriptionPayload(inbound) => Some(inbound)
        _ => None
      }
    None => None
  }
}

///|
fn RequestTable::insert_inbound_namespace_subscription(
  self : RequestTable,
  stream : StreamId,
  inbound : InboundNamespaceSubscription,
) -> Unit {
  self.insert(
    InboundNamespaceSubscriptionRecord(stream),
    InboundNamespaceSubscriptionPayload(inbound),
    Some(inbound.request_id),
  )
}

///|
fn RequestTable::subscribe_tracks_request(
  self : RequestTable,
  request_id : RequestId,
) -> SubscribeTracksRequest? {
  match self.records.get(SubscribeTracksRequestRecord(request_id)) {
    Some(record) =>
      match record.payload {
        SubscribeTracksRequestPayload(request) => Some(request)
        _ => None
      }
    None => None
  }
}

///|
fn RequestTable::insert_subscribe_tracks_request(
  self : RequestTable,
  request_id : RequestId,
  request : SubscribeTracksRequest,
) -> Unit {
  self.insert(
    SubscribeTracksRequestRecord(request_id),
    SubscribeTracksRequestPayload(request),
    Some(request_id),
  )
}

///|
fn RequestTable::inbound_subscribe_tracks(
  self : RequestTable,
  stream : StreamId,
) -> InboundSubscribeTracks? {
  match self.records.get(InboundSubscribeTracksRecord(stream)) {
    Some(record) =>
      match record.payload {
        InboundSubscribeTracksPayload(inbound) => Some(inbound)
        _ => None
      }
    None => None
  }
}

///|
fn RequestTable::insert_inbound_subscribe_tracks(
  self : RequestTable,
  stream : StreamId,
  inbound : InboundSubscribeTracks,
) -> Unit {
  self.insert(
    InboundSubscribeTracksRecord(stream),
    InboundSubscribeTracksPayload(inbound),
    Some(inbound.request_id),
  )
}

///|
fn RequestTable::track_status_request(
  self : RequestTable,
  request_id : RequestId,
) -> TrackStatusRequest? {
  match self.records.get(TrackStatusRequestRecord(request_id)) {
    Some(record) =>
      match record.payload {
        TrackStatusRequestPayload(request) => Some(request)
        _ => None
      }
    None => None
  }
}

///|
fn RequestTable::insert_track_status_request(
  self : RequestTable,
  request_id : RequestId,
  request : TrackStatusRequest,
) -> Unit {
  self.insert(
    TrackStatusRequestRecord(request_id),
    TrackStatusRequestPayload(request),
    Some(request_id),
  )
}

///|
fn RequestTable::inbound_track_status(
  self : RequestTable,
  stream : StreamId,
) -> InboundTrackStatus? {
  match self.records.get(InboundTrackStatusRecord(stream)) {
    Some(record) =>
      match record.payload {
        InboundTrackStatusPayload(inbound) => Some(inbound)
        _ => None
      }
    None => None
  }
}

///|
fn RequestTable::insert_inbound_track_status(
  self : RequestTable,
  stream : StreamId,
  inbound : InboundTrackStatus,
) -> Unit {
  self.insert(
    InboundTrackStatusRecord(stream),
    InboundTrackStatusPayload(inbound),
    Some(inbound.request_id),
  )
}

///|
fn RequestTable::add_pending_joining_location(
  self : RequestTable,
  publisher_request_id : RequestId,
  stream : StreamId,
) -> Unit {
  match self.records.get(TrackRequestRecord(publisher_request_id)) {
    Some(record) => add_unique_stream(record.pending_joining_locations, stream)
    None => ()
  }
}

///|
fn RequestTable::remove_pending_joining_location(
  self : RequestTable,
  publisher_request_id : RequestId,
  stream : StreamId,
) -> Unit {
  match self.records.get(TrackRequestRecord(publisher_request_id)) {
    Some(record) =>
      remove_stream_value(record.pending_joining_locations, stream)
    None => ()
  }
}

///|
fn RequestTable::pending_joining_locations(
  self : RequestTable,
  publisher_request_id : RequestId,
) -> Array[StreamId] {
  match self.records.get(TrackRequestRecord(publisher_request_id)) {
    Some(record) => record.pending_joining_locations
    None => []
  }
}

///|
fn RequestTable::find_evicted_fetch(
  self : RequestTable,
  request_id : RequestId,
) -> EvictedFetchTombstone? {
  for tombstone in self.evicted_fetches {
    if tombstone.request_id == request_id {
      return Some(tombstone)
    }
  }
  None
}

///|
fn RequestTable::remove_record(
  self : RequestTable,
  key : RequestKey,
  max_completed_requests : UInt64,
) -> StreamId? {
  let record = match self.records.get(key) {
    Some(record) => record
    None => return None
  }
  let core = record.core()
  core.release_response_buffer()
  let stream = core.stream
  match key {
    TrackRequestRecord(request_id) =>
      match record.payload {
        TrackRequestPayload(request) =>
          match request.track_alias {
            Some(track_alias) =>
              if self.aliases.get(track_alias) == Some(request_id) {
                self.aliases.remove(track_alias)
              }
            None => ()
          }
        _ => ()
      }
    PublishedSubscriptionRecord(stream) =>
      match record.payload {
        PublishedSubscriptionPayload(subscription) =>
          self.remove_pending_joining_location(
            subscription.publisher_request_id,
            stream,
          )
        _ => ()
      }
    FetchRecord(request_id) =>
      match record.payload {
        FetchPayload(fetch) => {
          self.evicted_fetches.push({
            request_id,
            locally_initiated: fetch.locally_initiated,
            error_code: fetch.core.lifetime.cancel_error_code.unwrap_or(1UL),
          })
          while self.evicted_fetches.length().to_uint64() >
                max_completed_requests {
            ignore(self.evicted_fetches.remove(0))
          }
        }
        _ => ()
      }
    _ => ()
  }
  let key_stream = match key {
    InboundSubscriptionRecord(stream)
    | PublishedSubscriptionRecord(stream)
    | InboundNamespaceSubscriptionRecord(stream)
    | InboundSubscribeTracksRecord(stream)
    | InboundTrackStatusRecord(stream) => Some(stream)
    _ => None
  }
  match stream {
    Some(stream) => self.unlink_stream_links(stream)
    None => ()
  }
  match key_stream {
    Some(key_stream) =>
      if stream != Some(key_stream) {
        self.unlink_stream_links(key_stream)
      }
    None => ()
  }
  match record.request_id {
    Some(request_id) => {
      self.unlink_child_fetch(request_id)
      match self.records_by_request_id.get(request_id) {
        Some(keys) => {
          remove_key_value(keys, key)
          if keys.is_empty() {
            self.records_by_request_id.remove(request_id)
          }
        }
        None => ()
      }
    }
    None => ()
  }
  self.records.remove(key)
  stream
}

///|
fn remove_key_value(keys : Array[RequestKey], key : RequestKey) -> Unit {
  match keys.search(key) {
    Some(index) => ignore(keys.remove(index))
    None => ()
  }
}

///|
fn RequestTable::group_id_cursor(
  self : RequestTable,
  track : @protocol.TrackName,
) -> UInt64? {
  let mut index = 0
  while index < self.group_id_cursors.length() {
    let cursor = self.group_id_cursors[index]
    if cursor.track == track {
      return Some(cursor.next)
    }
    index = index + 1
  }
  None
}

///|
fn RequestTable::set_group_id_cursor(
  self : RequestTable,
  track : @protocol.TrackName,
  next : UInt64,
) -> Unit {
  let mut index = 0
  while index < self.group_id_cursors.length() {
    if self.group_id_cursors[index].track == track {
      self.group_id_cursors[index].next = next
      return
    }
    index = index + 1
  }
  self.group_id_cursors.push({ track, next, })
}

///|
fn RequestTable::raise_group_id_cursor(
  self : RequestTable,
  track : @protocol.TrackName,
  next : UInt64,
) -> Unit {
  match self.group_id_cursor(track) {
    Some(current) => if next > current { self.set_group_id_cursor(track, next) }
    None => self.set_group_id_cursor(track, next)
  }
}

///|
fn RequestTable::all_track_requests(
  self : RequestTable,
) -> Array[(RequestId, ClientRequest)] {
  let items : Array[(RequestId, ClientRequest)] = []
  for (key, record) in self.records {
    match key {
      TrackRequestRecord(request_id) =>
        match record.payload {
          TrackRequestPayload(request) => items.push((request_id, request))
          _ => ()
        }
      _ => ()
    }
  }
  items
}

///|
fn RequestTable::all_inbound_subscriptions(
  self : RequestTable,
) -> Array[(StreamId, InboundSubscription)] {
  let items : Array[(StreamId, InboundSubscription)] = []
  for (key, record) in self.records {
    match key {
      InboundSubscriptionRecord(stream) =>
        match record.payload {
          InboundSubscriptionPayload(inbound) => items.push((stream, inbound))
          _ => ()
        }
      _ => ()
    }
  }
  items
}

///|
fn RequestTable::all_published_subscriptions(
  self : RequestTable,
) -> Array[(StreamId, PublishedSubscription)] {
  let items : Array[(StreamId, PublishedSubscription)] = []
  for (key, record) in self.records {
    match key {
      PublishedSubscriptionRecord(stream) =>
        match record.payload {
          PublishedSubscriptionPayload(subscription) =>
            items.push((stream, subscription))
          _ => ()
        }
      _ => ()
    }
  }
  items
}

///|
fn RequestTable::all_fetches(
  self : RequestTable,
) -> Array[(RequestId, ClientFetch)] {
  let items : Array[(RequestId, ClientFetch)] = []
  for (key, record) in self.records {
    match key {
      FetchRecord(request_id) =>
        match record.payload {
          FetchPayload(fetch) => items.push((request_id, fetch))
          _ => ()
        }
      _ => ()
    }
  }
  items
}

///|
fn RequestTable::all_namespace_requests(
  self : RequestTable,
) -> Array[(RequestId, NamespaceRequest)] {
  let items : Array[(RequestId, NamespaceRequest)] = []
  for (key, record) in self.records {
    match key {
      NamespaceRequestRecord(request_id) =>
        match record.payload {
          NamespaceRequestPayload(request) => items.push((request_id, request))
          _ => ()
        }
      _ => ()
    }
  }
  items
}

///|
fn RequestTable::all_namespace_subscriptions(
  self : RequestTable,
) -> Array[(RequestId, NamespaceSubscription)] {
  let items : Array[(RequestId, NamespaceSubscription)] = []
  for (key, record) in self.records {
    match key {
      NamespaceSubscriptionRecord(request_id) =>
        match record.payload {
          NamespaceSubscriptionPayload(request) =>
            items.push((request_id, request))
          _ => ()
        }
      _ => ()
    }
  }
  items
}

///|
fn RequestTable::all_inbound_namespace_subscriptions(
  self : RequestTable,
) -> Array[(StreamId, InboundNamespaceSubscription)] {
  let items : Array[(StreamId, InboundNamespaceSubscription)] = []
  for (key, record) in self.records {
    match key {
      InboundNamespaceSubscriptionRecord(stream) =>
        match record.payload {
          InboundNamespaceSubscriptionPayload(inbound) =>
            items.push((stream, inbound))
          _ => ()
        }
      _ => ()
    }
  }
  items
}

///|
fn RequestTable::all_inbound_subscribe_tracks(
  self : RequestTable,
) -> Array[(StreamId, InboundSubscribeTracks)] {
  let items : Array[(StreamId, InboundSubscribeTracks)] = []
  for (key, record) in self.records {
    match key {
      InboundSubscribeTracksRecord(stream) =>
        match record.payload {
          InboundSubscribeTracksPayload(inbound) =>
            items.push((stream, inbound))
          _ => ()
        }
      _ => ()
    }
  }
  items
}

///|
/// Records that own the published subscription on `subscription_stream`: the
/// published subscription itself plus the request record of the stream route
/// (local publish request or inbound subscription).
fn Session::object_stream_owner_keys(
  self : Session,
  subscription_stream : StreamId,
) -> Array[RequestKey] {
  let keys : Array[RequestKey] = []
  if self.requests.records.contains(
      PublishedSubscriptionRecord(subscription_stream),
    ) {
    keys.push(PublishedSubscriptionRecord(subscription_stream))
  }
  match self.streams.owner(subscription_stream) {
    Some(owner) =>
      match owner.family() {
        TrackRequestFamily => keys.push(TrackRequestRecord(owner.request_id()))
        InboundSubscriptionFamily =>
          keys.push(InboundSubscriptionRecord(subscription_stream))
        _ => ()
      }
    None => ()
  }
  keys
}

///|
fn Session::link_pending_object_stream(
  self : Session,
  subscription_stream : StreamId,
  token : ObjectStreamToken,
) -> Unit {
  self.requests.link_pending_object_token(
    self.object_stream_owner_keys(subscription_stream),
    token,
  )
}

///|
fn Session::remove_pending_object_token(
  self : Session,
  token : ObjectStreamToken,
) -> PendingObjectStream? {
  self.deadlines.clear_key(PendingObjectFinish(token))
  self.requests.unlink_pending_object_token(token)
  self.objects.remove_pending(token)
}

///|
fn Session::link_outgoing_object_stream(
  self : Session,
  subscription_stream : StreamId,
  stream : StreamId,
) -> Unit {
  for key in self.object_stream_owner_keys(subscription_stream) {
    self.requests.link_child_stream(key, stream)
  }
}

///|
fn Session::link_fetch_stream(
  self : Session,
  request_id : RequestId,
  stream : StreamId,
) -> Unit {
  self.requests.link_fetch_stream(request_id, stream)
}

///|
fn RequestTable::peer_request_stream(
  self : RequestTable,
  request_id : RequestId,
) -> StreamId? {
  self.peer_request_ids.get(request_id)
}

///|
fn RequestTable::map_peer_request(
  self : RequestTable,
  request_id : RequestId,
  stream : StreamId,
) -> Unit {
  self.peer_request_ids[request_id] = stream
}

///|
fn RequestTable::peer_request_id_seen(
  self : RequestTable,
  request_id : RequestId,
) -> Bool {
  self.peer_request_ids.get(request_id) is Some(_) ||
  self.peer_update_ids.get(request_id) is Some(_) ||
  self.peer_update_id_history.contains(request_id)
}

///|
fn RequestTable::register_peer_update(
  self : RequestTable,
  update_id : RequestId,
  stream : StreamId,
) -> Unit {
  self.peer_update_ids[update_id] = stream
}

///|
fn RequestTable::release_peer_update(
  self : RequestTable,
  update_id : RequestId,
  history_limit : UInt64,
) -> Unit {
  if self.peer_update_ids.get(update_id) is Some(_) {
    self.peer_update_ids.remove(update_id)
    self.peer_update_id_history.push(update_id)
    if history_limit > 0UL {
      while self.peer_update_id_history.length().to_uint64() > history_limit {
        ignore(self.peer_update_id_history.remove(0))
      }
    }
  }
}

///|
fn RequestTable::release_peer_update_ids_for_stream(
  self : RequestTable,
  stream : StreamId,
  history_limit : UInt64,
) -> Unit {
  let ids = self.peer_update_ids
    .iter()
    .filter_map(fn(entry) {
      let (update_id, mapped_stream) = entry
      if mapped_stream == stream {
        Some(update_id)
      } else {
        None
      }
    })
    .to_array()
  for update_id in ids {
    self.release_peer_update(update_id, history_limit)
  }
}

///|
fn RequestTable::release_peer_request_ids_for_stream(
  self : RequestTable,
  stream : StreamId,
) -> Unit {
  let ids = self.peer_request_ids
    .iter()
    .filter_map(fn(entry) {
      let (request_id, mapped_stream) = entry
      if mapped_stream == stream {
        Some(request_id)
      } else {
        None
      }
    })
    .to_array()
  for request_id in ids {
    self.peer_request_ids.remove(request_id)
  }
}

///|
fn RequestTable::metadata_entry_count(self : RequestTable) -> UInt64 {
  self.peer_update_id_history.length().to_uint64()
}
