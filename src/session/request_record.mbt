///|
priv enum RequestPayload {
  TrackRequestPayload(ClientRequest)
  InboundSubscriptionPayload(InboundSubscription)
  PublishedSubscriptionPayload(PublishedSubscription)
  FetchPayload(ClientFetch)
  NamespaceRequestPayload(NamespaceRequest)
  NamespaceSubscriptionPayload(NamespaceSubscription)
  InboundNamespaceSubscriptionPayload(InboundNamespaceSubscription)
  SubscribeTracksRequestPayload(SubscribeTracksRequest)
  InboundSubscribeTracksPayload(InboundSubscribeTracks)
  TrackStatusRequestPayload(TrackStatusRequest)
  InboundTrackStatusPayload(InboundTrackStatus)
}

///|
priv struct RequestRecord {
  payload : RequestPayload
  request_id : RequestId?
  mut largest_published_location : (UInt64, UInt64)?
  pending_joining_locations : Array[StreamId]
  child_streams : Array[StreamId]
  pending_object_tokens : Array[ObjectStreamToken]
  child_fetches : Array[RequestId]
  subscription_streams : Array[StreamId]
}

///|
fn RequestRecord::new(
  payload : RequestPayload,
  request_id : RequestId?,
) -> RequestRecord {
  {
    payload,
    request_id,
    largest_published_location: None,
    pending_joining_locations: [],
    child_streams: [],
    pending_object_tokens: [],
    child_fetches: [],
    subscription_streams: [],
  }
}

///|
fn RequestRecord::core(self : RequestRecord) -> RequestCore {
  match self.payload {
    TrackRequestPayload(payload) => payload.core
    InboundSubscriptionPayload(payload) => payload.core
    PublishedSubscriptionPayload(payload) => payload.core
    FetchPayload(payload) => payload.core
    NamespaceRequestPayload(payload) => payload.core
    NamespaceSubscriptionPayload(payload) => payload.core
    InboundNamespaceSubscriptionPayload(payload) => payload.core
    SubscribeTracksRequestPayload(payload) => payload.core
    InboundSubscribeTracksPayload(payload) => payload.core
    TrackStatusRequestPayload(payload) => payload.core
    InboundTrackStatusPayload(payload) => payload.core
  }
}

///|
fn RequestRecord::has_active_work(self : RequestRecord) -> Bool {
  match self.payload {
    TrackRequestPayload(request) => request.has_active_work()
    InboundSubscriptionPayload(inbound) => !inbound.core.state.is_terminal()
    PublishedSubscriptionPayload(_) => false
    FetchPayload(fetch) => !fetch.core.state.is_terminal()
    NamespaceRequestPayload(request) => !request.core.state.is_terminal()
    NamespaceSubscriptionPayload(request) =>
      !request.core.lifetime.cancelled &&
      !request.core.lifetime.peer_send_closed
    InboundNamespaceSubscriptionPayload(inbound) =>
      !inbound.core.state.is_terminal()
    SubscribeTracksRequestPayload(request) => !request.core.state.is_terminal()
    InboundSubscribeTracksPayload(inbound) => !inbound.core.state.is_terminal()
    TrackStatusRequestPayload(request) => !request.core.state.is_terminal()
    InboundTrackStatusPayload(inbound) => !inbound.core.state.is_terminal()
  }
}

///|
fn RequestRecord::has_owned_links(self : RequestRecord) -> Bool {
  !self.child_streams.is_empty() ||
  !self.pending_object_tokens.is_empty() ||
  !self.child_fetches.is_empty() ||
  !self.subscription_streams.is_empty()
}

///|
fn add_unique_stream(list : Array[StreamId], stream : StreamId) -> Unit {
  if !list.contains(stream) {
    list.push(stream)
  }
}

///|
fn remove_stream_value(list : Array[StreamId], stream : StreamId) -> Unit {
  match list.search(stream) {
    Some(index) => ignore(list.remove(index))
    None => ()
  }
}

///|
fn add_unique_token(
  list : Array[ObjectStreamToken],
  token : ObjectStreamToken,
) -> Unit {
  if !list.contains(token) {
    list.push(token)
  }
}

///|
fn remove_token_value(
  list : Array[ObjectStreamToken],
  token : ObjectStreamToken,
) -> Unit {
  match list.search(token) {
    Some(index) => ignore(list.remove(index))
    None => ()
  }
}

///|
fn add_unique_request(list : Array[RequestId], request_id : RequestId) -> Unit {
  if !list.contains(request_id) {
    list.push(request_id)
  }
}

///|
fn remove_request_value(
  list : Array[RequestId],
  request_id : RequestId,
) -> Unit {
  match list.search(request_id) {
    Some(index) => ignore(list.remove(index))
    None => ()
  }
}
