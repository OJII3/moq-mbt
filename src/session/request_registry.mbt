///|
#derive(Eq)
priv enum RequestFamily {
  TrackRequestFamily
  InboundSubscriptionFamily
  PublishedSubscriptionFamily
  FetchFamily
  NamespaceRequestFamily
  NamespaceSubscriptionFamily
  InboundNamespaceSubscriptionFamily
  SubscribeTracksRequestFamily
  InboundSubscribeTracksFamily
  TrackStatusRequestFamily
  InboundTrackStatusFamily
}

///|
fn RequestFamily::all() -> Array[RequestFamily] {
  [
    TrackRequestFamily,
    InboundSubscriptionFamily,
    PublishedSubscriptionFamily,
    FetchFamily,
    NamespaceRequestFamily,
    NamespaceSubscriptionFamily,
    InboundNamespaceSubscriptionFamily,
    SubscribeTracksRequestFamily,
    InboundSubscribeTracksFamily,
    TrackStatusRequestFamily,
    InboundTrackStatusFamily,
  ]
}

///|
priv enum RequestEvictBase {
  OwnCore
  OwnCoreOrStreamless
  Paired
}

///|
priv struct RequestFamilyMeta {
  owns_request_stream : Bool
  evict_base : RequestEvictBase
  accepts_peer_goaway : Bool
  inbound_route_family : InboundRouteFamily?
}

///|
fn RequestFamily::meta(self : RequestFamily) -> RequestFamilyMeta {
  match self {
    TrackRequestFamily =>
      {
        owns_request_stream: true,
        evict_base: OwnCore,
        accepts_peer_goaway: false,
        inbound_route_family: None,
      }
    InboundSubscriptionFamily =>
      {
        owns_request_stream: true,
        evict_base: OwnCore,
        accepts_peer_goaway: true,
        inbound_route_family: Some(InboundSubscriptionRoute),
      }
    PublishedSubscriptionFamily =>
      {
        owns_request_stream: false,
        evict_base: Paired,
        accepts_peer_goaway: false,
        inbound_route_family: None,
      }
    FetchFamily =>
      {
        owns_request_stream: true,
        evict_base: OwnCoreOrStreamless,
        accepts_peer_goaway: false,
        inbound_route_family: None,
      }
    NamespaceRequestFamily =>
      {
        owns_request_stream: true,
        evict_base: OwnCore,
        accepts_peer_goaway: true,
        inbound_route_family: Some(NamespaceRequestRoute),
      }
    NamespaceSubscriptionFamily =>
      {
        owns_request_stream: true,
        evict_base: OwnCore,
        accepts_peer_goaway: false,
        inbound_route_family: None,
      }
    InboundNamespaceSubscriptionFamily =>
      {
        owns_request_stream: true,
        evict_base: OwnCore,
        accepts_peer_goaway: true,
        inbound_route_family: Some(InboundNamespaceSubscriptionRoute),
      }
    SubscribeTracksRequestFamily =>
      {
        owns_request_stream: true,
        evict_base: OwnCore,
        accepts_peer_goaway: false,
        inbound_route_family: None,
      }
    InboundSubscribeTracksFamily =>
      {
        owns_request_stream: true,
        evict_base: OwnCore,
        accepts_peer_goaway: true,
        inbound_route_family: Some(InboundSubscribeTracksRoute),
      }
    TrackStatusRequestFamily =>
      {
        owns_request_stream: true,
        evict_base: OwnCore,
        accepts_peer_goaway: false,
        inbound_route_family: None,
      }
    InboundTrackStatusFamily =>
      {
        owns_request_stream: true,
        evict_base: OwnCore,
        accepts_peer_goaway: true,
        inbound_route_family: Some(InboundTrackStatusRoute),
      }
  }
}

///|
#derive(Eq, Hash)
priv enum RequestKey {
  TrackRequestRecord(RequestId)
  InboundSubscriptionRecord(StreamId)
  PublishedSubscriptionRecord(StreamId)
  FetchRecord(RequestId)
  NamespaceRequestRecord(RequestId)
  NamespaceSubscriptionRecord(RequestId)
  InboundNamespaceSubscriptionRecord(StreamId)
  SubscribeTracksRequestRecord(RequestId)
  InboundSubscribeTracksRecord(StreamId)
  TrackStatusRequestRecord(RequestId)
  InboundTrackStatusRecord(StreamId)
}

///|
fn RequestKey::family(self : RequestKey) -> RequestFamily {
  match self {
    TrackRequestRecord(_) => TrackRequestFamily
    InboundSubscriptionRecord(_) => InboundSubscriptionFamily
    PublishedSubscriptionRecord(_) => PublishedSubscriptionFamily
    FetchRecord(_) => FetchFamily
    NamespaceRequestRecord(_) => NamespaceRequestFamily
    NamespaceSubscriptionRecord(_) => NamespaceSubscriptionFamily
    InboundNamespaceSubscriptionRecord(_) => InboundNamespaceSubscriptionFamily
    SubscribeTracksRequestRecord(_) => SubscribeTracksRequestFamily
    InboundSubscribeTracksRecord(_) => InboundSubscribeTracksFamily
    TrackStatusRequestRecord(_) => TrackStatusRequestFamily
    InboundTrackStatusRecord(_) => InboundTrackStatusFamily
  }
}

///|
fn RequestKey::from_family(
  family : RequestFamily,
  request_id : RequestId,
  stream : StreamId,
) -> RequestKey {
  match family {
    TrackRequestFamily => TrackRequestRecord(request_id)
    InboundSubscriptionFamily => InboundSubscriptionRecord(stream)
    PublishedSubscriptionFamily => PublishedSubscriptionRecord(stream)
    FetchFamily => FetchRecord(request_id)
    NamespaceRequestFamily => NamespaceRequestRecord(request_id)
    NamespaceSubscriptionFamily => NamespaceSubscriptionRecord(request_id)
    InboundNamespaceSubscriptionFamily =>
      InboundNamespaceSubscriptionRecord(stream)
    SubscribeTracksRequestFamily => SubscribeTracksRequestRecord(request_id)
    InboundSubscribeTracksFamily => InboundSubscribeTracksRecord(stream)
    TrackStatusRequestFamily => TrackStatusRequestRecord(request_id)
    InboundTrackStatusFamily => InboundTrackStatusRecord(stream)
  }
}

///|
fn RequestTable::core(self : RequestTable, key : RequestKey) -> RequestCore? {
  match self.records.get(key) {
    Some(record) => Some(record.core())
    None => None
  }
}

///|
fn RequestTable::keys_in_family(
  self : RequestTable,
  family : RequestFamily,
) -> Array[RequestKey] {
  let keys : Array[RequestKey] = []
  for (key, _) in self.records {
    if key.family() == family {
      keys.push(key)
    }
  }
  keys
}

///|
fn RequestTable::record_count_in_family(
  self : RequestTable,
  family : RequestFamily,
) -> UInt64 {
  self.keys_in_family(family).length().to_uint64()
}

///|
fn RequestTable::retained_record_count(self : RequestTable) -> UInt64 {
  let mut total = 0UL
  for family in RequestFamily::all() {
    total = total + self.record_count_in_family(family)
  }
  total
}

///|
fn RequestTable::family_has_active_work(
  self : RequestTable,
  family : RequestFamily,
) -> Bool {
  for key in self.keys_in_family(family) {
    match self.records.get(key) {
      Some(record) => if record.has_active_work() { return true }
      None => ()
    }
  }
  false
}

///|
fn RequestTable::has_active_work(self : RequestTable) -> Bool {
  for family in RequestFamily::all() {
    if self.family_has_active_work(family) {
      return true
    }
  }
  false
}

///|
fn RequestTable::release_all_response_buffers(self : RequestTable) -> Unit {
  for (_, record) in self.records {
    record.core().release_response_buffer()
  }
}

///|
fn Session::request_core(self : Session, key : RequestKey) -> RequestCore? {
  self.requests.core(key)
}

///|
fn Session::retained_request_record_count(self : Session) -> UInt64 {
  self.requests.retained_record_count()
}

///|
fn Session::has_active_request_family_work(self : Session) -> Bool {
  self.requests.has_active_work()
}

///|
fn Session::remove_request_record(self : Session, key : RequestKey) -> Unit {
  let track_for_prune = match key {
    TrackRequestRecord(request_id) => self.track_for_request(request_id)
    FetchRecord(request_id) => self.track_for_request(request_id)
    _ => None
  }
  let early_alias : (RequestId, TrackAlias)? = match key {
    TrackRequestRecord(request_id) =>
      match self.requests.track_request(request_id) {
        Some(request) =>
          match request.track_alias {
            Some(track_alias) if self.requests.track_alias_request(track_alias) ==
              Some(request_id) => Some((request_id, track_alias))
            _ => None
          }
        None => None
      }
    _ => None
  }
  let stream = self.requests.remove_record(
    key,
    self.config.max_completed_requests,
  )
  if key.family().meta().owns_request_stream {
    match stream {
      Some(stream) => self.clear_request_stream_companions(stream)
      None => ()
    }
  }
  match early_alias {
    Some((request_id, track_alias)) => {
      self.drop_early_datagrams_for_alias(track_alias)
      ignore(
        self.stop_early_object_streams_for_alias(track_alias, request_id, None),
      )
    }
    None => ()
  }
  match track_for_prune {
    Some(track) => self.prune_track_validation(track)
    None => ()
  }
}

///|
fn Session::release_all_request_response_buffers(self : Session) -> Unit {
  self.requests.release_all_response_buffers()
}
