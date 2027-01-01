///|
#derive(Eq)
priv enum ClientRequestKind {
  Publishing
  Subscribing
}

///|
priv struct ClientRequest {
  kind : ClientRequestKind
  track : @protocol.TrackName
  locally_initiated : Bool
  mut track_alias : TrackAlias?
  core : RequestCore
  mut dynamic_groups : Bool
  object_drain : ObjectDrain
  mut parameters : Array[@protocol.MessageParameter]
  mut desired_parameters : Array[@protocol.MessageParameter]
  mut forward : Bool
  mut properties : Bytes
  mut group_order : @protocol.FetchGroupOrder
  mut object_timeout : UInt64
  mut subgroup_timeout : UInt64
  mut joining_location : @protocol.FetchLocation?
  mut pending_local_update : PendingSubscriptionUpdate?
  mut update_failed : Bool
  fill_parameters : Array[@protocol.MessageParameter]?
  namespace_publisher : Bool
}

///|
fn subscription_group_order(
  parameters : Array[@protocol.MessageParameter],
  track_properties : Bytes,
) -> @protocol.FetchGroupOrder {
  match @protocol.effective_group_order(parameters, track_properties) {
    Ok(order) => order
    Err(_) => Ascending
  }
}

///|
priv struct ObjectDrain {
  mut state : @lifecycle.ObjectDrainState
  mut pending_done : @protocol.PublishDoneMessage?
  mut pending_done_expired : Bool
  mut pending_done_timeout_ms : UInt64
}

///|
fn ClientRequest::is_accepted(self : ClientRequest) -> Bool {
  self.core.is_accepted()
}

///|
fn ClientRequest::is_terminal(self : ClientRequest) -> Bool {
  self.core.is_terminal()
}

///|
fn ClientRequest::is_active(self : ClientRequest) -> Bool {
  self.core.is_accepted()
}

///|
fn ClientRequest::is_fully_terminal(self : ClientRequest) -> Bool {
  self.is_terminal() && !self.object_drain.has_pending_done()
}

///|
fn ClientRequest::mark_accepted(self : ClientRequest) -> Unit {
  self.core.mark_accepted()
}

///|
fn ClientRequest::mark_terminal(self : ClientRequest) -> Unit {
  self.core.mark_terminal()
}

///|
fn ClientRequest::has_active_work(self : ClientRequest) -> Bool {
  !self.is_terminal() ||
  self.object_drain.has_work() ||
  self.pending_local_update is Some(_)
}

///|
fn ClientRequest::can_receive_object_data(self : ClientRequest) -> Bool {
  self.kind == Subscribing &&
  (
    self.is_accepted() ||
    (self.is_terminal() && self.object_drain.has_pending_done())
  ) &&
  !self.core.lifetime.cancelled &&
  !self.update_failed &&
  self.forward
}

///|
fn ObjectDrain::counters(self : ObjectDrain) -> @lifecycle.ObjectDrainCounters {
  self.state.counters()
}

///|
fn ObjectDrain::has_work(self : ObjectDrain) -> Bool {
  self.counters().has_work(self.pending_done is Some(_))
}

///|
fn ObjectDrain::has_pending_done(self : ObjectDrain) -> Bool {
  self.pending_done is Some(_)
}

///|
fn ObjectDrain::note_stream_open(
  self : ObjectDrain,
) -> Result[Unit, SessionError] {
  match self.state.note_open() {
    Ok(next) => {
      self.state = next
      Ok(())
    }
    Err(_) => Err(ObjectStreamCountExhausted)
  }
}

///|
fn ObjectDrain::begin(
  self : ObjectDrain,
  done : @protocol.PublishDoneMessage,
  timeout_ms : UInt64,
  now_ms : UInt64?,
) -> UInt64? {
  self.pending_done = Some(done)
  self.pending_done_expired = false
  self.pending_done_timeout_ms = timeout_ms
  match (now_ms, timeout_ms) {
    (Some(now), duration) if duration > 0UL =>
      Some(@primitives.deadline_after(now, duration))
    _ => None
  }
}

///|
fn ObjectDrain::cancel(self : ObjectDrain) -> Unit {
  self.pending_done = None
  self.pending_done_expired = false
  self.pending_done_timeout_ms = 0UL
}

///|
fn ObjectDrain::note_stream_closed(self : ObjectDrain) -> Unit {
  match self.state.note_close() {
    Ok(next) => self.state = next
    Err(_) => ()
  }
}

///|
fn ObjectDrain::can_observe_stream(self : ObjectDrain) -> Bool {
  match self.pending_done {
    Some(done) => self.state.can_observe_stream(done.stream_count)
    None => true
  }
}

///|
fn ObjectDrain::can_begin(
  self : ObjectDrain,
  done : @protocol.PublishDoneMessage,
) -> Bool {
  self.state.can_begin(done.stream_count)
}

///|
fn ObjectDrain::take_ready_done(
  self : ObjectDrain,
) -> @protocol.PublishDoneMessage? {
  match self.pending_done {
    Some(done) if self.pending_done_expired ||
      self.state.ready(done.stream_count) => {
      self.pending_done = None
      self.pending_done_expired = false
      self.pending_done_timeout_ms = 0UL
      Some(done)
    }
    _ => None
  }
}

///|
priv struct PendingSubscriptionUpdate {
  request_id : RequestId
  effective_parameters : Array[@protocol.MessageParameter]
  desired_parameters : Array[@protocol.MessageParameter]
  location_filter_updated : Bool
  range_filter_updated : Bool
  fill : Array[@protocol.MessageParameter]?
}

///|
priv struct InboundSubscription {
  request_id : RequestId
  track : @protocol.TrackName
  mut publisher_request_id : RequestId?
  parameters : Array[@protocol.MessageParameter]
  core : RequestCore
  mut group_order : @protocol.FetchGroupOrder
}

///|
/// Allocate the next Request ID for this session's role. The allocator owns the
/// cursor and parity, so a parity mismatch cannot occur and exhaustion returns
/// `RequestIdExhausted` without advancing the cursor.
fn Session::allocate_request_id(
  self : Session,
) -> Result[RequestId, SessionError] {
  let request_id = RequestId(self.request_ids.peek())
  match self.request_ids.allocate() {
    Ok(next) => {
      self.request_ids = next
      Ok(request_id)
    }
    Err(_) => Err(RequestIdExhausted)
  }
}

///|
priv enum SubscriptionPublisherKind {
  LocalPublish
  PeerPublication
  InboundSubscription
}

///|
priv struct SubscriptionPublisher {
  subscription_request_id : RequestId
  publisher_request_id : RequestId
  kind : SubscriptionPublisherKind
}

///|
fn SubscriptionPublisher::local_publish(self : SubscriptionPublisher) -> Bool {
  match self.kind {
    InboundSubscription => false
    _ => true
  }
}

///|
fn Session::subscription_stream_publisher(
  self : Session,
  subscription_stream : StreamId,
) -> SubscriptionPublisher? {
  match self.streams.owner(subscription_stream) {
    Some(owner) =>
      match owner.family() {
        InboundSubscriptionFamily =>
          match self.requests.inbound_subscription(subscription_stream) {
            Some(inbound) =>
              match inbound.publisher_request_id {
                Some(publisher_request_id) =>
                  Some({
                    subscription_request_id: inbound.request_id,
                    publisher_request_id,
                    kind: InboundSubscription,
                  })
                None => None
              }
            None => None
          }
        TrackRequestFamily => {
          let request_id = owner.request_id()
          Some({
            subscription_request_id: request_id,
            publisher_request_id: request_id,
            kind: if owner.is_peer_publication() {
              PeerPublication
            } else {
              LocalPublish
            },
          })
        }
        _ => None
      }
    None => None
  }
}

///|
fn Session::active_subscription_publisher(
  self : Session,
  subscription_stream : StreamId,
) -> Result[SubscriptionPublisher, SessionError] {
  let publisher = match
    self.subscription_stream_publisher(subscription_stream) {
    Some(value) => value
    None => return Err(UnknownStream)
  }
  match publisher.kind {
    InboundSubscription => {
      let inbound = match
        self.requests.inbound_subscription(subscription_stream) {
        Some(value) => value
        None => return Err(UnknownStream)
      }
      if !inbound.core.state.is_accepted() {
        return Err(SubscriptionNotAccepted)
      }
    }
    LocalPublish | PeerPublication => {
      let request = match
        self.requests.track_request(publisher.publisher_request_id) {
        Some(value) => value
        None => return Err(UnknownStream)
      }
      if request.kind != Publishing ||
        !request.is_accepted() ||
        request.is_terminal() {
        return Err(SubscriptionNotAccepted)
      }
    }
  }
  Ok(publisher)
}

///|
fn Session::subscription_is_active(self : Session, stream : StreamId) -> Bool {
  let publisher = match self.subscription_stream_publisher(stream) {
    Some(value) => value
    None => return false
  }
  let active = match publisher.kind {
    InboundSubscription =>
      match self.requests.inbound_subscription(stream) {
        Some(inbound) => inbound.core.state.is_accepted()
        None => false
      }
    LocalPublish =>
      match self.requests.track_request(publisher.publisher_request_id) {
        Some(request) => request.kind == Publishing && request.is_active()
        None => false
      }
    PeerPublication => false
  }
  if !active {
    return false
  }
  match self.requests.published_subscription(stream) {
    Some(subscription) => subscription.forward
    None => true
  }
}

///|
fn Session::receive_request(
  self : Session,
  stream : StreamId,
  bytes : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  match self.streams.owner(stream) {
    Some(owner) =>
      if owner.is_inbound_request() {
        self.receive_peer_request(stream, bytes)
      } else {
        match owner.family() {
          NamespaceSubscriptionFamily =>
            self.receive_namespace_subscription_response(
              owner.request_id(),
              stream,
              bytes,
            )
          NamespaceRequestFamily =>
            self.receive_namespace_response(owner.request_id(), stream, bytes)
          FetchFamily =>
            self.receive_fetch_response(owner.request_id(), stream, bytes)
          TrackStatusRequestFamily =>
            self.receive_track_status_response(
              owner.request_id(),
              stream,
              bytes,
            )
          SubscribeTracksRequestFamily =>
            self.receive_subscribe_tracks_response(
              owner.request_id(),
              stream,
              bytes,
            )
          TrackRequestFamily =>
            if owner.is_peer_publication() {
              self.receive_publication_message(
                owner.request_id(),
                stream,
                bytes,
              )
            } else {
              self.receive_response(owner.request_id(), stream, bytes)
            }
          InboundSubscriptionFamily
          | PublishedSubscriptionFamily
          | InboundNamespaceSubscriptionFamily
          | InboundSubscribeTracksFamily
          | InboundTrackStatusFamily => self.receive_peer_request(stream, bytes)
        }
      }
    None => self.receive_peer_request(stream, bytes)
  }
}
