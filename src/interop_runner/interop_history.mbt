///|
priv struct HistorySubscription {
  stream : Int64
  mut next_index : Int32
  streams : Map[UInt64, Int64]
  mut opened : Int32
  mut finished : Int32
  mut done_sent : Bool
}

///|
priv struct HistoryFillJob {
  request_id : UInt64
  mut position : Int32
  mut finished : Bool
}

///|
priv struct HistoryPublisher {
  fixture : InteropFixture
  track : @protocol.TrackName
  mut items_sent : Int32
  total_items : Int32
  mut paused : Bool
  mut next_send_at : UInt64
  mut generation_finished : Bool
  subs : Array[HistorySubscription]
  fill_jobs : Array[HistoryFillJob]
  stream_owners : Map[Int64, Int32]
}

///|
fn InteropFixture::item_at(
  self : InteropFixture,
  index : Int32,
) -> (UInt64, UInt64) {
  let width = self.width()
  let group_index = (index / width).to_uint64()
  let object_index = (index % width).to_uint64()
  (
    self.first_group + group_index * self.group_step,
    self.first_object + object_index * self.object_step,
  )
}

///|
fn HistoryPublisher::new(
  fixture : InteropFixture,
  track : @protocol.TrackName,
) -> HistoryPublisher {
  {
    fixture,
    track,
    items_sent: 0,
    total_items: fixture.normal_count(),
    paused: false,
    next_send_at: 0UL,
    generation_finished: false,
    subs: [],
    fill_jobs: [],
    stream_owners: {},
  }
}

///|
fn interop_location_le(
  group_a : UInt64,
  object_a : UInt64,
  group_b : UInt64,
  object_b : UInt64,
) -> Bool {
  group_a < group_b || (group_a == group_b && object_a <= object_b)
}

///|
fn history_order_before(a : (UInt64, UInt64), b : (UInt64, UInt64)) -> Bool {
  a.0 < b.0 || (a.0 == b.0 && a.1 < b.1)
}

///|
/// Resolve the inclusive End Location for a FETCH from the internal session
/// bounds. An internal end object of 0 means "through the end of the group".
/// Returns None when the request must be rejected with INVALID_RANGE.
fn history_fetch_end_location(
  fixture : InteropFixture,
  items_sent : Int32,
  start : (UInt64, UInt64),
  end : (UInt64, UInt64),
) -> (UInt64, UInt64)? {
  if items_sent <= 0 {
    return None
  }
  let largest = fixture.item_at(items_sent - 1)
  if !interop_location_le(start.0, start.1, largest.0, largest.1) {
    return None
  }
  let end_before_start = end.0 < start.0 ||
    (end.0 == start.0 && end.1 != 0UL && start.1 >= end.1)
  if end_before_start {
    return None
  }
  let requested_last = if end.1 > 0UL {
    (end.0, end.1 - 1UL)
  } else {
    (end.0, 0xffffffffffffffffUL)
  }
  let end_location = if interop_location_le(
      requested_last.0,
      requested_last.1,
      largest.0,
      largest.1,
    ) {
    requested_last
  } else {
    largest
  }
  if !interop_location_le(start.0, start.1, end_location.0, end_location.1) {
    return None
  }
  Some(end_location)
}

///|
/// List the existing Objects in a resolved fetch range. Groups follow the
/// requested group order, while Objects within a group are ascending.
fn history_fetch_locations(
  fixture : InteropFixture,
  start : (UInt64, UInt64),
  end_location : (UInt64, UInt64),
  descending : Bool,
) -> Array[(UInt64, UInt64)] {
  let locations : Array[(UInt64, UInt64)] = []
  let groups : Array[UInt64] = []
  if descending && end_location.0 > start.0 {
    let mut group = end_location.0
    while true {
      groups.push(group)
      if group <= start.0 {
        break
      }
      let step = fixture.group_step
      if step == 0UL || group - start.0 < step {
        break
      }
      group = group - step
    }
  } else {
    let mut group = start.0
    while true {
      groups.push(group)
      if group >= end_location.0 {
        break
      }
      let step = fixture.group_step
      if step == 0UL {
        break
      }
      group = group + step
    }
  }
  for group_id in groups {
    let group_first = if group_id == start.0 && start.1 > fixture.first_object {
      start.1
    } else {
      fixture.first_object
    }
    let group_last = if group_id == end_location.0 &&
      end_location.1 < fixture.last_object {
      end_location.1
    } else {
      fixture.last_object
    }
    let mut object_id = group_first
    while object_id <= group_last {
      locations.push((group_id, object_id))
      if object_id == group_last {
        break
      }
      let step = fixture.object_step
      if step == 0UL {
        break
      }
      object_id = object_id + step
    }
  }
  locations
}

///|
fn HistoryPublisher::fill_pending(self : HistoryPublisher) -> Bool {
  for job in self.fill_jobs {
    if !job.finished {
      return true
    }
  }
  false
}

///|
fn HistoryPublisher::open_subscription_group_stream(
  self : HistoryPublisher,
  peer : LifecyclePeer,
  sub_index : Int32,
  group_id : UInt64,
) -> Int64 raise {
  let sub = self.subs[sub_index]
  match sub.streams.get(group_id) {
    Some(stream) => return stream
    None => ()
  }
  let (_, notices, opened) = drive_session_result_with_context(
    peer.operations.open_object_group(
      StreamId(sub.stream),
      group_id,
      end_of_group=false,
      has_properties=false,
    ),
    peer.driver,
    "could not open history group \{group_id}",
  )
  self.observe_publisher_notices(peer, notices)
  let mut stream : Int64 = -1
  for (purpose, opened_stream) in opened {
    match purpose {
      Object(_) => stream = opened_stream
      _ => ()
    }
  }
  guard stream >= 0 else { fail("history group stream was not opened") }
  sub.streams[group_id] = stream
  sub.opened += 1
  self.stream_owners[stream] = sub_index
  stream
}

///|
fn HistoryPublisher::send_live_item_to_subscription(
  self : HistoryPublisher,
  peer : LifecyclePeer,
  sub_index : Int32,
  index : Int32,
) -> Unit raise {
  let sub = self.subs[sub_index]
  let (group_id, object_id) = self.fixture.item_at(index)
  let stream = self.open_subscription_group_stream(peer, sub_index, group_id)
  if stream < 0 {
    return
  }
  let frame = @protocol.SubgroupFrame::{
    object_id,
    status: Normal,
    properties: b"",
    payload: self.fixture.payload(object_id),
  }
  let (notices, _) = match
    peer.operations.send_object(StreamId(stream), frame) {
    Ok(_) => take_driver_events(peer.driver)
    Err(Session(SubscriptionNotAccepted)) => ([], [])
    Err(error) => fail("could not send history Object: \{error.message()}")
  }
  self.observe_publisher_notices(peer, notices)
  sub.next_index = index + 1
  if object_id == self.fixture.last_object {
    let (notices, _) = match
      peer.operations.finish_object_stream(StreamId(stream)) {
      Ok(_) => take_driver_events(peer.driver)
      Err(Session(_)) => ([], [])
      Err(Driver(error)) =>
        fail("could not finish history Object stream: \{error.to_repr()}")
    }
    self.observe_publisher_notices(peer, notices)
    sub.streams.remove(group_id)
  }
}

///|
fn history_fill_indices() -> Array[Int32] {
  [5, 6, 7, 8, 9, 10]
}

///|
fn fetch_request_gone(error : @session.SessionError) -> Bool {
  match error {
    UnknownRequest | UnknownStream | SubscriptionNotAccepted => true
    _ => false
  }
}

///|
fn HistoryPublisher::mark_fill_finished(
  self : HistoryPublisher,
  request_id : UInt64,
) -> Unit {
  for job in self.fill_jobs {
    if job.request_id == request_id {
      job.finished = true
    }
  }
}

///|
fn HistoryPublisher::send_fill_objects(
  self : HistoryPublisher,
  peer : LifecyclePeer,
) -> Unit raise {
  let indices = history_fill_indices()
  for job in self.fill_jobs {
    if job.finished {
      continue
    }
    while job.position < indices.length() {
      let index = indices[job.position]
      let (group_id, object_id) = self.fixture.item_at(index)
      let object = @protocol.FetchObject::{
        group_id,
        subgroup_id: Some(0UL),
        object_id,
        publisher_priority: 128,
        datagram_forwarding: false,
        properties: b"",
        payload: self.fixture.payload(object_id),
      }
      match
        peer.operations.send_fetch_object(RequestId(job.request_id), object) {
        Ok(_) => {
          let (notices, _) = take_driver_events(peer.driver)
          self.observe_publisher_notices(peer, notices)
        }
        Err(Session(error)) => {
          if fetch_request_gone(error) {
            job.finished = true
            return
          }
          fail("could not send fill FETCH Object: \{error.message()}")
        }
        Err(Driver(error)) =>
          fail("could not send fill FETCH Object: \{error.to_repr()}")
      }
      job.position += 1
      return
    }
    match peer.operations.finish_fetch(RequestId(job.request_id)) {
      Ok(_) => {
        let (notices, _) = take_driver_events(peer.driver)
        self.observe_publisher_notices(peer, notices)
        job.finished = true
      }
      Err(Session(error)) => {
        if fetch_request_gone(error) {
          job.finished = true
          return
        }
        fail("could not finish fill FETCH: \{error.message()}")
      }
      Err(Driver(error)) =>
        fail("could not finish fill FETCH: \{error.to_repr()}")
    }
  }
}

///|
fn HistoryPublisher::serve_fetch(
  self : HistoryPublisher,
  peer : LifecyclePeer,
  request : @session.InboundRequest,
  track : @protocol.TrackName,
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
  parameters : Array[@protocol.MessageParameter],
) -> Unit raise {
  guard track == self.track else { fail("FETCH requested an unexpected track") }
  let end_location = match
    history_fetch_end_location(
      self.fixture,
      self.items_sent,
      (start.group, start.object),
      (end.group, end.object),
    ) {
    Some(location) => location
    None => {
      let (_, notices, _) = drive_session_result_with_context(
        peer.operations.reject_fetch(request, {
          code: 0x11UL,
          retry_interval: 0UL,
          reason: b"",
          redirect: b"",
        }),
        peer.driver,
        "could not reject FETCH",
      )
      self.observe_publisher_notices(peer, notices)
      return
    }
  }
  let request_id = request.request_id()
  let (_, accept_notices, _) = drive_session_result_with_context(
    peer.operations.accept_fetch(request, {
      end_of_track: 0,
      end_location: { group: end_location.0, object: end_location.1, },
      parameters: [],
      track_properties: b"",
    }),
    peer.driver,
    "could not accept FETCH",
  )
  self.observe_publisher_notices(peer, accept_notices)

  let descending = match parameters {
    [] => false
    _ => {
      let mut value = false
      for parameter in parameters {
        if parameter is GroupOrder(order) {
          value = order == Descending
        }
      }
      value
    }
  }
  for
    location in history_fetch_locations(
      self.fixture,
      (start.group, start.object),
      end_location,
      descending,
    ) {
    let object = @protocol.FetchObject::{
      group_id: location.0,
      subgroup_id: Some(0UL),
      object_id: location.1,
      publisher_priority: 128,
      datagram_forwarding: false,
      properties: b"",
      payload: self.fixture.payload(location.1),
    }
    let (_, notices, _) = drive_session_result_with_context(
      peer.operations.send_fetch_object(request_id, object),
      peer.driver,
      "could not send FETCH Object",
    )
    self.observe_publisher_notices(peer, notices)
  }
  let (_, finish_notices, _) = drive_session_result_with_context(
    peer.operations.finish_fetch(request_id),
    peer.driver,
    "could not finish FETCH",
  )
  self.observe_publisher_notices(peer, finish_notices)
}

///|
fn HistoryPublisher::observe_publisher_notices(
  self : HistoryPublisher,
  peer : LifecyclePeer,
  notices : Array[@session.SessionNotice],
) -> Unit raise {
  for notice in notices {
    match notice {
      Subscribe(PeerSubscriptionRequestedNotice(request, subscribed_track, _)) => {
        guard subscribed_track == self.track else {
          fail("upstream SUBSCRIBE requested an unexpected track")
        }
        let (_, more, opened) = drive_session_result_with_context(
          peer.operations.accept_subscription(request),
          peer.driver,
          "could not accept the upstream SUBSCRIBE",
        )
        self.subs.push({
          stream: request.stream().to_int64(),
          next_index: self.items_sent,
          streams: {},
          opened: 0,
          finished: 0,
          done_sent: false,
        })
        for (purpose, _) in opened {
          match purpose {
            FetchData(fill_request) =>
              self.fill_jobs.push({
                request_id: fill_request.to_uint64(),
                position: 0,
                finished: false,
              })
            _ => ()
          }
        }
        self.observe_publisher_notices(peer, more)
      }
      Subscribe(PeerSubscriptionUpdateRequestedNotice(update, _, _)) => {
        let response = @protocol.RequestOkMessage::{
          parameters: [],
          properties: b"",
        }
        let (_, more, _) = drive_session_result_with_context(
          peer.operations.accept_subscription_update(update, response),
          peer.driver,
          "could not accept the history update",
        )
        self.observe_publisher_notices(peer, more)
      }
      Fetch(PeerFetchRequestedNotice(request, track, bounds, parameters)) => {
        let range = match bounds {
          Resolved(start, end) => Some((start, end))
          Unresolved => None
          @session.PeerFetchBounds::.. => None
        }
        match range {
          Some((start, end)) =>
            self.serve_fetch(peer, request, track, start, end, parameters)
          None => {
            let (_, notices, _) = drive_session_result_with_context(
              peer.operations.reject_fetch(request, {
                code: 0x11UL,
                retry_interval: 0UL,
                reason: b"",
                redirect: b"",
              }),
              peer.driver,
              "could not reject FETCH",
            )
            self.observe_publisher_notices(peer, notices)
          }
        }
      }
      Stream(ObjectStreamSendFinishedNotice(stream)) => {
        let stream_id = stream.to_int64()
        match self.stream_owners.get(stream_id) {
          Some(owner) => {
            self.stream_owners.remove(stream_id)
            self.subs[owner].finished += 1
          }
          None => ()
        }
      }
      Publish(PublishDoneNotice(_, done)) => {
        guard done.code == 2UL else {
          fail("publisher PUBLISH_DONE used code \{done.code}; expected 2")
        }
      }
      Publish(LocalPublishRejectedNotice(_, error)) =>
        fail("PUBLISH rejected: \{error.to_repr()}")
      Namespace(LocalNamespacePublicationRejectedNotice(_, _, error)) =>
        fail("PUBLISH_NAMESPACE rejected: \{error.to_repr()}")
      Fetch(PeerFetchResetNotice(request_id, _, _)) =>
        self.mark_fill_finished(request_id.to_uint64())
      Fetch(PeerFetchCancelledNotice(request, _)) =>
        self.mark_fill_finished(request.request_id().to_uint64())
      Lifecycle(SessionEndedNotice(end)) =>
        fail("history publisher session ended: \{end.to_repr()}")
      _ => ()
    }
  }
}

///|
fn HistoryPublisher::step(
  self : HistoryPublisher,
  peer : LifecyclePeer,
) -> Unit raise {
  self.send_fill_objects(peer)
  if self.subs.is_empty() {
    return
  }
  if !self.generation_finished &&
    !self.paused &&
    @env.now() >= self.next_send_at {
    let index = self.items_sent
    for sub_index in 0..<self.subs.length() {
      let sub = self.subs[sub_index]
      if sub.next_index == index {
        self.send_live_item_to_subscription(peer, sub_index, index)
      }
    }
    self.items_sent += 1
    if self.items_sent == 11 {
      self.paused = true
    }
    if self.items_sent == self.total_items {
      self.generation_finished = true
    }
    self.next_send_at = @env.now() + self.fixture.pace_ms
  }
  if self.generation_finished && !self.fill_pending() {
    for index in 0..<self.subs.length() {
      let sub = self.subs[index]
      if !sub.done_sent &&
        sub.next_index >= self.total_items &&
        sub.finished == sub.opened {
        sub.done_sent = true
        let (_, notices, _) = drive_session_result_with_context(
          peer.operations.publish_done(StreamId(sub.stream), 2UL, b""),
          peer.driver,
          "could not send history PUBLISH_DONE",
        )
        self.observe_publisher_notices(peer, notices)
      }
    }
  }
}

///|
priv struct HistoryFetchReader {
  fixture : InteropFixture
  kind : String
  track : @protocol.TrackName
  expected : Array[(UInt64, UInt64)]
  expected_end : (UInt64, UInt64)
  range_start : (UInt64, UInt64)
  range_end : (UInt64, UInt64)
  descending_groups : Bool
  mut active_request : UInt64
  mut expected_position : Int32
  mut range_ends : Int32
  mut invalid_phase : Bool
  mut invalid_rejected : Bool
  mut accepted : Bool
  mut finished : Bool
}

///|
fn HistoryFetchReader::new(
  fixture : InteropFixture,
  kind : String,
  track : @protocol.TrackName,
) -> HistoryFetchReader {
  let expected : Array[(UInt64, UInt64)] = []
  if kind == "fetch-descending" {
    expected.push((1UL, 0UL))
    expected.push((1UL, 1UL))
    expected.push((1UL, 2UL))
    expected.push((1UL, 3UL))
    expected.push((1UL, 4UL))
    expected.push((0UL, 0UL))
    expected.push((0UL, 1UL))
    expected.push((0UL, 2UL))
    expected.push((0UL, 3UL))
    expected.push((0UL, 4UL))
  } else {
    expected.push((1UL, 0UL))
    expected.push((1UL, 1UL))
    expected.push((1UL, 2UL))
    expected.push((1UL, 3UL))
    expected.push((1UL, 4UL))
  }
  let descending_groups = kind == "fetch-descending"
  let range_start = if descending_groups { (0UL, 0UL) } else { (1UL, 0UL) }
  {
    fixture,
    kind,
    track,
    expected,
    expected_end: (1UL, 4UL),
    range_start,
    range_end: (1UL, 4UL),
    descending_groups,
    active_request: 0UL,
    expected_position: 0,
    range_ends: 0,
    invalid_phase: kind == "fetch-error-recovery",
    invalid_rejected: false,
    accepted: false,
    finished: false,
  }
}

///|
fn HistoryFetchReader::order_key(
  self : HistoryFetchReader,
  group : UInt64,
  object : UInt64,
) -> (UInt64, UInt64) {
  if self.descending_groups {
    (self.range_end.0 - group, object)
  } else {
    (group, object)
  }
}

///|
fn history_fetch_location(
  group : UInt64,
  object : UInt64,
) -> @protocol.FetchLocation {
  { group, object, }
}

///|
fn HistoryFetchReader::send_request(
  self : HistoryFetchReader,
  peer : LifecyclePeer,
  invalid : Bool,
) -> Unit raise {
  let start = if invalid {
    history_fetch_location(99UL, 0UL)
  } else if self.kind == "fetch-descending" {
    history_fetch_location(0UL, 0UL)
  } else {
    history_fetch_location(1UL, 0UL)
  }
  let end = if invalid {
    history_fetch_location(100UL, 1UL)
  } else {
    history_fetch_location(1UL, 5UL)
  }
  let order : @protocol.FetchGroupOrder = if self.kind == "fetch-descending" {
    Descending
  } else {
    Ascending
  }
  let (request_id, _, _) = drive_session_result_with_context(
    peer.operations.fetch_track(self.track, start, end, [GroupOrder(order)]),
    peer.driver,
    "could not send FETCH",
  )
  self.active_request = request_id.to_uint64()
}

///|
fn HistoryFetchReader::observe(
  self : HistoryFetchReader,
  notices : Array[@session.SessionNotice],
) -> Unit raise {
  for notice in notices {
    match notice {
      Fetch(LocalFetchResponseAcceptedNotice(id, _, response)) if !self.invalid_phase &&
        id.to_uint64() == self.active_request => {
        guard response.end_location.group == self.expected_end.0 &&
          response.end_location.object == self.expected_end.1 else {
          fail("FETCH_OK returned an unexpected end location")
        }
        guard response.end_of_track == 0 else {
          fail("FETCH_OK reported end-of-track unexpectedly")
        }
        self.accepted = true
      }
      Fetch(FetchObjectReceivedNotice(id, object)) if !self.invalid_phase &&
        id.to_uint64() == self.active_request => {
        guard self.accepted else {
          fail("FETCH Object arrived before FETCH_OK")
        }
        guard self.expected_position < self.expected.length() else {
          fail("received an unexpected extra FETCH Object")
        }
        let expected = self.expected[self.expected_position]
        guard object.group_id == expected.0 && object.object_id == expected.1 else {
          fail(
            "FETCH Object order mismatch: got group \{object.group_id} object \{object.object_id}, expected group \{expected.0} object \{expected.1}",
          )
        }
        guard object.payload == self.fixture.payload(object.object_id) &&
          object.properties.is_empty() else {
          fail("FETCH Object payload or properties did not match")
        }
        self.expected_position += 1
      }
      Fetch(LocalFetchFinishedNotice(id)) if !self.invalid_phase &&
        id.to_uint64() == self.active_request => {
        guard self.expected_position == self.expected.length() else {
          fail(
            "FETCH finished after \{self.expected_position} objects; expected \{self.expected.length()}",
          )
        }
        self.finished = true
      }
      Fetch(LocalFetchResetNotice(id, _, code)) if id.to_uint64() ==
        self.active_request =>
        if self.finished {
          ()
        } else {
          fail("FETCH data stream was reset with code \{code}")
        }
      Fetch(LocalFetchCancelledNotice(id, code)) if id.to_uint64() ==
        self.active_request =>
        if self.finished {
          ()
        } else {
          fail("FETCH was cancelled with code \{code}")
        }
      Fetch(FetchRangeEndedNotice(id, range_end)) if id.to_uint64() ==
        self.active_request => {
        guard self.accepted else {
          fail("FETCH range end arrived before FETCH_OK")
        }
        let location = (range_end.group_id, range_end.object_id)
        guard interop_location_le(
            self.range_start.0,
            self.range_start.1,
            location.0,
            location.1,
          ) &&
          interop_location_le(
            location.0,
            location.1,
            self.range_end.0,
            self.range_end.1,
          ) else {
          fail(
            "FETCH returned a range end outside the requested range at group \{range_end.group_id} object \{range_end.object_id} kind \{range_end.kind.to_repr()}",
          )
        }
        let key = self.order_key(location.0, location.1)
        if self.expected_position < self.expected.length() {
          let next = self.expected[self.expected_position]
          guard history_order_before(key, self.order_key(next.0, next.1)) else {
            fail(
              "FETCH range end at group \{range_end.group_id} object \{range_end.object_id} covers expected Object group \{next.0} object \{next.1}",
            )
          }
          if self.expected_position > 0 {
            let previous = self.expected[self.expected_position - 1]
            guard history_order_before(
              self.order_key(previous.0, previous.1),
              key,
            ) else {
              fail(
                "FETCH range end at group \{range_end.group_id} object \{range_end.object_id} does not advance past the last delivered Object",
              )
            }
          }
        } else {
          let last = self.expected[self.expected.length() - 1]
          guard history_order_before(self.order_key(last.0, last.1), key) else {
            fail(
              "FETCH range end at group \{range_end.group_id} object \{range_end.object_id} does not advance past the last delivered Object",
            )
          }
        }
        self.range_ends += 1
      }
      Fetch(LocalFetchFailedNotice(id, error)) if id.to_uint64() ==
        self.active_request =>
        if self.invalid_phase && !self.invalid_rejected {
          guard error.code == 0x11UL else {
            fail(
              "invalid FETCH returned code \{error.code}; expected INVALID_RANGE (0x11)",
            )
          }
          self.invalid_rejected = true
          self.invalid_phase = false
          self.active_request = 0UL
        } else {
          fail("valid FETCH failed with code \{error.code}")
        }
      Lifecycle(SessionEndedNotice(end)) =>
        fail("FETCH reader session ended: \{end.to_repr()}")
      _ => ()
    }
  }
}

///|
priv struct HistoryJoinReader {
  fixture : InteropFixture
  subscription : UInt64
  fill_expected : Array[(UInt64, UInt64)]
  fill_start : (UInt64, UInt64)
  fill_end : (UInt64, UInt64)
  mut established : Bool
  mut fill_finished : Bool
  mut fill_objects : Int32
  mut fill_position : Int32
  mut fill_range_ends : Int32
  mut live_objects : Int32
  mut done : Bool
  fill_seen : Map[UInt64, Bool]
  live_seen : Map[UInt64, Bool]
}

///|
fn HistoryJoinReader::new(
  fixture : InteropFixture,
  subscription : UInt64,
) -> HistoryJoinReader {
  let fill_expected : Array[(UInt64, UInt64)] = []
  for index in history_fill_indices() {
    fill_expected.push(fixture.item_at(index))
  }
  let fill_start = fill_expected[0]
  let fill_end = fill_expected[fill_expected.length() - 1]
  {
    fixture,
    subscription,
    fill_expected,
    fill_start,
    fill_end,
    established: false,
    fill_finished: false,
    fill_objects: 0,
    fill_position: 0,
    fill_range_ends: 0,
    live_objects: 0,
    done: false,
    fill_seen: {},
    live_seen: {},
  }
}

///|
fn HistoryJoinReader::observe(
  self : HistoryJoinReader,
  notices : Array[@session.SessionNotice],
) -> Unit raise {
  for notice in notices {
    match notice {
      Subscribe(LocalSubscribeEstablishedNotice(id, _)) if id.to_uint64() ==
        self.subscription => self.established = true
      Subscribe(LocalSubscribeRejectedNotice(id, error)) if id.to_uint64() ==
        self.subscription => fail("join SUBSCRIBE rejected: \{error.to_repr()}")
      Fetch(FetchObjectReceivedNotice(id, object)) if id.to_uint64() ==
        self.subscription => {
        guard self.fill_position < self.fill_expected.length() else {
          fail("join fill returned an unexpected extra Object")
        }
        let expected = self.fill_expected[self.fill_position]
        guard object.group_id == expected.0 && object.object_id == expected.1 else {
          fail(
            "join fill Object order mismatch: got group \{object.group_id} object \{object.object_id}, expected group \{expected.0} object \{expected.1}",
          )
        }
        let index = match
          self.fixture.location_index(object.group_id, object.object_id) {
          Some(value) => value
          None => fail("join fill returned an unexpected location")
        }
        guard index >= 5UL && index <= 10UL else {
          fail("join fill returned an Object outside the fill range")
        }
        guard self.fill_seen.get(index) is None else {
          fail("join fill returned a duplicate Object")
        }
        guard object.payload == self.fixture.payload(object.object_id) &&
          object.properties.is_empty() else {
          fail("join fill Object payload or properties did not match")
        }
        self.fill_seen[index] = true
        self.fill_position += 1
        self.fill_objects += 1
      }
      Fetch(LocalFetchFinishedNotice(id)) if id.to_uint64() == self.subscription =>
        self.fill_finished = true
      Fetch(LocalFetchResetNotice(id, _, code)) if id.to_uint64() ==
        self.subscription =>
        if self.fill_finished {
          ()
        } else {
          fail("join fill fetch was reset with code \{code}")
        }
      Fetch(LocalFetchCancelledNotice(id, code)) if id.to_uint64() ==
        self.subscription =>
        if self.fill_finished {
          ()
        } else {
          fail("join fill fetch was cancelled with code \{code}")
        }
      Fetch(LocalFetchFailedNotice(id, error)) if id.to_uint64() ==
        self.subscription => fail("join fill fetch failed: \{error.to_repr()}")
      Fetch(FetchRangeEndedNotice(id, range_end)) if id.to_uint64() ==
        self.subscription => {
        let location = (range_end.group_id, range_end.object_id)
        guard interop_location_le(
            self.fill_start.0,
            self.fill_start.1,
            location.0,
            location.1,
          ) &&
          interop_location_le(
            location.0,
            location.1,
            self.fill_end.0,
            self.fill_end.1,
          ) else {
          fail(
            "join fill returned a range end outside the fill range at group \{range_end.group_id} object \{range_end.object_id} kind \{range_end.kind.to_repr()}",
          )
        }
        guard self.fill_position < self.fill_expected.length() else {
          fail(
            "join fill returned a range end after the fill range at group \{range_end.group_id} object \{range_end.object_id}",
          )
        }
        let next = self.fill_expected[self.fill_position]
        guard history_order_before(location, next) else {
          fail(
            "join fill range end at group \{range_end.group_id} object \{range_end.object_id} covers expected Object group \{next.0} object \{next.1}",
          )
        }
        if self.fill_position > 0 {
          let previous = self.fill_expected[self.fill_position - 1]
          guard history_order_before(previous, location) else {
            fail(
              "join fill range end at group \{range_end.group_id} object \{range_end.object_id} does not advance past the last delivered Object",
            )
          }
        }
        self.fill_range_ends += 1
      }
      Object(ObjectReceivedNotice(id, _, _, header, frames)) if id.to_uint64() ==
        self.subscription =>
        for frame_index in 0..<frames.length() {
          if stream_frame_is_end_of_track(
              frames,
              frame_index,
              header.group_id,
              5UL,
              4UL,
            ) {
            continue
          }
          let frame = frames[frame_index]
          let index = match
            self.fixture.location_index(header.group_id, frame.object_id) {
            Some(value) => value
            None => fail("join live Object used an unexpected location")
          }
          guard index >= 11UL && index < 30UL else {
            fail("join live subscription delivered a historical Object")
          }
          guard self.live_seen.get(index) is None else {
            fail("join live subscription delivered a duplicate Object")
          }
          guard frame.status == Normal &&
            frame.properties.is_empty() &&
            frame.payload == self.fixture.payload(frame.object_id) else {
            fail("join live Object did not match the fixture")
          }
          self.live_seen[index] = true
          self.live_objects += 1
        }
      Publish(PublishDoneNotice(id, done)) if id.to_uint64() ==
        self.subscription => {
        guard done.code == 2UL else {
          fail("join PUBLISH_DONE used code \{done.code}; expected 2")
        }
        self.done = true
      }
      Lifecycle(SessionEndedNotice(end)) =>
        fail("join reader session ended: \{end.to_repr()}")
      _ => ()
    }
  }
}

///|
fn interop_run_history_scenario(
  context : InteropContext,
  test_case : String,
) -> Unit raise {
  let fixture = InteropFixture::history()
  let run_id = interop_run_id()
  let track_namespace = @protocol.TrackNamespace::{
    fields: [b"moq-test", @utf8.encode(test_case), @utf8.encode(run_id)],
  }
  let track = @protocol.TrackName::{
    namespace_fields: track_namespace.fields.copy(),
    name: b"track",
  }
  let publisher = context.connect("publisher")
  defer publisher.client.close()
  let (publication, notices, opened) = drive_session_result_with_context(
    publisher.operations.publish_namespace(track_namespace, []),
    publisher.driver,
    "could not publish the namespace",
  )
  let publication = publication.to_uint64()
  ignore(lifecycle_request_stream(opened, publication))
  interop_wait_namespace_accepted(publisher, publication, notices, 5000UL)
  let history = HistoryPublisher::new(fixture, track)

  let (subscriber, _, observer) = interop_start_subscription(
    context,
    "subscriber",
    fixture,
    track,
    interop_subscription_parameters(None, false),
  )
  defer subscriber.client.close()
  let deadline = @env.now() + 15000UL
  while @env.now() < deadline &&
        !(history.items_sent == 11 && history.paused && observer.objects == 11) {
    observer.observe_notices(lifecycle_poll(subscriber, 2))
    history.observe_publisher_notices(publisher, lifecycle_poll(publisher, 2))
    history.step(publisher)
  }
  guard history.items_sent == 11 && history.paused && observer.objects == 11 else {
    fail("live subscriber did not reach the history pause point")
  }

  let reader_role = if test_case == "join" { "joiner" } else { "fetcher" }
  let reader = context.connect(reader_role)
  defer reader.client.close()

  if test_case == "join" {
    let parameters : Array[@protocol.MessageParameter] = [
      LocationFilter(NextObject),
      GroupOrder(Ascending),
      FillParameters([LocationFilter(RelativeStart(2UL))]),
    ]
    let (join_id, initial_join_notices, _) = drive_session_result_with_context(
      reader.operations.subscribe_track(track, parameters~),
      reader.driver,
      "could not send join SUBSCRIBE",
    )
    let join_reader = HistoryJoinReader::new(fixture, join_id.to_uint64())
    join_reader.observe(initial_join_notices)
    let mut unpaused = false
    while @env.now() < deadline {
      if !unpaused && join_reader.established {
        unpaused = true
        history.paused = false
      }
      observer.observe_notices(lifecycle_poll(subscriber, 2))
      history.observe_publisher_notices(publisher, lifecycle_poll(publisher, 2))
      history.step(publisher)
      let join_notices = lifecycle_poll(reader, 2)
      join_reader.observe(join_notices)
      if join_reader.established && !unpaused {
        unpaused = true
        history.paused = false
      }
      if unpaused &&
        observer.complete() &&
        join_reader.fill_finished &&
        join_reader.fill_objects == 6 &&
        join_reader.live_objects == 19 &&
        join_reader.done &&
        history.generation_finished &&
        !history.fill_pending() {
        let settle = @env.now() + 20UL
        while @env.now() < settle {
          observer.observe_notices(lifecycle_poll(subscriber, 2))
          history.observe_publisher_notices(
            publisher,
            lifecycle_poll(publisher, 2),
          )
          history.step(publisher)
          join_reader.observe(lifecycle_poll(reader, 2))
        }
        break
      }
    }
    guard join_reader.established &&
      join_reader.fill_finished &&
      join_reader.fill_objects == 6 &&
      join_reader.live_objects == 19 &&
      join_reader.done else {
      fail(
        "join result incomplete: established=\{join_reader.established} fill_finished=\{join_reader.fill_finished} fill_objects=\{join_reader.fill_objects} fill_range_ends=\{join_reader.fill_range_ends} live_objects=\{join_reader.live_objects} done=\{join_reader.done}",
      )
    }
    observer.check_complete()
  } else {
    let fetch_reader = HistoryFetchReader::new(fixture, test_case, track)
    if fetch_reader.invalid_phase {
      fetch_reader.send_request(reader, true)
    } else {
      fetch_reader.send_request(reader, false)
    }
    let mut valid_sent = !fetch_reader.invalid_phase
    let mut unpaused = false
    let mut reader_notices : Array[@session.SessionNotice] = []
    while @env.now() < deadline {
      if !unpaused && fetch_reader.accepted {
        unpaused = true
        history.paused = false
      }
      observer.observe_notices(lifecycle_poll(subscriber, 2))
      history.observe_publisher_notices(publisher, lifecycle_poll(publisher, 2))
      history.step(publisher)
      reader_notices = reader_notices + lifecycle_poll(reader, 2)
      let pending = reader_notices
      reader_notices = []
      fetch_reader.observe(pending)
      if fetch_reader.invalid_rejected && !valid_sent {
        valid_sent = true
        fetch_reader.send_request(reader, false)
      }
      if !unpaused && fetch_reader.accepted {
        unpaused = true
        history.paused = false
      }
      if unpaused &&
        fetch_reader.finished &&
        observer.complete() &&
        history.generation_finished {
        let settle = @env.now() + 20UL
        while @env.now() < settle {
          observer.observe_notices(lifecycle_poll(subscriber, 2))
          history.observe_publisher_notices(
            publisher,
            lifecycle_poll(publisher, 2),
          )
          history.step(publisher)
          fetch_reader.observe(lifecycle_poll(reader, 2))
        }
        break
      }
    }
    guard fetch_reader.finished && unpaused else {
      fail(
        "FETCH did not finish: accepted=\{fetch_reader.accepted} finished=\{fetch_reader.finished} objects=\{fetch_reader.expected_position}/\{fetch_reader.expected.length()} range_ends=\{fetch_reader.range_ends} unpaused=\{unpaused} invalid_rejected=\{fetch_reader.invalid_rejected}",
      )
    }
    if test_case == "fetch-error-recovery" {
      guard fetch_reader.invalid_rejected else {
        fail("invalid FETCH was not rejected with INVALID_RANGE")
      }
    }
    observer.check_complete()
  }
}
