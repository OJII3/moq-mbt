///|
priv struct InteropFixture {
  mode : Int32
  first_group : UInt64
  first_object : UInt64
  last_group : UInt64
  last_object : UInt64
  objects_per_group : Int32
  size0 : Int32
  size : Int32
  pace_ms : UInt64
  group_step : UInt64
  object_step : UInt64
  markers : Bool
  extensions : Int32
  priority : Int32
}

///|
fn InteropFixture::base() -> InteropFixture {
  {
    mode: 0,
    first_group: 0UL,
    first_object: 0UL,
    last_group: 2UL,
    last_object: 5UL,
    objects_per_group: 5,
    size0: 64,
    size: 32,
    pace_ms: 2UL,
    group_step: 1UL,
    object_step: 1UL,
    markers: true,
    extensions: 0,
    priority: 200,
  }
}

///|
fn InteropFixture::baseline() -> InteropFixture {
  { ..InteropFixture::base(), last_object: 4UL, markers: false, priority: 128, }
}

///|
fn InteropFixture::for_case(name : String) -> InteropFixture? {
  let base = InteropFixture::base()
  match name {
    "data-subgroup-basic" | "publish-track-subscribe" =>
      Some(InteropFixture::baseline())
    "subscribe-cancel-live" =>
      Some({ ..base, markers: false, pace_ms: 50UL, priority: 128, })
    "moq-test-subgroup-per-group-eog" => Some(base)
    "moq-test-subgroup-per-group-no-eog" => Some({ ..base, markers: false, })
    "moq-test-subgroup-per-group-nonzero-start" =>
      Some({
        ..base,
        first_group: 6UL,
        last_group: 8UL,
        first_object: 3UL,
        last_object: 5UL,
      })
    "moq-test-subgroup-per-object" =>
      Some({
        ..base,
        mode: 1,
        last_group: 1UL,
        last_object: 3UL,
        objects_per_group: 4,
        markers: false,
      })
    "moq-test-subgroup-per-object-sparse-ids" =>
      Some({
        ..base,
        mode: 1,
        first_group: 4UL,
        last_group: 4UL,
        first_object: 2UL,
        last_object: 8UL,
        object_step: 3UL,
        markers: false,
      })
    "moq-test-two-subgroups-eog" =>
      Some({ ..base, mode: 2, last_object: 6UL, objects_per_group: 6, })
    "moq-test-two-subgroups-no-eog" =>
      Some({
        ..base,
        mode: 2,
        last_object: 6UL,
        objects_per_group: 6,
        markers: false,
      })
    "moq-test-datagram" =>
      Some({ ..base, mode: 3, last_object: 4UL, markers: false, pace_ms: 20UL, })
    "moq-test-datagram-nonzero-start" =>
      Some({
        ..base,
        mode: 3,
        first_group: 6UL,
        last_group: 8UL,
        first_object: 3UL,
        last_object: 5UL,
        markers: false,
        pace_ms: 20UL,
      })
    "moq-test-datagram-sparse-ids" =>
      Some({
        ..base,
        mode: 3,
        first_group: 10UL,
        last_group: 24UL,
        first_object: 3UL,
        last_object: 7UL,
        group_step: 7UL,
        object_step: 2UL,
        markers: false,
        pace_ms: 20UL,
      })
    "moq-test-datagram-eog" => Some({ ..base, mode: 3, pace_ms: 20UL, })
    "moq-test-extensions" => Some({ ..base, extensions: 3, })
    "moq-test-extensions-integer-only" => Some({ ..base, extensions: 1, })
    "moq-test-extensions-variable-only" => Some({ ..base, extensions: 2, })
    "moq-test-object-fragmentation" =>
      Some({
        ..base,
        mode: 4,
        last_group: 0UL,
        last_object: 0UL,
        size0: 96,
        size: 96,
        markers: false,
        priority: 128,
      })
    "moq-test-object-large-id" =>
      Some({
        ..base,
        first_group: 1099511627776UL,
        last_group: 1099511627777UL,
        first_object: 1099511627781UL,
        last_object: 1099511627785UL,
        object_step: 2UL,
        markers: false,
      })
    "moq-test-increments" =>
      Some({
        ..base,
        first_group: 10UL,
        last_group: 24UL,
        first_object: 3UL,
        last_object: 7UL,
        objects_per_group: 3,
        size0: 40,
        size: 24,
        group_step: 7UL,
        object_step: 2UL,
        markers: false,
      })
    "moq-test-forward-zero" =>
      Some({
        ..base,
        last_group: 1UL,
        last_object: 2UL,
        objects_per_group: 3,
        markers: false,
      })
    _ => None
  }
}

///|
fn InteropFixture::history() -> InteropFixture {
  { ..InteropFixture::baseline(), last_group: 5UL, size: 64, pace_ms: 10UL, }
}

///|
fn InteropFixture::tuple(self : InteropFixture) -> Array[String] {
  [
    "moq-test-00",
    self.mode.to_string(),
    self.first_group.to_string(),
    self.first_object.to_string(),
    self.last_group.to_string(),
    self.last_object.to_string(),
    self.objects_per_group.to_string(),
    self.size0.to_string(),
    self.size.to_string(),
    self.pace_ms.to_string(),
    self.group_step.to_string(),
    self.object_step.to_string(),
    if self.markers {
      "1"
    } else {
      "0"
    },
    if (self.extensions & 1) != 0 {
      "1"
    } else {
      "-1"
    },
    if (self.extensions & 2) != 0 {
      "2"
    } else {
      "-1"
    },
    "0",
  ]
}

///|
fn InteropFixture::width(self : InteropFixture) -> Int32 {
  if self.group_step == 0UL ||
    self.object_step == 0UL ||
    self.last_group < self.first_group ||
    self.last_object < self.first_object {
    0
  } else {
    ((self.last_object - self.first_object) / self.object_step).to_int() + 1
  }
}

///|
fn InteropFixture::groups(self : InteropFixture) -> Int32 {
  if self.group_step == 0UL ||
    self.object_step == 0UL ||
    self.last_group < self.first_group ||
    self.last_object < self.first_object {
    0
  } else {
    ((self.last_group - self.first_group) / self.group_step).to_int() + 1
  }
}

///|
fn InteropFixture::normal_count(self : InteropFixture) -> Int32 {
  let groups = self.groups()
  let width = self.width()
  if self.markers {
    groups * width - groups
  } else {
    groups * width
  }
}

///|
fn InteropFixture::marker_count(self : InteropFixture) -> Int32 {
  if self.markers {
    self.groups()
  } else {
    0
  }
}

///|
fn InteropFixture::properties(self : InteropFixture) -> Bytes {
  match self.extensions {
    0 => b""
    1 => b"\x02\x01"
    2 => b"\x05\x01x"
    _ => b"\x02\x01\x03\x01x"
  }
}

///|
fn InteropFixture::payload(self : InteropFixture, object_id : UInt64) -> Bytes {
  let length = if object_id == self.first_object {
    self.size0
  } else {
    self.size
  }
  Bytes::make(length, b't')
}

///|
fn InteropFixture::priority_for(
  self : InteropFixture,
  group_id : UInt64,
) -> Byte {
  let value = if self.priority == 128 {
    128
  } else {
    200 + (group_id % 2UL).to_int()
  }
  value.to_byte()
}

///|
fn InteropFixture::is_marker(self : InteropFixture, object_id : UInt64) -> Bool {
  self.markers && object_id == self.last_object
}

///|
fn InteropFixture::location_index(
  self : InteropFixture,
  group_id : UInt64,
  object_id : UInt64,
) -> UInt64? {
  let width = self.width()
  if width == 0 ||
    group_id < self.first_group ||
    group_id > self.last_group ||
    object_id < self.first_object ||
    object_id > self.last_object ||
    (group_id - self.first_group) % self.group_step != 0UL ||
    (object_id - self.first_object) % self.object_step != 0UL {
    return None
  }
  let group_index = (group_id - self.first_group) / self.group_step
  let object_index = (object_id - self.first_object) / self.object_step
  Some(group_index * width.to_uint64() + object_index)
}

///|
priv struct InteropObserver {
  fixture : InteropFixture
  subscription : UInt64
  expect_datagrams : Bool
  expect_none : Bool
  mut done : Bool
  mut objects : Int32
  mut markers : Int32
  mut track_alias : UInt64?
  mut canceled : Bool
  mut post_cancel_objects : Int32
  seen : Map[UInt64, Bool]
}

///|
fn InteropObserver::new(
  fixture : InteropFixture,
  subscription : UInt64,
  expect_none : Bool,
) -> InteropObserver {
  {
    fixture,
    subscription,
    expect_datagrams: fixture.mode == 3,
    expect_none,
    done: false,
    objects: 0,
    markers: 0,
    track_alias: None,
    canceled: false,
    post_cancel_objects: 0,
    seen: {},
  }
}

///|
fn InteropObserver::observe_slot(
  self : InteropObserver,
  group_id : UInt64,
  object_id : UInt64,
  status : @protocol.ObjectStatus,
  properties : Bytes,
  payload : Bytes,
) -> Unit raise {
  let index = match self.fixture.location_index(group_id, object_id) {
    Some(value) => value
    None =>
      fail(
        "received an unexpected location group \{group_id} object \{object_id}",
      )
  }
  guard self.seen.get(index) is None else {
    fail("received group \{group_id} object \{object_id} more than once")
  }
  self.seen[index] = true
  if self.fixture.is_marker(object_id) {
    guard status == EndOfGroup else {
      fail("group \{group_id} object \{object_id} was not an EndOfGroup marker")
    }
    guard payload.is_empty() && properties.is_empty() else {
      fail(
        "group \{group_id} object \{object_id} marker carried a payload or properties",
      )
    }
    self.markers += 1
  } else {
    guard status == Normal else {
      fail("group \{group_id} object \{object_id} used an unexpected status")
    }
    let expected = self.fixture.payload(object_id)
    guard payload == expected else {
      fail(
        "group \{group_id} object \{object_id} payload did not match the fixture",
      )
    }
    guard properties == self.fixture.properties() else {
      fail(
        "group \{group_id} object \{object_id} properties did not match the fixture",
      )
    }
    self.objects += 1
  }
}

///|
fn InteropObserver::observe_stream(
  self : InteropObserver,
  header : @protocol.SubgroupHeader,
  frames : Array[@protocol.SubgroupFrame],
) -> Unit raise {
  match self.track_alias {
    Some(alias_value) =>
      if header.track_alias != alias_value {
        fail("Object stream Track Alias did not match SUBSCRIBE_OK")
      }
    None => ()
  }
  let end_of_track_only = frames.length() == 1 && frames[0].status == EndOfTrack
  let first_object_id = if frames.is_empty() {
    0UL
  } else {
    frames[0].object_id
  }
  let subgroup = match header.subgroup_id_mode {
    Zero => 0UL
    Explicit(value) => value
    FirstObject => first_object_id
    @protocol.SubgroupIdMode::.. => first_object_id
  }
  if !end_of_track_only {
    guard !self.expect_datagrams else {
      fail("received a Subgroup Object on a datagram track")
    }
    let expected_priority = self.fixture.priority_for(header.group_id)
    let actual_priority : Byte = match header.publisher_priority {
      Some(value) => value
      None => (128).to_byte()
    }
    guard actual_priority == expected_priority else {
      fail(
        "group \{header.group_id} used Publisher Priority \{actual_priority}; expected \{expected_priority}",
      )
    }
  }
  for index in 0..<frames.length() {
    if stream_frame_is_end_of_track(
        frames,
        index,
        header.group_id,
        self.fixture.last_group,
        self.fixture.last_object,
      ) {
      continue
    }
    let frame = frames[index]
    let expected_subgroup = match self.fixture.mode {
      1 => frame.object_id
      2 => frame.object_id % 2UL
      _ => 0UL
    }
    guard subgroup == expected_subgroup else {
      fail(
        "group \{header.group_id} object \{frame.object_id} used Subgroup \{subgroup}; expected \{expected_subgroup}",
      )
    }
    self.observe_slot(
      header.group_id,
      frame.object_id,
      frame.status,
      frame.properties,
      frame.payload,
    )
  }
}

///|
fn InteropObserver::observe_datagram(
  self : InteropObserver,
  datagram : @protocol.ObjectDatagram,
) -> Unit raise {
  match self.track_alias {
    Some(alias_value) =>
      if datagram.track_alias != alias_value {
        fail("Object Datagram Track Alias did not match SUBSCRIBE_OK")
      }
    None => ()
  }
  if datagram_is_end_of_track(
      datagram,
      self.fixture.last_group,
      self.fixture.last_object,
    ) {
    return
  }
  guard self.expect_datagrams else {
    fail("received an unexpected Object Datagram")
  }
  guard !datagram.end_of_group else {
    fail("Object Datagram unexpectedly set end_of_group")
  }
  let expected_priority = self.fixture.priority_for(datagram.group_id)
  let actual_priority : Byte = match datagram.publisher_priority {
    Some(value) => value
    None => (128).to_byte()
  }
  guard actual_priority == expected_priority else {
    fail(
      "datagram group \{datagram.group_id} used Publisher Priority \{actual_priority}; expected \{expected_priority}",
    )
  }
  self.observe_slot(
    datagram.group_id,
    datagram.object_id,
    datagram.status,
    datagram.properties,
    datagram.payload,
  )
}

///|
fn InteropObserver::observe_notices(
  self : InteropObserver,
  notices : Array[@session.SessionNotice],
) -> Unit raise {
  for notice in notices {
    match notice {
      Subscribe(LocalSubscribeEstablishedNotice(id, established_alias)) if id.to_uint64() ==
        self.subscription =>
        self.track_alias = Some(established_alias.to_uint64())
      Subscribe(LocalSubscribeRejectedNotice(id, error)) if id.to_uint64() ==
        self.subscription => fail("SUBSCRIBE rejected: \{error.to_repr()}")
      Object(ObjectReceivedNotice(id, _, _, header, frames)) if id.to_uint64() ==
        self.subscription => {
        guard !self.canceled else {
          self.post_cancel_objects += 1
          fail("received an Object after cancelling the subscription")
        }
        self.observe_stream(header, frames)
      }
      Datagram(ObjectDatagramReceivedNotice(id, _, datagram)) if id.to_uint64() ==
        self.subscription => {
        guard !self.canceled else {
          self.post_cancel_objects += 1
          fail("received an Object Datagram after cancelling the subscription")
        }
        self.observe_datagram(datagram)
      }
      Publish(PublishDoneNotice(id, done)) if id.to_uint64() ==
        self.subscription => {
        guard done.code == 2UL else {
          fail("PUBLISH_DONE used code \{done.code}; expected TRACK_ENDED (2)")
        }
        self.done = true
      }
      Lifecycle(SessionEndedNotice(end)) =>
        fail("subscriber session ended: \{end.to_repr()}")
      _ => ()
    }
  }
}

///|
fn InteropObserver::complete(self : InteropObserver) -> Bool {
  self.done &&
  (if self.expect_none {
    self.objects == 0 && self.markers == 0
  } else {
    self.objects == self.fixture.normal_count() &&
    self.markers == self.fixture.marker_count()
  })
}

///|
fn InteropObserver::check_complete(self : InteropObserver) -> Unit raise {
  guard self.done else { fail("timed out waiting for PUBLISH_DONE") }
  if self.expect_none {
    guard self.objects == 0 && self.markers == 0 else {
      fail(
        "received \{self.objects} objects and \{self.markers} markers; expected none with FORWARD=0",
      )
    }
  } else {
    guard self.objects == self.fixture.normal_count() &&
      self.markers == self.fixture.marker_count() else {
      fail(
        "received \{self.objects} objects and \{self.markers} markers; expected \{self.fixture.normal_count()} objects and \{self.fixture.marker_count()} markers",
      )
    }
  }
}

///|
priv struct InteropFixtureSender {
  fixture : InteropFixture
  track : @protocol.TrackName
  track_alias : UInt64
  forward_zero : Bool
  tolerate_closed : Bool
  publish_request : UInt64
  publish_stream : Int64
  mut forward_enabled : Bool
  mut forward_state_known : Bool
  mut forward_wait_deadline : UInt64
  mut publish_accepted : Bool
  mut active : Bool
  mut stopped : Bool
  mut started : Bool
  mut finished_generation : Bool
  mut done_allowed : Bool
  mut next_group : UInt64
  mut next_object : UInt64
  mut next_send_at : UInt64
  mut done_ready_at : UInt64
  mut done_sent : Bool
  mut done_observed : Bool
  mut sub_stream : Int64
  mut opened_streams : Int32
  mut finished_streams : Int32
  mut fragmented_sent : Bool
  open_stream_ids : Map[Int64, Bool]
  streams : Map[String, Int64]
}

///|
fn InteropFixtureSender::new(
  fixture : InteropFixture,
  track : @protocol.TrackName,
  track_alias : UInt64,
  publish_request : UInt64,
  publish_stream : Int64,
  forward_zero : Bool,
  tolerate_closed : Bool,
) -> InteropFixtureSender {
  {
    fixture,
    track,
    track_alias,
    forward_zero,
    tolerate_closed,
    publish_request,
    publish_stream,
    forward_enabled: !forward_zero,
    forward_state_known: false,
    forward_wait_deadline: 0UL,
    publish_accepted: false,
    active: false,
    stopped: false,
    started: false,
    finished_generation: false,
    done_allowed: fixture.mode != 3,
    next_group: fixture.first_group,
    next_object: fixture.first_object,
    next_send_at: 0UL,
    done_ready_at: 0UL,
    done_sent: false,
    done_observed: false,
    sub_stream: publish_stream,
    opened_streams: 0,
    finished_streams: 0,
    fragmented_sent: false,
    open_stream_ids: {},
    streams: {},
  }
}

///|
let relay_forward_zero_match_wait_ms : UInt64 = 50UL

///|
/// Wall-clock fallback before publishing when the relay never sends a
/// REQUEST_UPDATE that reveals the forwarding state. Some relays (for example
/// the native relay) never send an upstream REQUEST_UPDATE, so the interop
/// fixture cannot wait for an event forever; after this fallback it assumes
/// forwarding is enabled. Tests that need exact forwarding semantics should
/// drive the state from the REQUEST_UPDATE notice instead.
let relay_forward_wait_ms : UInt64 = 100UL

///|
fn InteropFixtureSender::effective_forward(self : InteropFixtureSender) -> Bool {
  if self.forward_state_known {
    self.forward_enabled
  } else {
    self.forward_enabled && @env.now() >= self.forward_wait_deadline
  }
}

///|
fn InteropFixtureSender::start(
  self : InteropFixtureSender,
  sub_stream : Int64,
) -> Unit {
  self.sub_stream = sub_stream
  self.active = true
  self.started = true
  self.next_group = self.fixture.first_group
  self.next_object = self.fixture.first_object
  self.next_send_at = @env.now() + 25UL
  self.forward_wait_deadline = @env.now() + relay_forward_wait_ms
  if self.forward_zero {
    self.finished_generation = true
    self.done_ready_at = @env.now() + relay_forward_zero_match_wait_ms
  }
}

///|
fn InteropFixtureSender::finish_stream_key(
  self : InteropFixtureSender,
  peer : LifecyclePeer,
  key : String,
) -> Unit raise {
  match self.streams.get(key) {
    Some(stream) => {
      let (_, notices, _) = drive_session_result(
        peer.operations.finish_object_stream(StreamId(stream)),
        peer.driver,
      )
      self.observe_publisher_notices(peer, notices)
      self.streams.remove(key)
    }
    None => ()
  }
}

///|
fn InteropFixtureSender::open_stream(
  self : InteropFixtureSender,
  peer : LifecyclePeer,
  group_id : UInt64,
  subgroup_id : UInt64,
) -> Int64 raise {
  let key = "\{group_id}:\{subgroup_id}"
  match self.streams.get(key) {
    Some(stream) => return stream
    None => ()
  }
  let properties = self.fixture.properties()
  let header = @protocol.SubgroupHeader::{
    track_alias: self.track_alias,
    group_id,
    subgroup_id_mode: if subgroup_id == 0UL {
      Zero
    } else {
      Explicit(subgroup_id)
    },
    publisher_priority: Some(self.fixture.priority_for(group_id)),
    end_of_group: false,
    first_object: true,
    has_properties: !properties.is_empty(),
  }
  let (notices, opened) = match
    peer.operations.open_object_stream(StreamId(self.sub_stream), header) {
    Ok(_) => take_driver_events(peer.driver)
    Err(Session(SubscriptionNotAccepted)) if self.tolerate_closed => {
      self.stopped = true
      return -1
    }
    Err(error) => fail("could not open a Subgroup stream: \{error.message()}")
  }
  self.observe_publisher_notices(peer, notices)
  if self.stopped {
    return -1
  }
  let mut stream : Int64 = -1
  for (purpose, opened_stream) in opened {
    match purpose {
      Object(_) => stream = opened_stream
      _ => ()
    }
  }
  guard stream >= 0 else { fail("Subgroup stream was not opened") }
  self.streams[key] = stream
  self.open_stream_ids[stream] = false
  self.opened_streams += 1
  stream
}

///|
fn InteropFixtureSender::send_stream_item(
  self : InteropFixtureSender,
  peer : LifecyclePeer,
  group_id : UInt64,
  object_id : UInt64,
  subgroup_id : UInt64,
  marker : Bool,
) -> Unit raise {
  let stream = self.open_stream(peer, group_id, subgroup_id)
  if stream < 0 {
    return
  }
  let frame = @protocol.SubgroupFrame::{
    object_id,
    status: if marker {
      EndOfGroup
    } else {
      Normal
    },
    properties: if marker {
      b""
    } else {
      self.fixture.properties()
    },
    payload: if marker {
      b""
    } else {
      self.fixture.payload(object_id)
    },
  }
  match peer.operations.send_object(StreamId(stream), frame) {
    Ok(_) => {
      let (notices, _) = take_driver_events(peer.driver)
      self.observe_publisher_notices(peer, notices)
    }
    Err(Session(SubscriptionNotAccepted)) if self.tolerate_closed =>
      self.stopped = true
    Err(error) => fail("could not send an Object: \{error.message()}")
  }
  if self.stopped {
    return
  }
  let key = "\{group_id}:\{subgroup_id}"
  if self.fixture.mode == 1 {
    self.finish_stream_key(peer, key)
  } else if object_id == self.fixture.last_object {
    if self.fixture.mode == 2 {
      self.finish_stream_key(peer, "\{group_id}:0")
      self.finish_stream_key(peer, "\{group_id}:1")
    } else {
      self.finish_stream_key(peer, key)
    }
  }
}

///|
fn InteropFixtureSender::send_datagram_item(
  self : InteropFixtureSender,
  peer : LifecyclePeer,
  group_id : UInt64,
  object_id : UInt64,
  marker : Bool,
) -> Unit raise {
  let datagram = @protocol.ObjectDatagram::{
    track_alias: self.track_alias,
    group_id,
    object_id,
    publisher_priority: Some(self.fixture.priority_for(group_id)),
    end_of_group: false,
    properties: if marker {
      b""
    } else {
      self.fixture.properties()
    },
    status: if marker {
      EndOfGroup
    } else {
      Normal
    },
    payload: if marker {
      b""
    } else {
      self.fixture.payload(object_id)
    },
  }
  match
    peer.operations.send_object_datagram(StreamId(self.sub_stream), datagram) {
    Ok(_) => {
      let (notices, _) = take_driver_events(peer.driver)
      self.observe_publisher_notices(peer, notices)
    }
    Err(Session(SubscriptionNotAccepted)) if self.tolerate_closed =>
      self.stopped = true
    Err(error) => fail("could not send an Object Datagram: \{error.message()}")
  }
}

///|
fn InteropFixtureSender::send_fragmented(
  self : InteropFixtureSender,
  peer : LifecyclePeer,
) -> Unit raise {
  let (writer, open_notices, opened) = match
    peer.operations.open_object_group(
      StreamId(self.sub_stream),
      self.fixture.first_group,
      end_of_group=false,
      has_properties=false,
    ) {
    Ok(writer) => {
      let (notices, opened) = take_driver_events(peer.driver)
      (writer, notices, opened)
    }
    Err(Session(SubscriptionNotAccepted)) if self.tolerate_closed => {
      self.stopped = true
      return
    }
    Err(error) =>
      fail("could not open the fragmented Object stream: \{error.message()}")
  }
  self.observe_publisher_notices(peer, open_notices)
  if self.stopped {
    return
  }
  let mut stream : Int64 = -1
  for (purpose, opened_stream) in opened {
    match purpose {
      Object(_) => stream = opened_stream
      _ => ()
    }
  }
  guard stream >= 0 else { fail("fragmented Object stream was not opened") }
  self.open_stream_ids[stream] = false
  self.opened_streams += 1
  let payload = self.fixture.payload(self.fixture.first_object)
  let (object, begin_notices, _) = match
    writer.begin_object(payload.length().to_uint64(), properties=b"") {
    Ok(object) => {
      let (notices, opened) = take_driver_events(peer.driver)
      (object, notices, opened)
    }
    Err(error) =>
      fail("could not begin the fragmented Object: \{error.message()}")
  }
  self.observe_publisher_notices(peer, begin_notices)
  let chunk = 24
  let mut offset = 0
  while offset < payload.length() {
    let end = if offset + chunk < payload.length() {
      offset + chunk
    } else {
      payload.length()
    }
    let (write_notices, _) = match
      object.write(payload[offset:end].to_owned()) {
      Ok(_) => take_driver_events(peer.driver)
      Err(error) =>
        fail("could not write the fragmented Object: \{error.message()}")
    }
    self.observe_publisher_notices(peer, write_notices)
    offset = end
  }
  let (finish_notices, _) = match object.finish() {
    Ok(_) => take_driver_events(peer.driver)
    Err(error) =>
      fail("could not finish the fragmented Object: \{error.message()}")
  }
  self.observe_publisher_notices(peer, finish_notices)
  let (stream_notices, _) = match writer.finish() {
    Ok(_) => take_driver_events(peer.driver)
    Err(error) =>
      fail("could not finish the fragmented Object stream: \{error.message()}")
  }
  self.observe_publisher_notices(peer, stream_notices)
  self.fragmented_sent = true
  self.finished_generation = true
  self.done_ready_at = @env.now()
}

///|
fn InteropFixtureSender::observe_publisher_notices(
  self : InteropFixtureSender,
  peer : LifecyclePeer,
  notices : Array[@session.SessionNotice],
) -> Unit raise {
  for notice in notices {
    match notice {
      Publish(LocalPublishAcceptedNotice(id, _, _)) if id.to_uint64() ==
        self.publish_request => {
        self.publish_accepted = true
        if !self.started {
          self.start(self.publish_stream)
        }
      }
      Publish(LocalPublishRejectedNotice(_, error)) =>
        fail("PUBLISH rejected: \{error.to_repr()}")
      Subscribe(PeerSubscriptionRequestedNotice(request, subscribed_track, _)) => {
        guard subscribed_track == self.track else {
          fail(
            "upstream SUBSCRIBE used an unexpected track \{subscribed_track.to_display_string()}",
          )
        }
        let (more, _) = match peer.operations.accept_subscription(request) {
          Ok(_) => take_driver_events(peer.driver)
          Err(Session(SubscriptionNotAccepted)) if self.tolerate_closed => {
            self.stopped = true
            ([], [])
          }
          Err(error) =>
            fail("could not accept the upstream SUBSCRIBE: \{error.message()}")
        }
        if !self.stopped {
          self.start(request.stream().to_int64())
          self.observe_publisher_notices(peer, more)
        }
      }
      Subscribe(
        PeerSubscriptionUpdateRequestedNotice(update, _, effective_parameters),
      ) => {
        let forwarding = @protocol.forward_requested(effective_parameters)
        self.forward_state_known = true
        self.forward_enabled = forwarding
        if forwarding && self.started {
          self.next_send_at = @env.now()
        }
        let response = @protocol.RequestOkMessage::{
          parameters: [],
          properties: b"",
        }
        let (more, _) = match
          peer.operations.accept_subscription_update(update, response) {
          Ok(_) => take_driver_events(peer.driver)
          Err(error) =>
            fail("could not accept the subscription update: \{error.message()}")
        }
        self.observe_publisher_notices(peer, more)
      }
      Stream(ObjectStreamSendFinishedNotice(stream)) => {
        let id = stream.to_int64()
        match self.open_stream_ids.get(id) {
          Some(false) => {
            self.open_stream_ids[id] = true
            self.finished_streams += 1
          }
          _ => ()
        }
      }
      Publish(PublishDoneNotice(_, done)) => {
        guard done.code == 2UL else {
          fail(
            "publisher PUBLISH_DONE used code \{done.code}; expected TRACK_ENDED (2)",
          )
        }
        self.done_observed = true
      }
      Subscribe(PeerSubscriptionEndedNotice(_, _)) => self.stopped = true
      Datagram(DatagramLocalWriteFailedNotice(DatagramToken(_), failure)) =>
        fail("Object Datagram send failed: \{failure.to_repr()}")
      Lifecycle(SessionEndedNotice(end)) =>
        if !self.stopped && !self.done_sent {
          fail("publisher session ended: \{end.to_repr()}")
        }
      _ => ()
    }
  }
}

///|
fn InteropFixtureSender::step(
  self : InteropFixtureSender,
  peer : LifecyclePeer,
) -> Unit raise {
  if !self.active ||
    self.stopped ||
    self.done_sent ||
    !self.started ||
    !self.publish_accepted {
    return
  }
  if !self.effective_forward() && !self.finished_generation {
    return
  }
  if !self.finished_generation && self.forward_zero {
    self.finished_generation = true
    self.done_ready_at = @env.now() + 20UL
  }
  if !self.finished_generation &&
    self.effective_forward() &&
    @env.now() >= self.next_send_at {
    if self.fixture.mode == 4 {
      if !self.fragmented_sent {
        self.send_fragmented(peer)
      }
    } else {
      let group_id = self.next_group
      let object_id = self.next_object
      let marker = self.fixture.is_marker(object_id)
      if self.fixture.mode == 3 {
        self.send_datagram_item(peer, group_id, object_id, marker)
      } else {
        let subgroup_id = match self.fixture.mode {
          1 => object_id
          2 => object_id % 2UL
          _ => 0UL
        }
        self.send_stream_item(peer, group_id, object_id, subgroup_id, marker)
      }
      if !self.stopped {
        if object_id == self.fixture.last_object {
          if group_id == self.fixture.last_group {
            self.finished_generation = true
            self.done_ready_at = @env.now()
          } else {
            self.next_group = group_id + self.fixture.group_step
            self.next_object = self.fixture.first_object
          }
        } else {
          self.next_object = object_id + self.fixture.object_step
        }
        self.next_send_at = @env.now() + self.fixture.pace_ms
      }
    }
  }
  if self.finished_generation &&
    !self.done_sent &&
    !self.stopped &&
    self.done_allowed &&
    self.finished_streams == self.opened_streams &&
    (self.fixture.mode != 3 || @env.now() >= self.done_ready_at) &&
    @env.now() >= self.done_ready_at {
    match peer.operations.publish_done(StreamId(self.sub_stream), 2UL, b"") {
      Ok(_) => {
        let (notices, _) = take_driver_events(peer.driver)
        self.observe_publisher_notices(peer, notices)
        self.done_sent = true
      }
      Err(Session(SubscriptionNotAccepted)) if self.tolerate_closed =>
        self.stopped = true
      Err(Session(RequestUpdatePending)) => ()
      Err(error) => fail("could not send PUBLISH_DONE: \{error.message()}")
    }
  }
}
