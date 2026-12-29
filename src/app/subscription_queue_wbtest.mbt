///|
priv struct QueueHarness {
  transport : @test_support.ScriptedTransport
  driver : @driver.SessionDriver[@test_support.ScriptedTransport]
}

///|
fn queue_track(name : Bytes) -> @protocol.TrackName {
  { namespace_fields: [b"demo"], name, }
}

///|
fn ready_harness(
  config~ : @driver.SessionDriverConfig = @driver.SessionDriverConfig::default(),
) -> QueueHarness raise {
  let transport = @test_support.ScriptedTransport::new()
  let session = @test_support.client_session()
  session.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  let driver = @test_support.session_driver(transport, session, config~)
  let ops = driver.operations()
  assert_eq(ops.start(), Ok(()))
  ignore(transport.take_calls())
  assert_true(transport.complete_open(Opened(StreamId(10L))))
  ignore(transport.take_calls())
  assert_true(transport.complete_send(StreamId(10L), Written))
  ignore(driver.take_notices())
  ignore(driver.receive(InboundStreamStarted(StreamId(11L), Unidirectional)))
  ignore(
    driver.receive(
      StreamData(
        StreamId(11L),
        @protocol.encode_setup({ options: [], }).unwrap(),
      ),
    ),
  )
  ignore(driver.take_notices())
  { transport, driver, }
}

///|
fn forward_notices(
  queue : SubscriptionQueue,
  driver : @driver.SessionDriver[@test_support.ScriptedTransport],
) -> Unit {
  while true {
    let notices = driver.take_notices()
    if notices.is_empty() {
      break
    }
    for notice in notices {
      queue.on_notice(notice)
    }
  }
}

///|
fn sent_frames(
  calls : Array[@test_support.TransportCall],
) -> Array[(@session.StreamId, Bytes)] {
  let frames : Array[(@session.StreamId, Bytes)] = []
  for call in calls {
    match call {
      Send(stream, bytes, _) => frames.push((stream, bytes))
      _ => ()
    }
  }
  frames
}

///|
fn relative_fill_parameter(
  relative_start : UInt64,
) -> @protocol.MessageParameter {
  FillParameters([LocationFilter(RelativeStart(relative_start))])
}

///|
fn subscribe_accepted(
  harness : QueueHarness,
  queue : SubscriptionQueue,
  track : @protocol.TrackName,
) -> @session.RequestId raise {
  queue.subscribe(track)
  let request_id = match queue.poll(harness.driver.operations(), 0UL) {
    [SubscribeSent(_, request_id)] => request_id
    _ => fail("expected one SubscribeSent event")
  }
  ignore(harness.transport.take_calls())
  assert_true(harness.transport.complete_open(Opened(StreamId(20L))))
  ignore(harness.transport.take_calls())
  assert_true(harness.transport.complete_send(StreamId(20L), Written))
  ignore(harness.transport.take_calls())
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(20L),
        @protocol.encode_subscribe_ok({
          track_alias: 1UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
  )
  forward_notices(queue, harness.driver)
  request_id
}

///|
test "subscribe merges per track and is issued on poll" {
  let harness = ready_harness()
  let queue = SubscriptionQueue::new()
  let track = queue_track(b"video")
  queue.subscribe(track, parameters=[@protocol.forward_parameter(false)])
  queue.subscribe(track, parameters=[@protocol.forward_parameter(true)])
  assert_eq(queue.pending_count(), 1)
  assert_eq(queue.next_deadline_ms(), Some(0UL))
  let ops = harness.driver.operations()
  assert_eq(queue.poll(ops, 0UL), [SubscribeSent(track, RequestId(0UL))])
  assert_eq(queue.pending_count(), 0)
  assert_eq(queue.next_deadline_ms(), None)
  ignore(harness.transport.take_calls())
  assert_true(harness.transport.complete_open(Opened(StreamId(20L))))
  assert_eq(sent_frames(harness.transport.take_calls()), [
    (
      StreamId(20L),
      @protocol.encode_subscribe({
        request_id: 0UL,
        track,
        parameters: [@protocol.forward_parameter(true)],
      }).unwrap(),
    ),
  ])
}

///|
test "backpressure defers issuance until retry interval and pressure clear" {
  let harness = ready_harness(config={
    ..@driver.SessionDriverConfig::default(),
    max_pending_notices: 1,
  })
  let queue = SubscriptionQueue::new()
  let track = queue_track(b"video")
  ignore(
    harness.driver.receive(DatagramSendFailed(DatagramToken(1UL), Unavailable)),
  )
  assert_eq(
    harness.driver.receive(DatagramSendFailed(DatagramToken(2UL), Unavailable)),
    Backpressure,
  )
  let ops = harness.driver.operations()
  assert_true(ops.backpressured())
  queue.subscribe(track)
  assert_eq(queue.poll(ops, 1000UL), [])
  assert_eq(queue.pending_count(), 1)
  assert_eq(queue.next_deadline_ms(), Some(1100UL))
  ignore(harness.transport.take_calls())
  forward_notices(queue, harness.driver)
  assert_false(ops.backpressured())
  assert_eq(queue.poll(ops, 1099UL), [])
  assert_eq(queue.next_deadline_ms(), Some(1100UL))
  assert_eq(queue.poll(ops, 1100UL), [SubscribeSent(track, RequestId(0UL))])
  assert_eq(queue.pending_count(), 0)
  assert_eq(queue.next_deadline_ms(), None)
}

///|
test "update waits for its notice and then sends merged latest parameters" {
  let harness = ready_harness()
  let queue = SubscriptionQueue::new()
  let track = queue_track(b"video")
  let request_id = subscribe_accepted(harness, queue, track)
  let ops = harness.driver.operations()
  queue.update(request_id, [@protocol.forward_parameter(false)])
  assert_eq(queue.poll(ops, 0UL), [UpdateSent(request_id, RequestId(2UL))])
  assert_eq(sent_frames(harness.transport.take_calls()), [
    (
      StreamId(20L),
      @protocol.encode_request_update(
        { request_id: 2UL, parameters: [@protocol.forward_parameter(false)], },
        RequestStream,
      ).unwrap(),
    ),
  ])
  queue.update(request_id, [@protocol.forward_parameter(true)])
  assert_eq(queue.pending_count(), 1)
  assert_eq(queue.next_deadline_ms(), None)
  assert_eq(queue.poll(ops, 10UL), [])
  assert_true(harness.transport.take_calls().is_empty())
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(20L),
        @protocol.encode_request_ok(
          { parameters: [], properties: b"", },
          RequestUpdate,
        ).unwrap(),
      ),
    ),
  )
  forward_notices(queue, harness.driver)
  assert_eq(queue.poll(ops, 10UL), [UpdateSent(request_id, RequestId(4UL))])
  assert_eq(sent_frames(harness.transport.take_calls()), [
    (
      StreamId(20L),
      @protocol.encode_request_update(
        { request_id: 4UL, parameters: [@protocol.forward_parameter(true)], },
        RequestStream,
      ).unwrap(),
    ),
  ])
}

///|
test "accepted update consumes its parameters until a new update is queued" {
  let harness = ready_harness()
  let queue = SubscriptionQueue::new()
  let track = queue_track(b"video")
  let request_id = subscribe_accepted(harness, queue, track)
  let ops = harness.driver.operations()
  queue.update(request_id, [@protocol.forward_parameter(true)])
  assert_eq(queue.poll(ops, 0UL), [UpdateSent(request_id, RequestId(2UL))])
  ignore(harness.transport.take_calls())
  assert_eq(queue.pending_count(), 0)
  assert_eq(queue.next_deadline_ms(), None)
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(20L),
        @protocol.encode_request_ok(
          { parameters: [], properties: b"", },
          RequestUpdate,
        ).unwrap(),
      ),
    ),
  )
  forward_notices(queue, harness.driver)
  assert_eq(queue.pending_count(), 0)
  assert_eq(queue.next_deadline_ms(), None)
  assert_eq(queue.poll(ops, 10UL), [])
  assert_true(harness.transport.take_calls().is_empty())
  queue.update(request_id, [@protocol.forward_parameter(false)])
  assert_eq(queue.pending_count(), 1)
  assert_eq(queue.next_deadline_ms(), Some(0UL))
  assert_eq(queue.poll(ops, 10UL), [UpdateSent(request_id, RequestId(4UL))])
  assert_eq(sent_frames(harness.transport.take_calls()), [
    (
      StreamId(20L),
      @protocol.encode_request_update(
        { request_id: 4UL, parameters: [@protocol.forward_parameter(false)], },
        RequestStream,
      ).unwrap(),
    ),
  ])
}

///|
test "RequestUpdatePending keeps the merged update and retries after the interval" {
  let harness = ready_harness()
  let queue = SubscriptionQueue::new()
  let track = queue_track(b"video")
  let request_id = subscribe_accepted(harness, queue, track)
  let ops = harness.driver.operations()
  assert_eq(
    ops.update_subscription(request_id, [@protocol.forward_parameter(false)]),
    Ok(RequestId(2UL)),
  )
  ignore(harness.transport.take_calls())
  queue.update(request_id, [@protocol.forward_parameter(true)])
  assert_eq(queue.poll(ops, 100UL), [])
  assert_eq(queue.pending_count(), 1)
  assert_eq(queue.next_deadline_ms(), Some(200UL))
  assert_eq(queue.poll(ops, 150UL), [])
  assert_eq(queue.poll(ops, 200UL), [])
  assert_eq(queue.next_deadline_ms(), Some(300UL))
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(20L),
        @protocol.encode_request_ok(
          { parameters: [], properties: b"", },
          RequestUpdate,
        ).unwrap(),
      ),
    ),
  )
  forward_notices(queue, harness.driver)
  assert_eq(queue.poll(ops, 300UL), [UpdateSent(request_id, RequestId(4UL))])
  assert_eq(sent_frames(harness.transport.take_calls()), [
    (
      StreamId(20L),
      @protocol.encode_request_update(
        { request_id: 4UL, parameters: [@protocol.forward_parameter(true)], },
        RequestStream,
      ).unwrap(),
    ),
  ])
}

///|
test "GOAWAY stops issuance and clears the next deadline" {
  let harness = ready_harness()
  let queue = SubscriptionQueue::new()
  let track = queue_track(b"video")
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(11L),
        @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap(),
      ),
    ),
  )
  forward_notices(queue, harness.driver)
  queue.subscribe(track)
  ignore(harness.transport.take_calls())
  let ops = harness.driver.operations()
  assert_true(ops.goaway_received())
  assert_eq(queue.poll(ops, 0UL), [])
  assert_eq(queue.pending_count(), 1)
  assert_eq(queue.next_deadline_ms(), None)
  assert_true(harness.transport.take_calls().is_empty())
}

///|
test "LocalSubscriptionEndedNotice drops a queued update" {
  let harness = ready_harness()
  let queue = SubscriptionQueue::new()
  let track = queue_track(b"video")
  let request_id = subscribe_accepted(harness, queue, track)
  let ops = harness.driver.operations()
  ignore(
    ops.update_subscription(request_id, [@protocol.forward_parameter(false)]),
  )
  ignore(harness.transport.take_calls())
  queue.update(request_id, [@protocol.forward_parameter(true)])
  assert_eq(queue.poll(ops, 100UL), [])
  assert_eq(queue.pending_count(), 1)
  assert_eq(ops.cancel_request(request_id), Ok(()))
  ignore(harness.transport.take_calls())
  forward_notices(queue, harness.driver)
  assert_eq(queue.pending_count(), 0)
  assert_eq(queue.next_deadline_ms(), None)
  assert_eq(queue.poll(ops, 1000UL), [])
  assert_true(harness.transport.take_calls().is_empty())
}

///|
test "latest helpers send RelativeStart fill parameters" {
  let harness = ready_harness()
  let queue = SubscriptionQueue::new()
  let track = queue_track(b"latest")
  let caller_fill : @protocol.MessageParameter = FillParameters([
    LocationFilter(AbsoluteStart(0UL, 0UL)),
  ])
  queue.subscribe_latest(track, 3UL, parameters=[
    caller_fill,
    @protocol.forward_parameter(true),
  ])
  let ops = harness.driver.operations()
  assert_eq(queue.poll(ops, 0UL), [SubscribeSent(track, RequestId(0UL))])
  ignore(harness.transport.take_calls())
  assert_true(harness.transport.complete_open(Opened(StreamId(20L))))
  assert_eq(sent_frames(harness.transport.take_calls()), [
    (
      StreamId(20L),
      @protocol.encode_subscribe({
        request_id: 0UL,
        track,
        parameters: [
          @protocol.forward_parameter(true),
          relative_fill_parameter(4UL),
        ],
      }).unwrap(),
    ),
  ])
  ignore(harness.transport.take_calls())
  assert_true(harness.transport.complete_send(StreamId(20L), Written))
  ignore(harness.transport.take_calls())
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(20L),
        @protocol.encode_subscribe_ok({
          track_alias: 1UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
  )
  forward_notices(queue, harness.driver)
  queue.update_latest(RequestId(0UL), 1UL, parameters=[caller_fill])
  assert_eq(queue.poll(ops, 10UL), [UpdateSent(RequestId(0UL), RequestId(2UL))])
  assert_eq(sent_frames(harness.transport.take_calls()), [
    (
      StreamId(20L),
      @protocol.encode_request_update(
        { request_id: 2UL, parameters: [relative_fill_parameter(2UL)], },
        RequestStream,
      ).unwrap(),
    ),
  ])
}

///|
test "clear drops entries and resets pending count and stopped state" {
  let queue = SubscriptionQueue::new()
  let video = queue_track(b"video")
  let audio = queue_track(b"audio")
  queue.subscribe(video)
  queue.subscribe(audio)
  queue.subscribe(video, parameters=[@protocol.forward_parameter(true)])
  queue.update(RequestId(0UL), [@protocol.forward_parameter(true)])
  queue.update(RequestId(2UL), [@protocol.forward_parameter(false)])
  queue.update(RequestId(0UL), [@protocol.forward_parameter(false)])
  assert_eq(queue.pending_count(), 4)
  assert_eq(queue.next_deadline_ms(), Some(0UL))
  queue.cancel_subscribe(audio)
  assert_eq(queue.pending_count(), 3)
  queue.cancel_update(RequestId(2UL))
  assert_eq(queue.pending_count(), 2)
  queue.on_notice(Control(ControlGoAwayReceivedNotice(b"", 0UL)))
  assert_eq(queue.next_deadline_ms(), None)
  queue.clear()
  assert_eq(queue.pending_count(), 0)
  assert_eq(queue.next_deadline_ms(), None)
  queue.subscribe(video)
  assert_eq(queue.pending_count(), 1)
  assert_eq(queue.next_deadline_ms(), Some(0UL))
}

///|
test "local subscribe rejection drops queued updates" {
  let queue = SubscriptionQueue::new()
  queue.update(RequestId(0UL), [@protocol.forward_parameter(true)])
  assert_eq(queue.pending_count(), 1)
  let error = @protocol.RequestErrorMessage::{
    code: 0UL,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  queue.on_notice(
    Subscribe(LocalSubscribeRejectedNotice(RequestId(0UL), error)),
  )
  assert_eq(queue.pending_count(), 0)
  assert_eq(queue.next_deadline_ms(), None)
}

///|
test "failed requests emit events and are dropped" {
  let harness = ready_harness()
  let queue = SubscriptionQueue::new()
  let ops = harness.driver.operations()
  let invalid : @protocol.MessageParameter = SubgroupFilter({
    set_id: None,
    property_type: None,
    ranges: [{ start: 5UL, end: Some(2UL), }],
  })
  let track = queue_track(b"bad")
  queue.subscribe(track, parameters=[invalid])
  assert_eq(queue.poll(ops, 0UL), [
    SubscribeFailed(track, Session(InvalidFilter)),
  ])
  assert_eq(queue.pending_count(), 0)
  queue.update(RequestId(99UL), [@protocol.forward_parameter(true)])
  assert_eq(queue.poll(ops, 0UL), [
    UpdateFailed(RequestId(99UL), Session(UnknownRequest)),
  ])
  assert_eq(queue.pending_count(), 0)
}

///|
test "update is deferred until the subscription is accepted" {
  let harness = ready_harness()
  let queue = SubscriptionQueue::new()
  let track = queue_track(b"video")
  queue.subscribe(track)
  let ops = harness.driver.operations()
  assert_eq(queue.poll(ops, 0UL), [SubscribeSent(track, RequestId(0UL))])
  ignore(harness.transport.take_calls())
  queue.update(RequestId(0UL), [@protocol.forward_parameter(true)])
  assert_eq(queue.poll(ops, 10UL), [])
  assert_eq(queue.pending_count(), 1)
  assert_eq(queue.next_deadline_ms(), Some(110UL))
  assert_true(harness.transport.take_calls().is_empty())
  assert_true(harness.transport.complete_open(Opened(StreamId(20L))))
  assert_eq(sent_frames(harness.transport.take_calls()).length(), 1)
  assert_true(harness.transport.complete_send(StreamId(20L), Written))
  ignore(harness.transport.take_calls())
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(20L),
        @protocol.encode_subscribe_ok({
          track_alias: 1UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
  )
  forward_notices(queue, harness.driver)
  assert_eq(queue.next_deadline_ms(), Some(0UL))
  assert_eq(queue.poll(ops, 110UL), [UpdateSent(RequestId(0UL), RequestId(2UL))])
  assert_eq(sent_frames(harness.transport.take_calls()), [
    (
      StreamId(20L),
      @protocol.encode_request_update(
        { request_id: 2UL, parameters: [@protocol.forward_parameter(true)], },
        RequestStream,
      ).unwrap(),
    ),
  ])
}

///|
test "stale update notices do not release a newer in-flight update" {
  let harness = ready_harness()
  let queue = SubscriptionQueue::new()
  let track = queue_track(b"video")
  let request_id = subscribe_accepted(harness, queue, track)
  let ops = harness.driver.operations()
  queue.update(request_id, [@protocol.forward_parameter(false)])
  assert_eq(queue.poll(ops, 0UL), [UpdateSent(request_id, RequestId(2UL))])
  ignore(harness.transport.take_calls())
  queue.update(request_id, [@protocol.forward_parameter(true)])
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(20L),
        @protocol.encode_request_ok(
          { parameters: [], properties: b"", },
          RequestUpdate,
        ).unwrap(),
      ),
    ),
  )
  forward_notices(queue, harness.driver)
  assert_eq(queue.poll(ops, 10UL), [UpdateSent(request_id, RequestId(4UL))])
  ignore(harness.transport.take_calls())
  queue.on_notice(
    Subscribe(
      LocalSubscriptionUpdateAcceptedNotice(request_id, RequestId(2UL), {
        parameters: [],
        properties: b"",
      }),
    ),
  )
  queue.on_notice(
    Subscribe(
      LocalSubscriptionUpdateRejectedNotice(request_id, RequestId(2UL), {
        code: 1UL,
        retry_interval: 0UL,
        reason: b"stale",
        redirect: b"",
      }),
    ),
  )
  assert_eq(queue.pending_count(), 0)
  assert_eq(queue.next_deadline_ms(), None)
  assert_eq(queue.poll(ops, 20UL), [])
  assert_true(harness.transport.take_calls().is_empty())
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(20L),
        @protocol.encode_request_ok(
          { parameters: [], properties: b"", },
          RequestUpdate,
        ).unwrap(),
      ),
    ),
  )
  forward_notices(queue, harness.driver)
  assert_eq(queue.pending_count(), 0)
  assert_eq(queue.next_deadline_ms(), None)
  assert_eq(queue.poll(ops, 30UL), [])
  assert_true(harness.transport.take_calls().is_empty())
}

///|
test "rejected update is not resent" {
  let harness = ready_harness()
  let queue = SubscriptionQueue::new()
  let track = queue_track(b"video")
  let request_id = subscribe_accepted(harness, queue, track)
  let ops = harness.driver.operations()
  queue.update(request_id, [@protocol.forward_parameter(true)])
  assert_eq(queue.poll(ops, 0UL), [UpdateSent(request_id, RequestId(2UL))])
  ignore(harness.transport.take_calls())
  let error = @protocol.RequestErrorMessage::{
    code: 1UL,
    retry_interval: 0UL,
    reason: b"unsupported",
    redirect: b"",
  }
  let done = @protocol.PublishDoneMessage::{
    code: 8UL,
    stream_count: 0UL,
    reason: b"",
  }
  let wire = @protocol.encode_request_error(error).unwrap() +
    @protocol.encode_publish_done(done).unwrap()
  ignore(harness.driver.receive(StreamData(StreamId(20L), wire)))
  ignore(harness.transport.take_calls())
  forward_notices(queue, harness.driver)
  assert_eq(queue.pending_count(), 0)
  assert_eq(queue.next_deadline_ms(), None)
  assert_eq(queue.poll(ops, 10UL), [])
  assert_true(harness.transport.take_calls().is_empty())
}

///|
test "SessionEndedNotice stops issuance" {
  let harness = ready_harness()
  let queue = SubscriptionQueue::new()
  let track = queue_track(b"video")
  queue.subscribe(track)
  assert_eq(queue.next_deadline_ms(), Some(0UL))
  queue.on_notice(Lifecycle(SessionEndedNotice(Peer(0UL))))
  assert_eq(queue.pending_count(), 1)
  assert_eq(queue.next_deadline_ms(), None)
  ignore(harness.transport.take_calls())
  assert_eq(queue.poll(harness.driver.operations(), 0UL), [])
  assert_true(harness.transport.take_calls().is_empty())
}

///|
test "zero retry interval retries on the next poll" {
  let harness = ready_harness()
  let queue = SubscriptionQueue::new(config={ retry_interval_ms: 0UL, })
  let track = queue_track(b"video")
  let request_id = subscribe_accepted(harness, queue, track)
  let ops = harness.driver.operations()
  assert_eq(
    ops.update_subscription(request_id, [@protocol.forward_parameter(false)]),
    Ok(RequestId(2UL)),
  )
  ignore(harness.transport.take_calls())
  queue.update(request_id, [@protocol.forward_parameter(true)])
  assert_eq(queue.poll(ops, 100UL), [])
  assert_eq(queue.pending_count(), 1)
  assert_eq(queue.next_deadline_ms(), Some(100UL))
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(20L),
        @protocol.encode_request_ok(
          { parameters: [], properties: b"", },
          RequestUpdate,
        ).unwrap(),
      ),
    ),
  )
  assert_eq(queue.poll(ops, 100UL), [UpdateSent(request_id, RequestId(4UL))])
  assert_eq(sent_frames(harness.transport.take_calls()), [
    (
      StreamId(20L),
      @protocol.encode_request_update(
        { request_id: 4UL, parameters: [@protocol.forward_parameter(true)], },
        RequestStream,
      ).unwrap(),
    ),
  ])
  forward_notices(queue, harness.driver)
  assert_eq(queue.pending_count(), 0)
  assert_eq(queue.next_deadline_ms(), None)
  assert_eq(queue.poll(ops, 110UL), [])
  assert_true(harness.transport.take_calls().is_empty())
}

///|
test "poll detects GOAWAY without on_notice" {
  let harness = ready_harness()
  let queue = SubscriptionQueue::new()
  let track = queue_track(b"video")
  queue.subscribe(track)
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(11L),
        @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap(),
      ),
    ),
  )
  ignore(harness.transport.take_calls())
  let ops = harness.driver.operations()
  assert_eq(queue.poll(ops, 0UL), [])
  assert_eq(queue.pending_count(), 1)
  assert_eq(queue.next_deadline_ms(), None)
  assert_true(harness.transport.take_calls().is_empty())
  assert_eq(queue.poll(ops, 100UL), [])
  assert_eq(queue.next_deadline_ms(), None)
}

///|
test "update after local subscribe rejection fails without deferring" {
  let harness = ready_harness()
  let queue = SubscriptionQueue::new()
  let track = queue_track(b"video")
  queue.subscribe(track)
  let ops = harness.driver.operations()
  assert_eq(queue.poll(ops, 0UL), [SubscribeSent(track, RequestId(0UL))])
  ignore(harness.transport.take_calls())
  assert_true(harness.transport.complete_open(Opened(StreamId(20L))))
  ignore(harness.transport.take_calls())
  assert_true(harness.transport.complete_send(StreamId(20L), Written))
  ignore(harness.transport.take_calls())
  let error = @protocol.RequestErrorMessage::{
    code: 1UL,
    retry_interval: 0UL,
    reason: b"rejected",
    redirect: b"",
  }
  ignore(
    harness.driver.receive(
      StreamData(StreamId(20L), @protocol.encode_request_error(error).unwrap()),
    ),
  )
  ignore(harness.transport.take_calls())
  forward_notices(queue, harness.driver)
  queue.update(RequestId(0UL), [@protocol.forward_parameter(true)])
  assert_eq(queue.pending_count(), 1)
  assert_eq(queue.poll(ops, 10UL), [
    UpdateFailed(RequestId(0UL), Session(SubscriptionNotAccepted)),
  ])
  assert_eq(queue.pending_count(), 0)
  assert_eq(queue.next_deadline_ms(), None)
  assert_true(harness.transport.take_calls().is_empty())
}

///|
test "update after local subscription ended fails without deferring" {
  let harness = ready_harness()
  let queue = SubscriptionQueue::new()
  let track = queue_track(b"video")
  let request_id = subscribe_accepted(harness, queue, track)
  let ops = harness.driver.operations()
  assert_eq(ops.cancel_request(request_id), Ok(()))
  ignore(harness.transport.take_calls())
  forward_notices(queue, harness.driver)
  queue.update(request_id, [@protocol.forward_parameter(true)])
  assert_eq(queue.pending_count(), 1)
  assert_eq(queue.poll(ops, 10UL), [
    UpdateFailed(request_id, Session(SubscriptionNotAccepted)),
  ])
  assert_eq(queue.pending_count(), 0)
  assert_eq(queue.next_deadline_ms(), None)
  assert_true(harness.transport.take_calls().is_empty())
}
