///|
fn bench_driver_timed_publisher() -> @session.Session {
  let session = driver_timed_publisher()
  ignore(session.receive(Clock(100UL)))
  let header = @protocol.SubgroupHeader::{
    track_alias: 1UL,
    group_id: 0UL,
    subgroup_id_mode: Zero,
    publisher_priority: None,
    end_of_group: true,
    first_object: true,
    has_properties: false,
  }
  let token = match
    session.open_object_stream(StreamId(40), header).unwrap() {
    [OpenStream(Unidirectional, Object(token))] => token
    _ => abort("expected object stream open")
  }
  ignore(
    session.receive(StreamOpened(Object(token), StreamId(50))).unwrap(),
  )
  ignore(session.take_notices())
  session
}

///|
fn bench_driver_frame(object_id : UInt64, payload : Bytes) -> @protocol.SubgroupFrame {
  { object_id, status: Normal, properties: b"", payload }
}

///|
fn bench_pending_driver() -> SessionDriver[FakeTransport] {
  let session = bench_driver_timed_publisher()
  let payload = Bytes::make(1024, 0x64)
  let actions : Array[@session.SessionAction] = []
  for i in 0..<512 {
    let frame = bench_driver_frame(i.to_uint64(), payload)
    for action in session.send_object(StreamId(50), frame).unwrap() {
      actions.push(action)
    }
  }
  let transport = FakeTransport::new()
  transport.send_acceptance = Retry
  let driver = SessionDriver::new(
    transport,
    session,
    SessionDriverConfig::default(),
  )
  driver.set_clock(fn() { 100UL })
  match driver.dispatch(actions) {
    Accepted => ()
    _ => abort("expected pending actions to be admitted")
  }
  driver
}

///|
test "bench driver next_deadline_ms with 512 pending" (b : @bench.T) {
  let driver = bench_pending_driver()
  b.bench(fn() {
    let deadline = driver.next_deadline_ms()
    b.keep(deadline.unwrap_or(0UL).to_int())
  })
}

///|
test "bench driver pump blocked pending 512" (b : @bench.T) {
  let driver = bench_pending_driver()
  b.bench(fn() {
    driver.pump()
    b.keep(driver.pending_action_count())
  })
}

///|
test "bench driver operations send_object 1KiB" (b : @bench.T) {
  let session = bench_driver_timed_publisher()
  let transport = FakeTransport::new()
  transport.sync_sends = true
  let driver = SessionDriver::new(
    transport,
    session,
    SessionDriverConfig::default(),
  )
  driver.set_clock(fn() { 100UL })
  let ops = driver.operations()
  let payload = Bytes::make(1024, 0x65)
  let next_object_id = Ref(0UL)
  b.bench(fn() {
    for _ in 0..<256 {
      let object_id = next_object_id.val
      next_object_id.val = object_id + 1UL
      let frame = bench_driver_frame(object_id, payload)
      match ops.send_object(StreamId(50), frame) {
        Ok(_) => b.keep(1)
        Err(_) => b.keep(0)
      }
    }
  })
}
