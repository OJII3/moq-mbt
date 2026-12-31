///|
priv struct NullTransport {
  mut closed : Bool
}

///|
fn NullTransport::is_closed(self : NullTransport) -> Bool {
  self.closed
}

///|
impl @driver.SessionTransport for NullTransport with fn open_stream(
  self,
  _direction,
  _purpose,
  _on_done,
) {
  ignore(self)
  Accepted
}

///|
impl @driver.SessionTransport for NullTransport with fn send(
  self,
  _stream,
  _bytes,
  _fin,
  _on_done,
) {
  ignore(self)
  Accepted
}

///|
impl @driver.SessionTransport for NullTransport with fn send_datagram(
  self,
  _bytes,
  _on_done,
) {
  ignore(self)
  Accepted
}

///|
impl @driver.SessionTransport for NullTransport with fn abort_send(
  self,
  _stream,
  _code,
) -> Unit {
  ignore(self)
}

///|
impl @driver.SessionTransport for NullTransport with fn stop_receiving(
  self,
  _stream,
  _code,
) -> Unit {
  ignore(self)
}

///|
impl @driver.SessionTransport for NullTransport with fn close_connection(
  self,
  _code,
  _reason,
) -> Unit {
  self.closed = true
}

///|
fn responder_operations() -> @driver.SessionOperations raise {
  let transport = NullTransport::{ closed: false, }
  assert_false(transport.is_closed())
  let session = @session.Session::new(Client, Draft22, { options: [], }).unwrap()
  let driver = @driver.SessionDriver::new(
    transport,
    session,
    @driver.SessionDriverConfig::default(),
  )
  driver.operations()
}

///|
test "ReplayResponder ignores unrelated notices and empty polls" {
  let ops = responder_operations()
  let responder = @replay.ReplayResponder::new(@replay.TrackHistory::new())
  assert_eq(responder.pending_fetches(), 0)
  let notice : @session.SessionNotice = Control(
    ControlGoAwayReceivedNotice(b"", 0UL),
  )
  assert_false(responder.handle_notice(notice, ops))
  responder.poll(ops)
  responder.clear(ops)
  assert_eq(responder.pending_fetches(), 0)
}

///|
test "ReplayResponder rejects a FETCH for an unknown track" {
  let ops = responder_operations()
  let responder = @replay.ReplayResponder::new(@replay.TrackHistory::new())
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let notice : @session.SessionNotice = Fetch(
    PeerFetchRequestedNotice(
      @session.InboundRequest::new(RequestId(1UL), StreamId(40L)),
      track,
      Resolved({ group: 0UL, object: 0UL, }, { group: 1UL, object: 0UL, }),
      [],
    ),
  )
  assert_true(responder.handle_notice(notice, ops))
  assert_eq(responder.pending_fetches(), 0)
}
