///|
async fn wait_until(condition : () -> Bool, message : String) -> Unit {
  let mut remaining = 1000
  while !condition() && remaining > 0 {
    @js.sleep(0)
    remaining -= 1
  }
  guard condition() else { fail(message) }
}

///|
async fn yield_js_event_loop() -> Unit {
  @js.sleep(0)
}

///|
test "webtransport setup drops native PATH and AUTHORITY options" {
  let setup = @protocol.Setup::{
    options: [
      { kind: @protocol.setup_option_path, value: Data(b"/moq?interop=1"), },
      {
        kind: @protocol.setup_option_auth_token,
        value: Data(@protocol.encode_auth_token(UseValue(7, b"t"))),
      },
      {
        kind: @protocol.setup_option_max_auth_token_cache_size,
        value: Integer(100),
      },
      {
        kind: @protocol.setup_option_authority,
        value: Data(b"example.test:443"),
      },
      {
        kind: @protocol.setup_option_moqt_implementation,
        value: Data(
          @protocol.implementation_name_bytes(
            @protocol.native_probe_product_name,
          ),
        ),
      },
    ],
  }
  assert_eq(@browser_transport.setup_for_webtransport(setup), {
    options: [
      {
        kind: @protocol.setup_option_auth_token,
        value: Data(@protocol.encode_auth_token(UseValue(7, b"t"))),
      },
      {
        kind: @protocol.setup_option_max_auth_token_cache_size,
        value: Integer(100),
      },
      {
        kind: @protocol.setup_option_moqt_implementation,
        value: Data(
          @protocol.implementation_name_bytes(
            @protocol.native_probe_product_name,
          ),
        ),
      },
    ],
  })
  assert_eq(
    @browser_transport.setup_for_webtransport({ options: [], }).options.length(),
    0,
  )
}

///|
async test "WebTransport connection and session lifecycle" {
  ffi_install_fake_webtransport("moqt-22", false, false)
  let connection = match
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/live?q=1",
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  assert_eq(ffi_fake_url(), "https://example.test/live?q=1")
  assert_eq(ffi_fake_protocol(), "moqt-22")
  assert_eq(connection.offered_version(), @protocol.default_version())
  assert_eq(
    @browser_transport.moqt_protocol,
    @protocol.alpn_for(@protocol.default_version()),
  )
  assert_true(connection.ready().wait() is Ok("moqt-22"))
  assert_eq(connection.negotiated_version(), Some(Draft22))
  ffi_fake_peer_close(37, "peer done")
  match connection.closed().wait() {
    PeerClose(info) => {
      assert_eq(info.close_code, 37L)
      assert_eq(info.reason, "peer done")
    }
    LocalClose => fail("peer close was reported as local")
    Failed(error) => fail("unexpected close failure: " + error.message)
    @browser_transport.WebTransportClose::.. => fail("unexpected close outcome")
  }

  ffi_install_fake_webtransport("not-moqt-22", false, false)
  let mismatch = match
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/mismatch",
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  match mismatch.ready().wait() {
    Err(error) => assert_eq(error.name, "ProtocolError")
    Ok(_) => fail("a different subprotocol was accepted")
  }
  assert_eq(mismatch.negotiated_version(), None)
  assert_true(mismatch.was_closed_locally())
  assert_eq(ffi_fake_close_calls(), 1)
  assert_true(mismatch.close(0L, "again") is Ok(_))
  assert_eq(ffi_fake_close_calls(), 1)
  let mismatch_closed = mismatch.closed().wait()
  assert_true(mismatch_closed is LocalClose)

  ffi_install_fake_webtransport("moqt-22", false, true)
  let failed = match
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/failure",
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  match failed.ready().wait() {
    Err(error) => assert_eq(error.message, "server rejected request")
    Ok(_) => fail("a rejected ready promise was accepted")
  }

  ffi_install_fake_webtransport("moqt-22", true, false)
  let pending = match
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/path",
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  assert_true(pending.wait_ready(1).wait() is Ok(false))
  assert_true(pending.was_closed_locally())
  assert_true(pending.close(4L, "again") is Ok(_))
  assert_eq(ffi_fake_close_calls(), 1)
  ffi_fake_resolve_ready()
  match pending.ready().wait() {
    Err(error) => assert_eq(error.name, "AbortError")
    Ok(_) => fail("delayed ready succeeded after local close")
  }
  match pending.closed().wait() {
    LocalClose => ()
    PeerClose(_) => fail("local close was reported as peer close")
    Failed(error) => fail("unexpected close failure: " + error.message)
    @browser_transport.WebTransportClose::.. => fail("unexpected close outcome")
  }

  ffi_install_fake_webtransport("moqt-22", false, false)
  ffi_remove_fake_webtransport()
  assert_true(
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/unavailable",
    )
    is Err(_),
  )
  ffi_install_fake_webtransport("moqt-22", false, false)
  let https_connection = match
    @browser_transport.WebTransportConnection::connect(
      "https://example.test/path",
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  assert_true(https_connection.close(0L, "done") is Ok(_))
  assert_true(https_connection.closed().wait() is LocalClose)
  let validation = match
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/path",
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  assert_true(validation.close(-1L, "") is Err(_))
  assert_true(validation.close(0L, "界".repeat(342)) is Err(_))
  let _with_hash = match
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/local",
      certificate_hashes=[@browser_transport.bytes_to_uint8array(b"test hash")],
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  assert_eq(ffi_fake_certificate_hash_algorithm(), "sha-256")
  ffi_install_fake_webtransport("moqt-22", false, false)
  let connection = match
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/streams",
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  let stream = match connection.open_bidirectional().wait() {
    Ok(stream) => stream
    Err(error) => fail(error.message)
  }
  match connection.next_stream_event().wait() {
    LocalStreamOpened(id, Bidirectional) => assert_eq(id, stream)
    _ => fail("local stream start was not announced first")
  }
  let view = ffi_fake_offset_view("payload")
  ffi_fake_push_created_data(view)
  match connection.next_stream_event().wait() {
    StreamData(id, bytes) => {
      assert_eq(id, stream)
      ffi_fake_mutate_view(view)
      assert_eq(bytes, b"payload")
    }
    _ => fail("local stream data was not received")
  }
  assert_true(connection.write_stream(stream, b"reply").wait() is Ok(_))
  assert_eq(ffi_fake_created_write_count(), 1)
  assert_eq(ffi_fake_created_write_bytes(), "reply")
  ffi_fake_delay_stream_writes()
  let delayed_write = connection.write_stream(stream, b"blocked")
  wait_until(
    fn() { ffi_fake_pending_stream_write_count() == 1 },
    "delayed stream write did not start",
  )
  let delayed_write_settled = Ref(false)
  ignore(
    delayed_write.then(fn(_) {
      delayed_write_settled.val = true
      @js.Promise::resolve(())
    }),
  )
  yield_js_event_loop()
  assert_false(delayed_write_settled.val)
  let excess_writes : Array[
    @js.Promise[Result[Unit, @browser_transport.WebTransportFailure]],
  ] = []
  for _ in 0..<255 {
    excess_writes.push(connection.write_stream(stream, b"queued"))
  }
  match connection.write_stream(stream, b"overflow").wait() {
    Err(error) => assert_eq(error.name, "QuotaExceededError")
    Ok(_) => fail("the pending send queue exceeded its limit")
  }
  ffi_fake_resolve_pending_stream_writes()
  assert_true(delayed_write.wait() is Ok(_))
  for pending in excess_writes {
    assert_true(pending.wait() is Ok(_))
  }
  ffi_fake_delay_stream_writes()
  let full_byte_budget = connection.write_stream(
    stream,
    Bytes::make(1024 * 1024, 0),
  )
  match connection.write_stream(stream, b"x").wait() {
    Err(error) => assert_eq(error.name, "QuotaExceededError")
    Ok(_) => fail("the pending stream byte budget exceeded its limit")
  }
  wait_until(
    fn() { ffi_fake_pending_stream_write_count() == 1 },
    "full-budget stream write did not start",
  )
  ffi_fake_resolve_pending_stream_writes()
  assert_true(full_byte_budget.wait() is Ok(_))
  assert_true(connection.write_stream(stream, b"recovered").wait() is Ok(_))
  assert_true(connection.write_stream(stream, b"", fin=true).wait() is Ok(_))
  match connection.next_stream_event().wait() {
    StreamDataCommitted(id) => assert_eq(id, stream)
    _ => fail("local stream commitment was not reported")
  }
  ffi_fake_finish_created_readable()
  match connection.next_stream_event().wait() {
    StreamFinished(id) => assert_eq(id, stream)
    _ => fail("receive FIN was not reported independently")
  }

  ffi_fake_push_peer_unidirectional(
    @browser_transport.bytes_to_uint8array(b"peer"),
  )
  let peer_stream = match connection.next_stream_event().wait() {
    StreamStarted(id, Unidirectional) => id
    _ => fail("peer unidirectional stream start was not reported")
  }
  match connection.next_stream_event().wait() {
    StreamData(id, bytes) => {
      assert_eq(id, peer_stream)
      assert_eq(bytes, b"peer")
    }
    _ => fail("peer stream data was not received")
  }
  match connection.next_stream_event().wait() {
    StreamFinished(id) => assert_eq(id, peer_stream)
    _ => fail("peer unidirectional FIN was not reported")
  }

  let uni_stream = match connection.open_unidirectional().wait() {
    Ok(stream) => stream
    Err(error) => fail(error.message)
  }
  match connection.next_stream_event().wait() {
    LocalStreamOpened(id, Unidirectional) => assert_eq(id, uni_stream)
    _ => fail("local unidirectional stream start was not reported")
  }
  assert_true(
    connection.write_stream(uni_stream, b"uni", fin=true).wait() is Ok(_),
  )
  match connection.next_stream_event().wait() {
    StreamDataCommitted(id) => assert_eq(id, uni_stream)
    _ => fail("unidirectional stream commitment was not reported")
  }

  let cancelled_stream = match connection.open_bidirectional().wait() {
    Ok(stream) => stream
    Err(error) => fail(error.message)
  }
  match connection.next_stream_event().wait() {
    LocalStreamOpened(id, Bidirectional) => assert_eq(id, cancelled_stream)
    _ => fail("cancellable stream start was not reported")
  }
  assert_true(
    connection.cancel_stream_read(cancelled_stream, 23L).wait() is Ok(_),
  )
  assert_eq(ffi_fake_cancel_error_code(), 23)
  assert_true(
    connection.abort_stream_write(cancelled_stream, 24L).wait() is Ok(_),
  )
  assert_eq(ffi_fake_abort_error_code(), 24)
  let pending_event = connection.next_stream_event()
  let pending_event_settled = Ref(false)
  ignore(
    pending_event.then(fn(_) {
      pending_event_settled.val = true
      @js.Promise::resolve(())
    }),
  )
  yield_js_event_loop()
  assert_false(pending_event_settled.val)
  let fin_stream = match connection.open_bidirectional().wait() {
    Ok(stream) => stream
    Err(error) => fail(error.message)
  }
  match pending_event.wait() {
    LocalStreamOpened(id, Bidirectional) => assert_eq(id, fin_stream)
    _ => fail("FIN test stream was not announced")
  }
  ffi_fake_delay_stream_writes()
  let finishing_write = connection.write_stream(fin_stream, b"last", fin=true)
  match connection.write_stream(fin_stream, b"after FIN").wait() {
    Err(error) => assert_eq(error.name, "InvalidStateError")
    Ok(_) => fail("a write was accepted after FIN was queued")
  }
  ffi_fake_resolve_pending_stream_writes()
  assert_true(finishing_write.wait() is Ok(_))
  match connection.next_stream_event().wait() {
    StreamDataCommitted(id) => assert_eq(id, fin_stream)
    _ => fail("final close did not report stream data commitment")
  }
  let aborted_fin_stream = match connection.open_bidirectional().wait() {
    Ok(stream) => stream
    Err(error) => fail(error.message)
  }
  match connection.next_stream_event().wait() {
    LocalStreamOpened(id, Bidirectional) => assert_eq(id, aborted_fin_stream)
    _ => fail("abort-after-FIN stream was not announced")
  }
  ffi_fake_delay_stream_writes()
  let aborted_fin = connection.write_stream(
    aborted_fin_stream,
    b"queued",
    fin=true,
  )
  wait_until(
    fn() { ffi_fake_pending_stream_write_count() == 1 },
    "stream write did not start before abort",
  )
  let aborting_fin = connection.abort_stream_write(aborted_fin_stream, 26L)
  ffi_fake_resolve_pending_stream_writes()
  assert_true(aborting_fin.wait() is Ok(_))
  assert_true(aborted_fin.wait() is Err(_))
  assert_eq(ffi_fake_abort_error_code(), 26)
  assert_true(connection.cancel_stream_read(fin_stream, 25L).wait() is Ok(_))
  ignore(connection.close(0L, "done"))
  ignore(connection.closed().wait())

  ffi_install_fake_webtransport("moqt-22", false, false)
  let capped_connection = match
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/active-limit",
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  for _ in 0..<64 {
    assert_true(capped_connection.open_bidirectional().wait() is Ok(_))
    match capped_connection.next_stream_event().wait() {
      LocalStreamOpened(_, Bidirectional) => ()
      _ => fail("active stream was not announced")
    }
  }
  match capped_connection.open_bidirectional().wait() {
    Err(error) => assert_eq(error.name, "QuotaExceededError")
    Ok(_) => fail("the active stream limit was reported as success")
  }
  match capped_connection.next_stream_event().wait() {
    StreamOverflow(_, ActiveStreamLimit) => ()
    _ => fail("the outgoing stream limit did not report an overflow")
  }
  let outgoing_full = capped_connection.stream_statistics()
  assert_eq(outgoing_full.active_outgoing, 64)
  assert_eq(outgoing_full.active_incoming, 0)
  assert_eq(outgoing_full.active_stream_limit_overflows, 1)
  assert_true(
    outgoing_full.last_overflow is Some({ reason: ActiveStreamLimit, .. }),
  )
  for _ in 0..<64 {
    ffi_fake_push_peer_unidirectional_idle()
  }
  for _ in 0..<64 {
    match capped_connection.next_stream_event().wait() {
      StreamStarted(_, Unidirectional) => ()
      _ =>
        fail(
          "an incoming stream was not accepted alongside 64 outgoing streams",
        )
    }
  }
  ffi_fake_push_peer_unidirectional_idle()
  match capped_connection.next_stream_event().wait() {
    StreamOverflow(_, ActiveStreamLimit) => ()
    _ => fail("the incoming stream limit did not report an overflow")
  }
  let both_full = capped_connection.stream_statistics()
  assert_eq(both_full.active_incoming, 64)
  assert_eq(both_full.active_outgoing, 64)
  assert_eq(both_full.active_stream_limit_overflows, 2)
  ignore(capped_connection.close(0L, "done"))
  ignore(capped_connection.closed().wait())

  ffi_install_fake_webtransport("moqt-22", false, false)
  let pending_connection = match
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/open-race",
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  ffi_fake_delay_stream_opens()
  let pending_opens : Array[
    @js.Promise[Result[Int64, @browser_transport.WebTransportFailure]],
  ] = []
  for _ in 0..<64 {
    pending_opens.push(pending_connection.open_bidirectional())
  }
  match pending_connection.open_unidirectional().wait() {
    Err(error) => assert_eq(error.name, "QuotaExceededError")
    Ok(_) => fail("the stream open queue exceeded its limit")
  }
  ignore(pending_connection.close(0L, "done"))
  ffi_fake_resolve_pending_stream_opens()
  for pending in pending_opens {
    assert_true(pending.wait() is Err(_))
  }
  match pending_connection.next_stream_event().wait() {
    ConnectionClosed(LocalClose) => ()
    _ => fail("connection close event was not retained")
  }
  ffi_install_fake_webtransport("moqt-22", false, false)
  let connection = match
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/datagrams",
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  let capability = connection.datagram_capability()
  assert_true(capability.enabled)
  assert_eq(capability.max_length, 7)
  assert_true(connection.send_datagram(b"1234567").wait() is Ok(_))
  assert_eq(ffi_fake_datagram_write(), "1234567")
  ignore(connection.send_datagram(b"sync"))
  assert_eq(ffi_fake_datagram_write(), "sync")
  match connection.send_datagram(b"12345678").wait() {
    Err(DatagramTooLarge(actual, maximum)) => {
      assert_eq(actual, 8)
      assert_eq(maximum, 7)
    }
    _ => fail("oversized datagram was accepted")
  }
  ffi_fake_set_max_datagram_size(12)
  assert_eq(connection.datagram_capability().max_length, 12)
  assert_true(connection.send_datagram(b"12345678").wait() is Ok(_))
  ffi_fake_set_max_datagram_size(6)
  assert_eq(connection.datagram_capability().max_length, 6)
  match connection.send_datagram(b"1234567").wait() {
    Err(DatagramTooLarge(actual, maximum)) => {
      assert_eq(actual, 7)
      assert_eq(maximum, 6)
    }
    _ => fail("datagram above the reduced maximum was accepted")
  }
  ffi_fake_set_max_datagram_size(7)
  ffi_fake_delay_datagram_writes()
  let blocking_write = connection.send_datagram(b"block")
  let pending_size_check = connection.send_datagram(b"1234567")
  ffi_fake_set_max_datagram_size(6)
  ffi_fake_resolve_pending_datagram_writes()
  match pending_size_check.wait() {
    Err(DatagramTooLarge(actual, maximum)) => {
      assert_eq(actual, 7)
      assert_eq(maximum, 6)
    }
    _ => fail("datagram accepted using the stale maximum after ready")
  }
  assert_true(blocking_write.wait() is Ok(_))
  ffi_fake_set_max_datagram_size(7)
  let view = ffi_fake_offset_view("one")
  ffi_fake_push_datagram(view)
  let first = match connection.next_datagram().wait() {
    DatagramReceived(bytes) => bytes
    DatagramReceiveQueueFull => fail("datagram receive queue overflowed")
    DatagramsClosed => fail("datagram reader closed unexpectedly")
    DatagramReceiveFailed(error) =>
      fail("datagram reader failed: " + error.message)
    @browser_transport.WebTransportDatagramEvent::.. =>
      fail("unexpected datagram event")
  }
  ffi_fake_mutate_view(view)
  assert_eq(first, b"one")
  ffi_fake_push_datagram(@browser_transport.bytes_to_uint8array(b"two"))
  match connection.next_datagram().wait() {
    DatagramReceived(bytes) => assert_eq(bytes, b"two")
    DatagramReceiveQueueFull => fail("datagram receive queue overflowed")
    DatagramsClosed => fail("datagram reader closed unexpectedly")
    DatagramReceiveFailed(error) =>
      fail("datagram reader failed: " + error.message)
    @browser_transport.WebTransportDatagramEvent::.. =>
      fail("unexpected datagram event")
  }

  ffi_fake_set_max_datagram_size(1024 * 1024)
  ffi_fake_delay_datagram_writes()
  let full_byte_budget = connection.send_datagram(Bytes::make(1024 * 1024, 0))
  match connection.send_datagram(b"x").wait() {
    Err(DatagramQueueFull) => ()
    _ => fail("the pending datagram byte budget exceeded its limit")
  }
  wait_until(
    fn() { ffi_fake_pending_datagram_write_count() == 1 },
    "full-budget datagram write did not start",
  )
  ffi_fake_resolve_pending_datagram_writes()
  assert_true(full_byte_budget.wait() is Ok(_))
  assert_true(connection.send_datagram(b"recovered").wait() is Ok(_))

  ffi_fake_reject_datagram_writes()
  match connection.send_datagram(b"reject").wait() {
    Err(DatagramWriteFailed(error)) =>
      assert_eq(error.message, "datagram write failed")
    _ => fail("datagram write rejection was reported as success")
  }
  ffi_fake_allow_datagram_writes()
  for _ in 0..<2 {
    match connection.send_datagram(Bytes::make(1024 * 1024, 0)).wait() {
      Err(DatagramWriteFailed(_)) => ()
      _ => fail("failed datagram writes did not release their byte budget")
    }
  }

  let waiting = connection.next_datagram()
  ignore(connection.close(0L, "done"))
  match connection.closed().wait() {
    LocalClose => ()
    PeerClose(_) => fail("local close was reported as peer close")
    Failed(error) => fail("unexpected close failure: " + error.message)
    @browser_transport.WebTransportClose::.. => fail("unexpected close outcome")
  }
  assert_true(waiting.wait() is DatagramsClosed)
  assert_true(!connection.datagram_capability().enabled)
  match connection.send_datagram(b"late").wait() {
    Err(DatagramConnectionClosed) => ()
    _ => fail("send after connection close was not rejected")
  }

  ffi_install_fake_webtransport("moqt-22", false, false)
  ffi_fake_disable_next_datagrams()
  let unavailable = match
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/no-datagrams",
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  assert_true(!unavailable.datagram_capability().enabled)
  match unavailable.send_datagram(b"unavailable").wait() {
    Err(DatagramUnavailable) => ()
    _ => fail("unavailable datagram API was reported as available")
  }
  assert_true(unavailable.next_datagram().wait() is DatagramsClosed)
  ignore(unavailable.close(0L, "done"))

  ffi_install_fake_webtransport("moqt-22", false, false)
  let blocked = match
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/datagram-backpressure",
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  ffi_fake_delay_datagram_writes()
  let pending_sends : Array[
    @js.Promise[Result[Unit, @browser_transport.WebTransportDatagramError]],
  ] = []
  for _ in 0..<64 {
    pending_sends.push(blocked.send_datagram(b"queued"))
  }
  match blocked.send_datagram(b"full").wait() {
    Err(DatagramQueueFull) => ()
    _ => fail("datagram send queue exceeded its limit")
  }
  ignore(blocked.close(0L, "done"))
  ffi_fake_resolve_pending_datagram_writes()
  ignore(blocked.closed().wait())
  for pending in pending_sends {
    ignore(pending.wait())
  }
  webtransport_session_driver_routes_setup()
  webtransport_session_driver_reports_close()
  webtransport_session_driver_finishes_after_callback_failure()
  webtransport_session_driver_isolates_stream_errors_without_code()
  webtransport_session_driver_drops_only_overflowed_stream()
  webtransport_reports_event_byte_overflow()
  webtransport_zero_config_limits()
  webtransport_session_driver_cleans_up_timers_and_streams()
  webtransport_session_driver_timer_follows_earliest_deadline()
  webtransport_stream_write_starts_without_waiting_for_ready()
  webtransport_session_driver_accepts_injected_driver_config()
  browser_client_accepts_injected_driver_config()
  browser_client_exposes_connection_read_accessors()
  webtransport_session_driver_pauses_and_resumes_receiving()
  webtransport_session_driver_reports_handshake_timeout()
  webtransport_session_driver_reports_async_start_failure()
}

///|
async fn webtransport_zero_config_limits() -> Unit {
  ffi_install_fake_webtransport("moqt-22", false, false)
  let config = @browser_transport.WebTransportConfig::{
    max_stream_events: 0,
    max_stream_event_bytes: 0,
    max_pending_stream_opens: 0,
    max_active_incoming_streams: 0,
    max_active_outgoing_streams: 0,
    max_pending_stream_sends: 0,
    max_pending_stream_send_bytes: 0,
    max_pending_datagram_sends: 0,
    max_pending_datagram_send_bytes: 0,
    max_pending_datagram_receives: 0,
    max_pending_datagram_receive_bytes: 0,
    handshake_timeout_ms: 0,
  }
  let connection = match
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/zero-limits",
      config~,
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  assert_false(connection.has_outgoing_stream_capacity())
  match connection.open_bidirectional().wait() {
    Err(error) => assert_eq(error.name, "QuotaExceededError")
    Ok(_) => fail("zero pending-open limit accepted a local open")
  }
  match connection.open_unidirectional().wait() {
    Err(error) => assert_eq(error.name, "QuotaExceededError")
    Ok(_) => fail("zero pending-open limit accepted a local open")
  }
  ffi_fake_push_peer_unidirectional_idle()
  wait_until(
    fn() { connection.stream_statistics().active_stream_limit_overflows == 1 },
    "zero active incoming limit did not drop the peer stream",
  )
  let statistics = connection.stream_statistics()
  assert_eq(statistics.active_incoming, 0)
  assert_true(
    statistics.last_overflow is Some({ reason: ActiveStreamLimit, .. }),
  )
  match connection.send_datagram(b"x").wait() {
    Err(DatagramQueueFull) => ()
    _ => fail("zero datagram send limit accepted a datagram")
  }
  ignore(connection.close(0L, "done"))
  ignore(connection.closed().wait())
}

///|
async fn webtransport_session_driver_routes_setup() -> Unit {
  ffi_install_fake_webtransport("moqt-22", false, false)
  let connection = match
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/session",
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  let session = match @session.Session::new(Client, Draft22, { options: [], }) {
    Ok(session) => session
    Err(_) => fail("session creation failed")
  }
  let driver = @browser_transport.WebTransportSessionDriver::new(
    connection, session,
  )
  assert_true(driver.start() is Ok(_))
  let peer_setup = match @protocol.encode_setup({ options: [], }) {
    Ok(bytes) => bytes
    Err(_) => fail("SETUP encoding failed")
  }
  ffi_fake_push_peer_unidirectional(
    @browser_transport.bytes_to_uint8array(peer_setup),
  )
  match driver.next_notice().wait() {
    Some(Control(HandshakeCompleteNotice(setup))) =>
      assert_eq(setup.options.length(), 0)
    Some(_) => fail("session driver emitted an unexpected notice")
    None => fail("session driver stopped before SETUP completed")
  }
  ignore(connection.close(0L, "done"))
  ignore(connection.closed().wait())
}

///|
async fn webtransport_session_driver_reports_close() -> Unit {
  ffi_install_fake_webtransport("moqt-22", false, false)
  let connection = match
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/session-close",
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  let session = match @session.Session::new(Client, Draft22, { options: [], }) {
    Ok(session) => session
    Err(_) => fail("session creation failed")
  }
  let driver = @browser_transport.WebTransportSessionDriver::new(
    connection, session,
  )
  assert_true(driver.start() is Ok(_))
  match driver.next_opened_stream().wait() {
    Some((Control, _)) => ()
    Some(_) => fail("session driver opened an unexpected stream first")
    None => fail("session driver ended before the control stream opened")
  }

  ffi_fake_peer_close(37, "peer done")
  ignore(connection.closed().wait())
  let mut peer_ended = false
  while !peer_ended {
    match driver.next_notice().wait() {
      Some(Lifecycle(SessionEndedNotice(Peer(37UL)))) => peer_ended = true
      Some(Stream(StreamSendFinishedNotice(_, _))) => ()
      Some(_) => fail("peer close did not produce the expected session end")
      None => fail("session ended without a SessionEnded notice")
    }
  }
  assert_eq(driver.operations().start(), Err(Session(SessionClosed)))
  match driver.next_notice().wait() {
    None => ()
    Some(_) => fail("session driver emitted more than one terminal notice")
  }

  ffi_install_fake_webtransport("moqt-22", false, false)
  let failed_connection = match
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/session-failure",
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  let failed_session = match
    @session.Session::new(Client, Draft22, { options: [], }) {
    Ok(session) => session
    Err(_) => fail("session creation failed")
  }
  let failed_driver = @browser_transport.WebTransportSessionDriver::new(
    failed_connection, failed_session,
  )
  assert_true(failed_driver.start() is Ok(_))
  match failed_driver.next_opened_stream().wait() {
    Some((Control, _)) => ()
    Some(_) => fail("failed session driver opened an unexpected stream first")
    None => fail("failed session driver ended before the control stream opened")
  }
  ffi_fake_reject_closed("transport failed")
  ignore(failed_connection.closed().wait())
  let mut failure_ended = false
  while !failure_ended {
    match failed_driver.next_notice().wait() {
      Some(Lifecycle(SessionEndedNotice(Transport(Unavailable)))) =>
        failure_ended = true
      Some(Stream(StreamSendFinishedNotice(_, _))) => ()
      Some(_) =>
        fail("transport failure did not produce the expected session end")
      None => fail("transport failure ended without a SessionEnded notice")
    }
  }
  assert_eq(failed_driver.failure(), Some(Driver(Transport(Unavailable))))
  assert_eq(
    failed_driver.operations().start(),
    Err(Driver(Transport(Unavailable))),
  )
  match failed_driver.next_notice().wait() {
    None => ()
    Some(_) => fail("session driver emitted more than one terminal notice")
  }
}

///|
async fn webtransport_session_driver_finishes_after_callback_failure() -> Unit {
  ffi_install_fake_webtransport("moqt-22", false, false)
  ffi_fake_reject_stream_opens()
  let connection = match
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/open-failure",
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  let session = match @session.Session::new(Client, Draft22, { options: [], }) {
    Ok(session) => session
    Err(_) => fail("session creation failed")
  }
  let driver = @browser_transport.WebTransportSessionDriver::new(
    connection, session,
  )
  assert_true(driver.start() is Ok(_))
  match driver.next_notice().wait() {
    Some(Lifecycle(SessionEndedNotice(Transport(Unavailable)))) => ()
    Some(_) => fail("stream open failure did not end the session")
    None => fail("stream open failure ended without a SessionEnded notice")
  }
  assert_eq(driver.operations().start(), Err(Driver(Transport(Unavailable))))
  assert_true(driver.next_notice().wait() is None)
}

///|
async fn webtransport_session_driver_isolates_stream_errors_without_code() -> Unit {
  ffi_install_fake_webtransport("moqt-22", false, false)
  let connection = match
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/stream-isolation",
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  let session = match @session.Session::new(Client, Draft22, { options: [], }) {
    Ok(session) => session
    Err(_) => fail("session creation failed")
  }
  let driver = @browser_transport.WebTransportSessionDriver::new(
    connection, session,
  )
  assert_true(driver.start() is Ok(_))
  let peer_setup = match @protocol.encode_setup({ options: [], }) {
    Ok(bytes) => bytes
    Err(_) => fail("SETUP encoding failed")
  }
  ffi_fake_push_peer_unidirectional_open(
    @browser_transport.bytes_to_uint8array(peer_setup),
  )
  match driver.next_notice().wait() {
    Some(Control(HandshakeCompleteNotice(_))) => ()
    Some(_) => fail("unexpected notice before handshake")
    None => fail("session driver stopped before SETUP completed")
  }
  match driver.next_opened_stream().wait() {
    Some((Control, _)) => ()
    Some(_) => fail("expected control stream before request streams")
    None => fail("session driver stopped before control stream opened")
  }

  let track1 = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let sub1_id = driver.operations().subscribe_track(track1).unwrap()
  match driver.next_opened_stream().wait() {
    Some((Request(id), _)) => assert_eq(id, sub1_id)
    Some(_) => fail("opened unexpected stream purpose for track1")
    None => fail("session driver stopped before track1 stream opened")
  }
  ffi_fake_error_created_readable()
  let mut saw_sub1_ended = false
  while !saw_sub1_ended {
    match driver.next_notice().wait() {
      Some(Subscribe(LocalSubscriptionEndedNotice(id, _, ended_track))) => {
        assert_eq(id, sub1_id)
        assert_eq(ended_track, track1)
        saw_sub1_ended = true
      }
      Some(Stream(StreamSendFinishedNotice(_, _))) => ()
      Some(_) => fail("stream reset without code produced unexpected notice")
      None => fail("stream reset without code terminated the session")
    }
  }
  assert_eq(driver.operations().state(), Active)

  let track2 = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"audio",
  }
  let sub2_id = driver.operations().subscribe_track(track2).unwrap()
  match driver.next_opened_stream().wait() {
    Some((Request(id), _)) => assert_eq(id, sub2_id)
    Some(_) => fail("opened unexpected stream purpose for track2")
    None => fail("session driver stopped before track2 stream opened")
  }
  ffi_fake_error_created_writable()
  let mut saw_sub2_ended = false
  while !saw_sub2_ended {
    match driver.next_notice().wait() {
      Some(Subscribe(LocalSubscriptionEndedNotice(id, _, ended_track))) => {
        assert_eq(id, sub2_id)
        assert_eq(ended_track, track2)
        saw_sub2_ended = true
      }
      Some(Stream(StreamSendFinishedNotice(_, _))) => ()
      Some(_) => fail("send stopped without code produced unexpected notice")
      None => fail("send stopped without code terminated the session")
    }
  }
  assert_eq(driver.operations().state(), Active)

  ffi_fake_reject_next_bidi_write()
  let track3 = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"data",
  }
  let sub3_id = driver.operations().subscribe_track(track3).unwrap()
  match driver.next_opened_stream().wait() {
    Some((Request(id), _)) => assert_eq(id, sub3_id)
    Some(_) => fail("opened unexpected stream purpose for track3")
    None => fail("session driver stopped before track3 stream opened")
  }
  let mut saw_sub3_ended = false
  while !saw_sub3_ended {
    match driver.next_notice().wait() {
      Some(Subscribe(LocalSubscriptionEndedNotice(id, _, ended_track))) => {
        assert_eq(id, sub3_id)
        assert_eq(ended_track, track3)
        saw_sub3_ended = true
      }
      Some(Stream(StreamSendFinishedNotice(_, _))) => ()
      Some(_) => fail("stream write failure produced unexpected notice")
      None => fail("stream write failure terminated the session")
    }
  }
  yield_js_event_loop()
  assert_eq(driver.operations().state(), Active)

  ignore(connection.close(0L, "done"))
  ignore(connection.closed().wait())
}

///|
async fn webtransport_reports_event_byte_overflow() -> Unit {
  ffi_install_fake_webtransport("moqt-22", false, false)
  let connection = match
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/event-byte-overflow",
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  let stream = match connection.open_bidirectional().wait() {
    Ok(stream) => stream
    Err(error) => fail(error.message)
  }
  ffi_fake_push_created_data(
    @browser_transport.bytes_to_uint8array(Bytes::make(1024 * 1024 + 1, 0)),
  )
  wait_until(
    fn() { connection.stream_statistics().event_queue_byte_overflows == 1 },
    "stream event byte overflow was not reported",
  )
  match connection.next_stream_event().wait() {
    LocalStreamOpened(id, Bidirectional) => assert_eq(id, stream)
    _ => fail("local stream start was not announced first")
  }
  match connection.next_stream_event().wait() {
    StreamOverflow(id, EventQueueBytes) => assert_eq(id, stream)
    _ => fail("the queued data byte limit did not report an overflow")
  }
  let statistics = connection.stream_statistics()
  assert_eq(statistics.active_outgoing, 0)
  assert_eq(statistics.event_queue_byte_overflows, 1)
  assert_true(statistics.last_overflow is Some({ reason: EventQueueBytes, .. }))
  ignore(connection.close(0L, "done"))
  ignore(connection.closed().wait())
}

///|
async fn webtransport_session_driver_drops_only_overflowed_stream() -> Unit {
  ffi_install_fake_webtransport("moqt-22", false, false)
  let connection = match
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/stream-overflow",
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  let session = match @session.Session::new(Client, Draft22, { options: [], }) {
    Ok(session) => session
    Err(_) => fail("session creation failed")
  }
  let driver = @browser_transport.WebTransportSessionDriver::new(
    connection, session,
  )
  assert_true(driver.start() is Ok(_))
  let peer_setup = match @protocol.encode_setup({ options: [], }) {
    Ok(bytes) => bytes
    Err(_) => fail("SETUP encoding failed")
  }
  ffi_fake_push_peer_unidirectional_open(
    @browser_transport.bytes_to_uint8array(peer_setup),
  )
  match driver.next_notice().wait() {
    Some(Control(HandshakeCompleteNotice(_))) => ()
    Some(_) => fail("unexpected notice before handshake")
    None => fail("session driver stopped before SETUP completed")
  }

  for _ in 0..<64 {
    ffi_fake_push_peer_unidirectional_idle()
  }
  let mut dropped = false
  while !dropped {
    match driver.next_notice().wait() {
      Some(Stream(StreamDroppedNotice(StreamId(_), ActiveStreamLimit))) =>
        dropped = true
      Some(Stream(StreamSendFinishedNotice(_, _))) => ()
      Some(_) => fail("incoming stream overflow produced an unexpected notice")
      None => fail("incoming stream overflow ended the session")
    }
  }
  assert_eq(driver.operations().state(), Active)
  let statistics = driver.stream_statistics()
  assert_eq(statistics.active_incoming, 64)
  assert_eq(statistics.active_stream_limit_overflows, 1)
  assert_true(
    statistics.last_overflow is Some({ reason: ActiveStreamLimit, .. }),
  )
  ignore(connection.close(0L, "done"))
  ignore(connection.closed().wait())
}

///|
async fn webtransport_session_driver_timer_follows_earliest_deadline() -> Unit {
  ffi_install_timer_tracker()
  errdefer ffi_uninstall_timer_tracker()
  ffi_install_fake_webtransport("moqt-22", false, false)
  let connection = match
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/timer-deadline",
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  let session = match @session.Session::new(Client, Draft22, { options: [], }) {
    Ok(session) => session
    Err(_) => fail("session creation failed")
  }
  let driver = @browser_transport.WebTransportSessionDriver::new(
    connection, session,
  )
  assert_true(driver.start() is Ok(_))
  let peer_setup = match @protocol.encode_setup({ options: [], }) {
    Ok(bytes) => bytes
    Err(_) => fail("SETUP encoding failed")
  }
  ffi_fake_push_peer_unidirectional_open(
    @browser_transport.bytes_to_uint8array(peer_setup),
  )
  match driver.next_notice().wait() {
    Some(Control(HandshakeCompleteNotice(_))) => ()
    Some(_) => fail("unexpected notice before handshake")
    None => fail("session driver stopped before SETUP completed")
  }
  match driver.next_opened_stream().wait() {
    Some((Control, _)) => ()
    Some(_) => fail("expected control stream before GOAWAY")
    None => fail("session driver stopped before control stream opened")
  }
  assert_eq(ffi_last_timer_delay(), 10000)
  match driver.operations().send_goaway({ uri: b"", timeout_ms: 5000UL, }) {
    Ok(_) => ()
    Err(error) => fail(error.message())
  }
  let delay = ffi_last_timer_delay()
  assert_true(delay > 1000 && delay <= 5000)
  ignore(connection.close(0L, "done"))
  ignore(connection.closed().wait())
  drain_driver_notices(driver)
  assert_eq(ffi_active_timer_count(), 0)
  ffi_uninstall_timer_tracker()
}

///|
async fn drain_driver_notices(
  driver : @browser_transport.WebTransportSessionDriver,
) -> Unit {
  while !(driver.next_notice().wait() is None) {
    ()
  }
}

///|
async fn webtransport_session_driver_cleans_up_timers_and_streams() -> Unit {
  ffi_install_timer_tracker()
  errdefer ffi_uninstall_timer_tracker()
  ffi_install_fake_webtransport("moqt-22", false, false)
  let clean_conn = match
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/clean",
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  let clean_session = match
    @session.Session::new(Client, Draft22, { options: [], }) {
    Ok(session) => session
    Err(_) => fail("session creation failed")
  }
  let clean_driver = @browser_transport.WebTransportSessionDriver::new(
    clean_conn, clean_session,
  )
  assert_true(clean_driver.start() is Ok(_))
  assert_eq(ffi_active_timer_count(), 1)
  assert_eq(ffi_last_timer_delay(), 10000)
  ignore(clean_conn.close(0L, "done"))
  ignore(clean_conn.closed().wait())
  drain_driver_notices(clean_driver)
  assert_eq(ffi_active_timer_count(), 0)

  ffi_install_fake_webtransport("moqt-22", false, false)
  let peer_conn = match
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/peer-close",
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  let peer_session = match
    @session.Session::new(Client, Draft22, { options: [], }) {
    Ok(session) => session
    Err(_) => fail("session creation failed")
  }
  let peer_driver = @browser_transport.WebTransportSessionDriver::new(
    peer_conn, peer_session,
  )
  assert_true(peer_driver.start() is Ok(_))
  assert_eq(ffi_active_timer_count(), 1)
  ffi_fake_peer_close(37, "peer done")
  ignore(peer_conn.closed().wait())
  drain_driver_notices(peer_driver)
  assert_eq(ffi_active_timer_count(), 0)

  ffi_install_fake_webtransport("moqt-22", false, true)
  let fail_conn = match
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/ready-reject",
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  let fail_session = match
    @session.Session::new(Client, Draft22, { options: [], }) {
    Ok(session) => session
    Err(_) => fail("session creation failed")
  }
  let fail_driver = @browser_transport.WebTransportSessionDriver::new(
    fail_conn, fail_session,
  )
  assert_true(fail_driver.start() is Ok(_))
  drain_driver_notices(fail_driver)
  ignore(fail_conn.closed().wait())
  assert_eq(ffi_active_timer_count(), 0)
  ffi_uninstall_timer_tracker()

  ffi_install_fake_webtransport("moqt-22", false, false)
  let stream_conn = match
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/stream-gc",
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  for _ in 0..<20 {
    let stream = match stream_conn.open_unidirectional().wait() {
      Ok(stream) => stream
      Err(error) => fail(error.message)
    }
    match stream_conn.next_stream_event().wait() {
      LocalStreamOpened(id, Unidirectional) => assert_eq(id, stream)
      _ => fail("expected LocalStreamOpened for unidirectional stream")
    }
    assert_true(
      stream_conn.write_stream(stream, b"out", fin=true).wait() is Ok(_),
    )
    match stream_conn.next_stream_event().wait() {
      StreamDataCommitted(id) => assert_eq(id, stream)
      _ => fail("expected StreamDataCommitted for unidirectional stream")
    }
  }
  for _ in 0..<20 {
    ffi_fake_push_peer_unidirectional(
      @browser_transport.bytes_to_uint8array(b"in"),
    )
    let peer_stream = match stream_conn.next_stream_event().wait() {
      StreamStarted(id, Unidirectional) => id
      _ => fail("expected StreamStarted for peer unidirectional stream")
    }
    match stream_conn.next_stream_event().wait() {
      StreamData(id, bytes) => {
        assert_eq(id, peer_stream)
        assert_eq(bytes, b"in")
      }
      _ => fail("expected StreamData for peer unidirectional stream")
    }
    match stream_conn.next_stream_event().wait() {
      StreamFinished(id) => assert_eq(id, peer_stream)
      _ => fail("expected StreamFinished for peer unidirectional stream")
    }
  }
  let stats = stream_conn.stream_statistics()
  assert_eq(stats.active_incoming, 0)
  assert_eq(stats.active_outgoing, 0)
  assert_eq(stats.event_queue_count_overflows, 0)
  assert_eq(stats.event_queue_byte_overflows, 0)
  assert_eq(stats.active_stream_limit_overflows, 0)
  ignore(stream_conn.close(0L, "done"))
  ignore(stream_conn.closed().wait())
}

///|
async fn webtransport_stream_write_starts_without_waiting_for_ready() -> Unit {
  ffi_install_fake_webtransport("moqt-22", false, false)
  let connection = match
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/stream-write",
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  let stream = match connection.open_bidirectional().wait() {
    Ok(stream) => stream
    Err(error) => fail(error.message)
  }
  match connection.next_stream_event().wait() {
    LocalStreamOpened(id, Bidirectional) => assert_eq(id, stream)
    _ => fail("local stream start was not announced first")
  }
  let pending = connection.write_stream(stream, b"sync")
  assert_eq(ffi_fake_created_write_count(), 1)
  assert_eq(ffi_fake_created_write_bytes(), "sync")
  assert_true(pending.wait() is Ok(_))
  ignore(connection.close(0L, "done"))
  ignore(connection.closed().wait())
}

///|
test "webtransport connect reports typed url and api errors" {
  match
    @browser_transport.WebTransportConnection::connect("ftp://example.test/p") {
    Err(UnsupportedScheme("ftp:")) => ()
    Err(error) => fail("unexpected scheme error: " + error.message())
    Ok(_) => fail("unsupported scheme was accepted")
  }
  match
    @browser_transport.WebTransportConnection::connect(
      "https://user:pass@example.test/p",
    ) {
    Err(UrlHasCredentials(_)) => ()
    Err(error) => fail("unexpected credentials error: " + error.message())
    Ok(_) => fail("credentials in the URL were accepted")
  }
  match
    @browser_transport.WebTransportConnection::connect(
      "https://example.test/p#fragment",
    ) {
    Err(UrlHasFragment(_)) => ()
    Err(error) => fail("unexpected fragment error: " + error.message())
    Ok(_) => fail("fragment in the URL was accepted")
  }
  match @browser_transport.WebTransportConnection::connect("not a url") {
    Err(InvalidUrl(_)) => ()
    Err(error) => fail("unexpected url error: " + error.message())
    Ok(_) => fail("malformed URL was accepted")
  }
  ffi_remove_fake_webtransport()
  match
    @browser_transport.WebTransportConnection::connect("https://example.test/p") {
    Err(ApiUnavailable) => ()
    Err(error) => fail("unexpected availability error: " + error.message())
    Ok(_) => fail("missing WebTransport API was accepted")
  }
  ffi_install_fake_webtransport("moqt-22", false, false)
}

///|
test "webtransport and browser client errors expose unified messages" {
  ffi_install_fake_webtransport("moqt-22", false, false)
  let url_error = match
    @browser_transport.WebTransportConnection::connect("ftp://example.test/p") {
    Err(error) => error
    Ok(_) => fail("unsupported scheme was accepted")
  }
  assert_eq(
    url_error.message(),
    "expected an https:// or moqt:// URL, got scheme ftp:",
  )
  assert_eq(url_error.to_string(), url_error.message())
  let client_error = @browser_transport.BrowserClientError::Connection(
    url_error,
  )
  assert_eq(client_error.message(), url_error.message())
  assert_eq(client_error.to_string(), client_error.message())
  let invalid_setup = match
    @browser_transport.BrowserClient::connect("https://example.test/p", {
      options: [
        {
          kind: @protocol.setup_option_moqt_implementation,
          value: Data(b"first"),
        },
        {
          kind: @protocol.setup_option_moqt_implementation,
          value: Data(b"second"),
        },
      ],
    }) {
    Err(error) => error
    Ok(_) => fail("duplicate setup option was accepted")
  }
  match invalid_setup {
    InvalidSetup(error) => {
      assert_eq(error.to_string(), error.message())
      assert_true(invalid_setup.message().contains("invalid client setup: "))
    }
    _ => fail("invalid setup was not reported as InvalidSetup")
  }
  assert_eq(
    @browser_transport.WebTransportError::ApiUnavailable.message(),
    "WebTransport API is unavailable; use a supporting browser in a secure context",
  )
}

///|
async fn webtransport_session_driver_accepts_injected_driver_config() -> Unit {
  ffi_install_fake_webtransport("moqt-22", false, false)
  let connection = match
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/driver-config",
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  let driver = match
    @browser_transport.WebTransportSessionDriver::from_setup(
      connection,
      { options: [], },
      driver_config={
        ..@driver.SessionDriverConfig::default(),
        max_pending_opened_streams: 0,
      },
    ) {
    Ok(driver) => driver
    Err(error) => fail(error.message())
  }
  assert_true(driver.start() is Ok(_))
  wait_until(
    fn() { driver.is_closed() && connection.was_closed_locally() },
    "driver did not close after the opened stream limit was exhausted",
  )
  assert_true(driver.is_closed())
  assert_true(connection.was_closed_locally())
  ignore(connection.closed().wait())
}

///|
async fn browser_client_exposes_connection_read_accessors() -> Unit {
  ffi_install_fake_webtransport("moqt-22", false, false)
  let client = match
    @browser_transport.BrowserClient::connect("moqt://example.test/facade", {
      options: [],
    }) {
    Ok(client) => client
    Err(error) => fail(error.message())
  }
  assert_eq(client.offered_version(), @protocol.default_version())
  assert_eq(client.failure(), None)
  assert_true(client.start() is Ok(_))
  wait_until(
    fn() { client.negotiated_version() == Some(Draft22) },
    "browser client did not finish version negotiation",
  )
  assert_eq(client.negotiated_version(), Some(Draft22))
  assert_false(client.was_closed_locally())
  assert_false(client.receiving_paused())
  ignore(client.close(0L, "done"))
  assert_true(client.was_closed_locally())
  ignore(client.closed().wait())
}

///|
async fn browser_client_accepts_injected_driver_config() -> Unit {
  ffi_install_fake_webtransport("moqt-22", false, false)
  let client = match
    @browser_transport.BrowserClient::connect(
      "moqt://example.test/client-driver-config",
      { options: [], },
      driver_config={
        ..@driver.SessionDriverConfig::default(),
        max_pending_opened_streams: 0,
      },
    ) {
    Ok(client) => client
    Err(error) => fail(error.message())
  }
  assert_true(client.start() is Ok(_))
  wait_until(
    fn() { client.is_closed() },
    "browser client did not close after the opened stream limit was exhausted",
  )
  assert_true(client.is_closed())
  ignore(client.close(0L, "done"))
  ignore(client.closed().wait())
}

///|
async fn webtransport_session_driver_pauses_and_resumes_receiving() -> Unit {
  ffi_install_fake_webtransport("moqt-22", false, false)
  let connection = match
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/backpressure",
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let session_config = {
    ..@session.SessionConfig::default(),
    max_request_updates: 4096UL,
  }
  let driver_config = {
    ..@driver.SessionDriverConfig::default(),
    max_pending_notices: 2,
    pending_overflow: Backpressure,
  }
  let driver = match
    @browser_transport.WebTransportSessionDriver::from_setup(
      connection,
      { options: [], },
      config=session_config,
      driver_config~,
    ) {
    Ok(driver) => driver
    Err(error) => fail(error.message())
  }
  assert_true(driver.start() is Ok(_))
  let peer_setup = @protocol.encode_setup({ options: [], }).unwrap()
  ffi_fake_push_peer_unidirectional_open(
    @browser_transport.bytes_to_uint8array(peer_setup),
  )
  match driver.next_notice().wait() {
    Some(Control(HandshakeCompleteNotice(_))) => ()
    Some(_) => fail("unexpected notice before handshake completed")
    None => fail("session ended before handshake completed")
  }
  match driver.next_opened_stream().wait() {
    Some((Control, _)) => ()
    Some(_) => fail("expected the control stream first")
    None => fail("session ended before the control stream opened")
  }
  let publish_id = match
    driver.operations().publish_track(track, TrackAlias(1UL)) {
    Ok(id) => id
    Err(error) => fail(error.message())
  }
  match driver.next_opened_stream().wait() {
    Some((Request(id), _)) if id == publish_id => ()
    Some(_) => fail("opened an unexpected stream for PUBLISH")
    None => fail("session ended before the PUBLISH stream opened")
  }
  ffi_fake_push_created_data(
    @browser_transport.bytes_to_uint8array(
      @protocol.encode_request_ok({ parameters: [], properties: b"", }, Publish).unwrap(),
    ),
  )
  let mut published = false
  while !published {
    match driver.next_notice().wait() {
      Some(Publish(LocalPublishAcceptedNotice(id, _, _))) if id == publish_id =>
        published = true
      Some(_) => ()
      None => fail("session ended before PUBLISH was accepted")
    }
  }
  let subscribe = @protocol.encode_subscribe({
    request_id: 1UL,
    track,
    parameters: [],
  }).unwrap()
  ffi_fake_push_peer_bidirectional_open(
    @browser_transport.bytes_to_uint8array(subscribe),
  )
  let mut inbound : @session.InboundRequest? = None
  while inbound is None {
    match driver.next_notice().wait() {
      Some(Subscribe(PeerSubscriptionRequestedNotice(token, _, _))) =>
        inbound = Some(token)
      Some(_) => ()
      None => fail("session ended before peer SUBSCRIBE was reported")
    }
  }
  match driver.operations().accept_subscription(inbound.unwrap()) {
    Ok(_) => ()
    Err(error) => fail(error.message())
  }
  let updates = 100
  for index in 0..<updates {
    let update = @protocol.encode_request_update(
      { request_id: (3 + 2 * index).to_uint64(), parameters: [], },
      RequestStream,
    ).unwrap()
    ffi_fake_push_peer_bidi_data(@browser_transport.bytes_to_uint8array(update))
  }
  wait_until(
    fn() {
      driver.backpressured() &&
      driver.input_backpressured() &&
      connection.receiving_paused()
    },
    "driver did not become backpressured after peer updates filled its queues",
  )
  assert_true(driver.backpressured())
  assert_true(driver.input_backpressured())
  assert_true(connection.receiving_paused())
  assert_false(driver.is_closed())
  let mut drained = 0
  while drained < updates {
    match driver.next_notice().wait() {
      Some(Subscribe(PeerSubscriptionUpdateRequestedNotice(_, _, _))) =>
        drained += 1
      Some(_) => ()
      None => fail("session ended while draining peer updates")
    }
  }
  assert_false(driver.is_closed())
  wait_until(
    fn() {
      !driver.backpressured() &&
      !driver.input_backpressured() &&
      !connection.receiving_paused()
    },
    "driver did not resume reading after its notices were drained",
  )
  assert_false(driver.backpressured())
  assert_false(driver.input_backpressured())
  assert_false(connection.receiving_paused())
  ignore(connection.close(0L, "done"))
  ignore(connection.closed().wait())
}

///|
extern "js" fn ffi_install_fake_webtransport(
  protocol : String,
  pending_ready : Bool,
  reject_ready : Bool,
) -> Unit =
  #| (protocol, pendingReady, rejectReady) => {
  #|   globalThis.__moqWtLast = null;
  #|   globalThis.__moqWtDelayOpen = false;
  #|   globalThis.__moqWtDelayWrites = false;
  #|   globalThis.__moqWtRejectStreamOpens = false;
  #|   globalThis.__moqWtRejectNextBidiWrite = false;
  #|   globalThis.__moqWtDatagramsEnabled = true;
  #|   globalThis.__moqWtRejectDatagramWrites = false;
  #|   globalThis.__moqWtDelayDatagramWrites = false;
  #|   globalThis.WebTransportError = class extends Error {
  #|     constructor(options) { super(); this.streamErrorCode = options.streamErrorCode; }
  #|   };
  #|   globalThis.WebTransport = class {
  #|     constructor(url, options) {
  #|       this.url = url;
  #|       this.offered = options.protocols[0];
  #|       this.certificateHashes = options.serverCertificateHashes;
  #|       this.protocol = protocol;
  #|       this.closeCalls = 0;
  #|       this.resolveReady = undefined;
  #|       this.resolveClosed = undefined;
  #|       this.rejectClosed = undefined;
  #|       this.pendingWriteResolvers = [];
  #|       this.pendingDatagramWriteResolvers = [];
  #|       globalThis.__moqWtPendingOpenResolvers = [];
  #|       this.incomingUnidirectionalStreams = new ReadableStream({
  #|         start: controller => { this.incomingUni = controller; },
  #|       });
  #|       this.incomingBidirectionalStreams = new ReadableStream({
  #|         start: controller => { this.incomingBidi = controller; },
  #|       });
  #|       if (globalThis.__moqWtDatagramsEnabled) {
  #|         this.datagrams = {
  #|           maxDatagramSize: 7,
  #|           readable: new ReadableStream({
  #|             start: controller => { this.datagramController = controller; },
  #|           }),
  #|           writable: new WritableStream({
  #|             write: chunk => {
  #|               if (globalThis.__moqWtRejectDatagramWrites) throw new Error("datagram write failed");
  #|               this.lastDatagram = chunk;
  #|               if (globalThis.__moqWtDelayDatagramWrites) return new Promise(resolve => this.pendingDatagramWriteResolvers.push(resolve));
  #|             },
  #|           }),
  #|         };
  #|       }
  #|       globalThis.__moqWtDatagramsEnabled = true;
  #|       this.createUnidirectionalStream = () => globalThis.__moqWtRejectStreamOpens
  #|         ? Promise.reject(new Error("stream open failed"))
  #|         : Promise.resolve(new WritableStream({ write: chunk => { this.uniWrites = chunk; } }));
  #|       this.createBidirectionalStream = () => new Promise(resolve => {
  #|         let readableController;
  #|         let writableController;
  #|         const readable = new ReadableStream({
  #|           start: c => { readableController = c; },
  #|           cancel: reason => { this.lastCancel = reason; },
  #|         });
  #|         const writes = [];
  #|         const rejectWrite = globalThis.__moqWtRejectNextBidiWrite;
  #|         globalThis.__moqWtRejectNextBidiWrite = false;
  #|         const writable = new WritableStream({
  #|           start: c => { writableController = c; },
  #|           write: chunk => {
  #|             if (rejectWrite) return Promise.reject(new Error("stream write failed"));
  #|             return new Promise(resolve => {
  #|               writes.push(chunk);
  #|               if (globalThis.__moqWtDelayWrites) this.pendingWriteResolvers.push(resolve);
  #|               else resolve();
  #|             });
  #|           },
  #|           abort: reason => { this.lastAbort = reason; }
  #|         });
  #|         const stream = { readable, writable };
  #|         this.created = { readableController, writableController, writes };
  #|         if (globalThis.__moqWtDelayOpen) globalThis.__moqWtPendingOpenResolvers.push(() => resolve(stream));
  #|         else resolve(stream);
  #|       });
  #|       this.ready = pendingReady
  #|         ? new Promise(resolve => { this.resolveReady = resolve; })
  #|         : rejectReady ? Promise.reject(new Error("server rejected request")) : Promise.resolve();
  #|       this.closed = new Promise((resolve, reject) => { this.resolveClosed = resolve; this.rejectClosed = reject; });
  #|       globalThis.__moqWtLast = this;
  #|     }
  #|     close(info) {
  #|       this.closeCalls++;
  #|       this.resolveClosed(info);
  #|     }
  #|   };
  #| }

///|
extern "js" fn ffi_fake_delay_datagram_writes() -> Unit =
  #| () => { globalThis.__moqWtDelayDatagramWrites = true; }

///|
extern "js" fn ffi_fake_resolve_pending_datagram_writes() -> Unit =
  #| () => {
  #|   globalThis.__moqWtLast.pendingDatagramWriteResolvers.forEach(resolve => resolve());
  #|   globalThis.__moqWtLast.pendingDatagramWriteResolvers = [];
  #|   globalThis.__moqWtDelayDatagramWrites = false;
  #| }

///|
extern "js" fn ffi_fake_pending_datagram_write_count() -> Int32 =
  #| () => globalThis.__moqWtLast.pendingDatagramWriteResolvers.length

///|
extern "js" fn ffi_fake_push_datagram(data : @arraybuffer.Uint8Array) -> Unit =
  #| (data) => globalThis.__moqWtLast.datagramController.enqueue(data)

///|
extern "js" fn ffi_fake_datagram_write() -> String =
  #| () => new TextDecoder().decode(globalThis.__moqWtLast.lastDatagram)

///|
extern "js" fn ffi_fake_set_max_datagram_size(size : Int32) -> Unit =
  #| size => { globalThis.__moqWtLast.datagrams.maxDatagramSize = size; }

///|
extern "js" fn ffi_fake_reject_datagram_writes() -> Unit =
  #| () => { globalThis.__moqWtRejectDatagramWrites = true; }

///|
extern "js" fn ffi_fake_allow_datagram_writes() -> Unit =
  #| () => { globalThis.__moqWtRejectDatagramWrites = false; }

///|
extern "js" fn ffi_fake_disable_next_datagrams() -> Unit =
  #| () => { globalThis.__moqWtDatagramsEnabled = false; }

///|
extern "js" fn ffi_fake_delay_stream_writes() -> Unit =
  #| () => { globalThis.__moqWtDelayWrites = true; }

///|
extern "js" fn ffi_fake_resolve_pending_stream_writes() -> Unit =
  #| () => {
  #|   globalThis.__moqWtLast.pendingWriteResolvers.forEach(resolve => resolve());
  #|   globalThis.__moqWtLast.pendingWriteResolvers = [];
  #|   globalThis.__moqWtDelayWrites = false;
  #| }

///|
extern "js" fn ffi_fake_pending_stream_write_count() -> Int32 =
  #| () => globalThis.__moqWtLast.pendingWriteResolvers.length

///|
extern "js" fn ffi_fake_url() -> String =
  #| () => globalThis.__moqWtLast.url

///|
extern "js" fn ffi_fake_protocol() -> String =
  #| () => globalThis.__moqWtLast.offered

///|
extern "js" fn ffi_fake_certificate_hash_algorithm() -> String =
  #| () => globalThis.__moqWtLast.certificateHashes[0].algorithm

///|
extern "js" fn ffi_fake_close_calls() -> Int32 =
  #| () => globalThis.__moqWtLast.closeCalls

///|
extern "js" fn ffi_fake_peer_close(code : Int32, reason : String) -> Unit =
  #| (code, reason) => globalThis.__moqWtLast.resolveClosed({ closeCode: code, reason })

///|
extern "js" fn ffi_fake_reject_closed(reason : String) -> Unit =
  #| reason => globalThis.__moqWtLast.rejectClosed(new Error(reason))

///|
extern "js" fn ffi_fake_resolve_ready() -> Unit =
  #| () => globalThis.__moqWtLast.resolveReady()

///|
extern "js" fn ffi_fake_push_created_data(
  data : @arraybuffer.Uint8Array,
) -> Unit =
  #| (data) => globalThis.__moqWtLast.created.readableController.enqueue(data)

///|
extern "js" fn ffi_fake_offset_view(value : String) -> @arraybuffer.Uint8Array =
  #| (value) => {
  #|   const encoded = new TextEncoder().encode(value);
  #|   const backing = new Uint8Array(encoded.length + 2);
  #|   backing[0] = 0xff;
  #|   backing.set(encoded, 1);
  #|   backing[backing.length - 1] = 0xee;
  #|   return backing.subarray(1, backing.length - 1);
  #| }

///|
extern "js" fn ffi_fake_mutate_view(view : @arraybuffer.Uint8Array) -> Unit =
  #| (view) => { view[0] = 0; }

///|
extern "js" fn ffi_fake_finish_created_readable() -> Unit =
  #| () => globalThis.__moqWtLast.created.readableController.close()

///|
extern "js" fn ffi_fake_push_peer_unidirectional(
  data : @arraybuffer.Uint8Array,
) -> Unit =
  #| (data) => {
  #|   const readable = new ReadableStream({ start(c) { c.enqueue(data); c.close(); } });
  #|   globalThis.__moqWtLast.incomingUni.enqueue(readable);
  #| }

///|
extern "js" fn ffi_fake_push_peer_unidirectional_idle() -> Unit =
  #| () => {
  #|   const readable = new ReadableStream({ start() {} });
  #|   globalThis.__moqWtLast.incomingUni.enqueue(readable);
  #| }

///|
extern "js" fn ffi_fake_created_write_count() -> Int32 =
  #| () => globalThis.__moqWtLast.created.writes.length

///|
extern "js" fn ffi_fake_created_write_bytes() -> String =
  #| () => new TextDecoder().decode(globalThis.__moqWtLast.created.writes[0])

///|
extern "js" fn ffi_fake_cancel_error_code() -> Int32 =
  #| () => globalThis.__moqWtLast.lastCancel.streamErrorCode

///|
extern "js" fn ffi_fake_abort_error_code() -> Int32 =
  #| () => globalThis.__moqWtLast.lastAbort.streamErrorCode

///|
extern "js" fn ffi_fake_delay_stream_opens() -> Unit =
  #| () => { globalThis.__moqWtDelayOpen = true; }

///|
extern "js" fn ffi_fake_reject_stream_opens() -> Unit =
  #| () => { globalThis.__moqWtRejectStreamOpens = true; }

///|
extern "js" fn ffi_fake_resolve_pending_stream_opens() -> Unit =
  #| () => {
  #|   globalThis.__moqWtPendingOpenResolvers.forEach(resolve => resolve());
  #|   globalThis.__moqWtPendingOpenResolvers = [];
  #| }

///|
extern "js" fn ffi_fake_push_peer_unidirectional_open(
  data : @arraybuffer.Uint8Array,
) -> Unit =
  #| (data) => {
  #|   const readable = new ReadableStream({
  #|     start(c) { globalThis.__moqWtLast.peerControlController = c; c.enqueue(data); }
  #|   });
  #|   globalThis.__moqWtLast.incomingUni.enqueue(readable);
  #| }

///|
extern "js" fn ffi_fake_push_peer_bidirectional_open(
  data : @arraybuffer.Uint8Array,
) -> Unit =
  #| (data) => {
  #|   const readable = new ReadableStream({
  #|     start(c) {
  #|       globalThis.__moqWtLast.peerBidiController = c;
  #|       c.enqueue(data);
  #|     }
  #|   });
  #|   const writable = new WritableStream({ write() {} });
  #|   globalThis.__moqWtLast.incomingBidi.enqueue({ readable, writable });
  #| }

///|
extern "js" fn ffi_fake_push_peer_bidi_data(
  data : @arraybuffer.Uint8Array,
) -> Unit =
  #| (data) => globalThis.__moqWtLast.peerBidiController.enqueue(data)

///|
extern "js" fn ffi_fake_error_created_readable() -> Unit =
  #| () => globalThis.__moqWtLast.created.readableController.error(new Error("reset without code"))

///|
extern "js" fn ffi_fake_error_created_writable() -> Unit =
  #| () => globalThis.__moqWtLast.created.writableController.error(new Error("send stopped without code"))

///|
extern "js" fn ffi_fake_reject_next_bidi_write() -> Unit =
  #| () => { globalThis.__moqWtRejectNextBidiWrite = true; }

///|
extern "js" fn ffi_remove_fake_webtransport() -> Unit =
  #| () => { delete globalThis.WebTransport; }

///|
extern "js" fn ffi_install_timer_tracker() -> Unit =
  #| () => {
  #|   if (globalThis.__moqTimerTracker) {
  #|     globalThis.__moqTimerTracker.uninstall();
  #|   }
  #|   const origSetTimeout = globalThis.setTimeout;
  #|   const origClearTimeout = globalThis.clearTimeout;
  #|   const active = new Map();
  #|   let nextId = 1;
  #|   let lastDelay = -1;
  #|   globalThis.setTimeout = (fn, delay, ...args) => {
  #|     const id = nextId++;
  #|     lastDelay = delay;
  #|     const handle = origSetTimeout((...cbArgs) => {
  #|       active.delete(id);
  #|       return fn(...cbArgs);
  #|     }, delay, ...args);
  #|     active.set(id, handle);
  #|     return id;
  #|   };
  #|   globalThis.clearTimeout = (id) => {
  #|     const handle = active.get(id);
  #|     if (handle !== undefined) {
  #|       active.delete(id);
  #|       return origClearTimeout(handle);
  #|     }
  #|     return origClearTimeout(id);
  #|   };
  #|   globalThis.__moqTimerTracker = {
  #|     activeCount: () => active.size,
  #|     lastDelay: () => lastDelay,
  #|     uninstall: () => {
  #|       for (const handle of active.values()) {
  #|         origClearTimeout(handle);
  #|       }
  #|       active.clear();
  #|       globalThis.setTimeout = origSetTimeout;
  #|       globalThis.clearTimeout = origClearTimeout;
  #|       delete globalThis.__moqTimerTracker;
  #|     },
  #|   };
  #| }

///|
extern "js" fn ffi_uninstall_timer_tracker() -> Unit =
  #| () => { globalThis.__moqTimerTracker?.uninstall(); }

///|
extern "js" fn ffi_active_timer_count() -> Int32 =
  #| () => globalThis.__moqTimerTracker ? globalThis.__moqTimerTracker.activeCount() : -1

///|
extern "js" fn ffi_last_timer_delay() -> Int32 =
  #| () => globalThis.__moqTimerTracker ? globalThis.__moqTimerTracker.lastDelay() : -1

///|

///|
async fn webtransport_session_driver_reports_handshake_timeout() -> Unit {
  ffi_install_fake_webtransport("moqt-22", true, false)
  let connection = match
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/handshake-timeout",
      config={
        ..@browser_transport.WebTransportConfig::default(),
        handshake_timeout_ms: 1,
      },
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  let session = match @session.Session::new(Client, Draft22, { options: [], }) {
    Ok(session) => session
    Err(_) => fail("session creation failed")
  }
  let driver = @browser_transport.WebTransportSessionDriver::new(
    connection, session,
  )
  assert_true(driver.start() is Ok(_))
  wait_until(
    fn() {
      driver.failure() == Some(HandshakeTimeout) &&
      driver.is_closed() &&
      connection.was_closed_locally()
    },
    "handshake timeout did not close the browser session driver",
  )
  assert_eq(driver.failure(), Some(HandshakeTimeout))
  assert_true(driver.is_closed())
  assert_true(connection.was_closed_locally())
  ignore(connection.closed().wait())
}

///|
async fn webtransport_session_driver_reports_async_start_failure() -> Unit {
  ffi_install_fake_webtransport("moqt-22", false, false)
  let connection = match
    @browser_transport.WebTransportConnection::connect(
      "moqt://example.test/async-start-failure",
    ) {
    Ok(connection) => connection
    Err(error) => fail(error.message())
  }
  let session = match @session.Session::new(Client, Draft22, { options: [], }) {
    Ok(session) => session
    Err(_) => fail("session creation failed")
  }
  ignore(session.start_effects())
  let driver = @browser_transport.WebTransportSessionDriver::new(
    connection, session,
  )
  assert_true(driver.start() is Ok(_))
  wait_until(
    fn() {
      driver.failure() == Some(Driver(SessionError(UnexpectedMessage))) &&
      driver.is_closed()
    },
    "asynchronous session start failure was not reported",
  )
  assert_eq(driver.failure(), Some(Driver(SessionError(UnexpectedMessage))))
  assert_true(driver.is_closed())
  ignore(connection.closed().wait())
}

///|
test "browser error messages are user-facing" {
  assert_eq(
    @browser_transport.WebTransportSessionFailure::HandshakeTimeout.message(),
    "Timed out waiting for the WebTransport handshake",
  )
  assert_eq(
    @browser_transport.WebTransportSessionFailure::Driver(PendingOverflow).message(),
    "Driver pending queue overflow",
  )
  assert_eq(
    @browser_transport.WebTransportDatagramError::DatagramTooLarge(1200, 1024).message(),
    "Encoded datagram is 1200 bytes, exceeding the transport limit of 1024 bytes",
  )
  assert_eq(
    @browser_transport.WebTransportDatagramError::DatagramWriteFailed({
      name: "TypeError",
      message: "write failed",
      source: None,
      stream_error_code: None,
    }).message(),
    "Datagram write failed: TypeError: write failed",
  )
  assert_eq(
    @browser_transport.WebTransportDatagramError::DatagramConnectionClosed.to_string(),
    "Connection is closed",
  )
}
