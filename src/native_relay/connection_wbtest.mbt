///|
test "webtransport application error codes round-trip through the http3 range" {
  for code in [0U, 1U, 29U, 30U, 255U, 0xffffffffU] {
    let wire = @http3.webtransport_error_to_http3(code)
    assert_eq(
      @http3.moq_code_to_webtransport_error_code(
        code.to_uint64().reinterpret_as_int64(),
      ),
      wire.reinterpret_as_int64(),
    )
    assert_eq(
      @http3.webtransport_error_code_to_moq_code(wire),
      code.to_uint64().reinterpret_as_int64(),
    )
  }
}

///|
test "webtransport error codes outside 32-bit range map to zero" {
  let zero_wire = @http3.webtransport_error_to_http3(0U).reinterpret_as_int64()
  assert_eq(@http3.moq_code_to_webtransport_error_code(0x100000000L), zero_wire)
  assert_eq(@http3.moq_code_to_webtransport_error_code(-1L), zero_wire)
  assert_eq(@http3.webtransport_error_code_to_moq_code(0x1UL), 0L)
}

///|
test "low32 code mapping truncates to the WebTransport error code range" {
  assert_eq(@http3.moq_code_to_application_error_code(0L), 0U)
  assert_eq(@http3.moq_code_to_application_error_code(29L), 29U)
  assert_eq(@http3.moq_code_to_application_error_code(0x100000001L), 1U)
  assert_eq(@http3.moq_code_to_application_error_code(-1L), 0xffffffffU)
}

///|
test "h3 action errors classify retry, ignore, and fatal" {
  let send = @http3.Action::Send(stream_id=4L, data=b"", fin=false)
  let reset = @http3.Action::ResetStream(stream_id=4L, code=1UL)
  let stop = @http3.Action::StopSending(stream_id=4L, code=1UL)
  assert_true(classify_h3_action_error(send, SendQueueFull) is RetryH3Action)
  assert_true(classify_h3_action_error(reset, SendQueueFull) is RetryH3Action)
  assert_true(
    classify_h3_action_error(send, SendTooLarge(4, 2)) is FatalH3Action,
  )
  assert_true(
    classify_h3_action_error(send, TransportError("unknown stream 4"))
    is FatalH3Action,
  )
  assert_true(
    classify_h3_action_error(
      send,
      TransportError("stream send failed (status 1)"),
    )
    is FatalH3Action,
  )
  assert_true(
    classify_h3_action_error(reset, TransportError("unknown stream 4"))
    is IgnoreH3Action,
  )
  assert_true(
    classify_h3_action_error(stop, TransportError("unknown stream 4"))
    is IgnoreH3Action,
  )
  assert_true(
    classify_h3_action_error(
      reset,
      TransportError("stream send abort failed (status 1)"),
    )
    is IgnoreH3Action,
  )
  assert_true(
    classify_h3_action_error(
      stop,
      TransportError("stream receive stop failed (status 1)"),
    )
    is IgnoreH3Action,
  )
  assert_true(classify_h3_action_error(send, ConnectionClosed) is FatalH3Action)
  assert_true(classify_h3_action_error(reset, ServerClosed) is FatalH3Action)
}
