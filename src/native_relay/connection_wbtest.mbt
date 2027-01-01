///|
test "webtransport application error codes round-trip through the http3 range" {
  for code in [0U, 1U, 29U, 30U, 255U, 0xffffffffU] {
    let wire = @http3.webtransport_error_to_http3(code)
    assert_eq(
      @native_transport.moq_code_to_webtransport_error_code(
        code.to_uint64().reinterpret_as_int64(),
      ),
      wire.reinterpret_as_int64(),
    )
    assert_eq(
      @native_transport.webtransport_error_code_to_moq_code(wire),
      code.to_uint64().reinterpret_as_int64(),
    )
  }
}

///|
test "webtransport error codes outside 32-bit range map to zero" {
  let zero_wire = @http3.webtransport_error_to_http3(0U).reinterpret_as_int64()
  assert_eq(
    @native_transport.moq_code_to_webtransport_error_code(0x100000000L),
    zero_wire,
  )
  assert_eq(
    @native_transport.moq_code_to_webtransport_error_code(-1L),
    zero_wire,
  )
  assert_eq(@native_transport.webtransport_error_code_to_moq_code(0x1UL), 0L)
}

///|
test "low32 code mapping truncates to the WebTransport error code range" {
  assert_eq(@native_transport.moq_code_to_application_error_code(0L), 0U)
  assert_eq(@native_transport.moq_code_to_application_error_code(29L), 29U)
  assert_eq(
    @native_transport.moq_code_to_application_error_code(0x100000001L),
    1U,
  )
  assert_eq(
    @native_transport.moq_code_to_application_error_code(-1L),
    0xffffffffU,
  )
}
