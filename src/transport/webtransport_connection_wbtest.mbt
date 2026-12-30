///|
test "webtransport error codes map to the http3 range" {
  for code in [0L, 1L, 29L, 30L, 255L, 0xffffffffL] {
    let wire = wt_h3_error_code_from_moq_code(code)
    assert_eq(wt_moq_code_from_h3_wire_code(wire.reinterpret_as_uint64()), code)
  }
  let zero_wire = wt_h3_error_code_from_moq_code(0L)
  assert_eq(wt_h3_error_code_from_moq_code(0x100000000L), zero_wire)
  assert_eq(
    wt_h3_error_code_from_moq_code(-1L),
    wt_h3_error_code_from_moq_code(0xffffffffL),
  )
  assert_eq(wt_moq_code_from_h3_wire_code(0x1UL), 0L)
}

///|
test "webtransport direction conversion is symmetric" {
  for direction in [Unidirectional, Bidirectional] {
    let h3 = wt_h3_direction_from_transport(direction)
    assert_eq(wt_direction_from_h3(h3), direction)
  }
}

///|
test "webtransport connect rejects an invalid port before networking" {
  let rejected = try {
    ignore(WebTransportConnection::connect_with_trust("127.0.0.1", 0))
    false
  } catch {
    TransportError(_) => true
    _ => false
  }
  assert_true(rejected)
}
