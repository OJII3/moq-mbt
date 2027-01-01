///|
test "native event and server status contracts are unique and bounded" {
  let codes = NativeEventCodes::new()
  let values = codes.values()
  assert_eq(values.length(), 17)
  assert_eq(codes.to_bytes().length(), values.length() * 4)
  for index, value in values {
    assert_true(value >= 1 && value <= 17)
    assert_eq(read_i32_le(codes.to_bytes(), index * 4), value)
    for other_index, other in values {
      if index != other_index {
        assert_true(value != other)
      }
    }
  }
  let purge = codes.purge_codes()
  assert_eq(purge.length() / 4, 7)
  for index in 0..<(purge.length() / 4) {
    let code = read_i32_le(purge, index * 4)
    assert_true(values.contains(code))
    assert_true(code != codes.connection_connected)
    assert_true(code != codes.connection_peer_stream_started)
  }
  let status = ServerStatusCodes::new()
  let status_bytes = status.to_bytes()
  assert_eq(status_bytes.length(), 19 * 4)
  assert_eq(read_i32_le(status_bytes, 0), 0)
  assert_eq(read_i32_le(status_bytes, 4), status.cert_missing)
  assert_eq(status.cert_missing, 1)
  assert_eq(status.invalid_argument, 18)
}

///|
test "native scalar contracts match the generated tables" {
  assert_eq(file_status_ok, 0)
  assert_eq(file_status_open, 1)
  assert_eq(file_status_stat, 2)
  assert_eq(file_status_not_regular, 3)
  assert_eq(file_status_too_large, 4)
  assert_eq(file_status_read, 5)
  assert_eq(file_status_out_of_memory, 6)
  assert_eq(file_status_write, 7)
  assert_eq(tcp_status_ok, 0)
  assert_eq(tcp_status_resolve, 1)
  assert_eq(tcp_status_bind, 2)
  assert_eq(tcp_io_again, -1)
  assert_eq(tcp_io_error, -2)
  assert_eq(tcp_io_read_closed, 0)
  assert_eq(credential_mode_system, 0)
  assert_eq(credential_mode_roots, 1)
  assert_eq(credential_mode_fingerprints, 2)
  assert_eq(credential_mode_insecure, 3)
  assert_eq(credential_mode_roots_deferred, 4)
  assert_eq(native_send_aborted_status, -2147483648)
  assert_eq(datagram_send_state_sent_code, 1)
  assert_eq(datagram_send_state_lost_suspect_code, 2)
  assert_eq(datagram_send_state_lost_discarded_code, 3)
  assert_eq(datagram_send_state_acknowledged_code, 4)
  assert_eq(datagram_send_state_acknowledged_spurious_code, 5)
  assert_eq(datagram_send_state_canceled_code, 6)
  assert_eq(datagram_send_state_from_code(1), Sent)
  assert_eq(datagram_send_state_from_code(6), Canceled)
  assert_eq(datagram_send_state_from_code(9), Unknown(9))
}
