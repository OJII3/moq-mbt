///|
test "webtransport stream preambles" {
  assert_eq(@http3.webtransport_uni_preamble(0L), b"\x40\x54\x00")
  assert_eq(@http3.webtransport_bidi_preamble(0L), b"\x40\x41\x00")
  let uni = @http3.webtransport_uni_preamble(1000L)
  let (stream_type, after_type) = @http3.decode_quic_varint(uni, 0).unwrap()
  assert_eq(stream_type, 0x54UL)
  assert_eq(
    @http3.decode_quic_varint(uni, after_type),
    Some((1000UL, uni.length())),
  )
  let bidi = @http3.webtransport_bidi_preamble(1000L)
  let (signal, after_signal) = @http3.decode_quic_varint(bidi, 0).unwrap()
  assert_eq(signal, 0x41UL)
  assert_eq(
    @http3.decode_quic_varint(bidi, after_signal),
    Some((1000UL, bidi.length())),
  )
}

///|
test "http datagram prefix uses quarter stream id" {
  assert_eq(@http3.http_datagram_prefix(0L), b"\x00")
  assert_eq(@http3.http_datagram_prefix(4L), b"\x01")
  assert_eq(@http3.http_datagram_prefix(400L), b"\x40\x64")
  assert_eq(@http3.http_datagram_prefix(8L), b"\x02")
}

///|
test "close webtransport capsule encoding" {
  let capsule = @http3.close_webtransport_capsule(0x01020304U, "err")
  assert_eq(capsule, b"\x68\x43\x07\x01\x02\x03\x04err")
  let frame = @http3.http3_data_frame(capsule)
  assert_eq(frame[0].to_int(), 0x00)
  assert_eq(
    @http3.decode_quic_varint(frame, 1),
    Some((capsule.length().to_uint64(), 2)),
  )
  assert_eq(frame[2:].to_owned(), capsule)
  assert_eq(@http3.close_webtransport_data_frame(0x01020304U, "err"), frame)
}

///|
test "close webtransport capsule bounds reason" {
  let reason = "a".repeat(9000)
  let capsule = @http3.close_webtransport_capsule(7U, reason)
  let (length, offset) = @http3.decode_quic_varint(capsule, 2).unwrap()
  assert_eq(length, 1028UL)
  assert_eq(capsule.length(), offset + 1028)
  let frame = @http3.close_webtransport_data_frame(7U, reason)
  let (frame_length, frame_offset) = @http3.decode_quic_varint(frame, 1).unwrap()
  assert_eq(frame_length, capsule.length().to_uint64())
  assert_eq(frame.length(), frame_offset + capsule.length())
}

///|
test "close webtransport capsule truncates on a utf8 boundary" {
  let reason = "あ".repeat(3000)
  let capsule = @http3.close_webtransport_capsule(0U, reason)
  let (_, after_type) = @http3.decode_quic_varint(capsule, 0).unwrap()
  let (length, after_length) = @http3.decode_quic_varint(capsule, after_type).unwrap()
  assert_eq(length, 1027UL)
  let payload = capsule[after_length:].to_owned()
  assert_eq(payload.length(), 1027)
  let reason_bytes = payload[4:].to_owned()
  assert_eq(reason_bytes.length(), 1023)
  // Raises if the truncation split a multi-byte character.
  let _ = @utf8.decode(reason_bytes)
}

///|
test "webtransport error code mapping" {
  assert_eq(@http3.webtransport_error_to_http3(0U), 0x52e4a40fa8dbUL)
  assert_eq(@http3.webtransport_error_to_http3(29U), 0x52e4a40fa8f8UL)
  assert_eq(@http3.webtransport_error_to_http3(30U), 0x52e4a40fa8faUL)
  assert_eq(@http3.webtransport_error_to_http3(255U), 0x52e4a40fa9e2UL)
  assert_eq(@http3.webtransport_error_to_http3(0xffffffffU), 0x52e5ac983162UL)
  for code in [0U, 1U, 29U, 30U, 59U, 60U, 100U, 255U, 0xffffffffU] {
    let mapped = @http3.webtransport_error_to_http3(code)
    assert_eq(@http3.http3_error_to_webtransport(mapped), Some(code))
  }
  // Out of range.
  assert_eq(@http3.http3_error_to_webtransport(0x52e4a40fa8daUL), None)
  assert_eq(@http3.http3_error_to_webtransport(0x52e5ac983163UL), None)
  // HTTP/3 GREASE codepoints are not valid WebTransport application codes.
  assert_eq(@http3.http3_error_to_webtransport(0x52e4a40fa8f9UL), None)
  assert_eq(@http3.http3_error_to_webtransport(0x52e5ac983152UL), None)
  assert_eq(@http3.http3_error_to_webtransport(0x52e4a40fa918UL), None)
}
