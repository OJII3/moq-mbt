///|
test "webtransport stream preambles" {
  assert_eq(@http3.webtransport_uni_preamble(0L).unwrap(), b"\x40\x54\x00")
  assert_eq(@http3.webtransport_bidi_preamble(0L).unwrap(), b"\x40\x41\x00")
  let uni = @http3.webtransport_uni_preamble(1000L).unwrap()
  let (stream_type, after_type) = @http3.decode_quic_varint(uni, 0).unwrap()
  assert_eq(stream_type, 0x54UL)
  assert_eq(
    @http3.decode_quic_varint(uni, after_type),
    Some((1000UL, uni.length())),
  )
  let bidi = @http3.webtransport_bidi_preamble(1000L).unwrap()
  let (signal, after_signal) = @http3.decode_quic_varint(bidi, 0).unwrap()
  assert_eq(signal, 0x41UL)
  assert_eq(
    @http3.decode_quic_varint(bidi, after_signal),
    Some((1000UL, bidi.length())),
  )
}

///|
test "http datagram prefix uses quarter stream id" {
  assert_eq(@http3.http_datagram_prefix(0L).unwrap(), b"\x00")
  assert_eq(@http3.http_datagram_prefix(4L).unwrap(), b"\x01")
  assert_eq(@http3.http_datagram_prefix(400L).unwrap(), b"\x40\x64")
  assert_eq(@http3.http_datagram_prefix(8L).unwrap(), b"\x02")
}

///|
test "webtransport preambles reject invalid session ids" {
  assert_eq(@http3.webtransport_uni_preamble(-1L), Err(NegativeSessionId))
  assert_eq(@http3.webtransport_bidi_preamble(-1L), Err(NegativeSessionId))
  let max = 0x3fffffffffffffffL
  assert_eq(@http3.webtransport_uni_preamble(max + 1L), Err(VarintOutOfRange))
  assert_eq(@http3.webtransport_bidi_preamble(max + 1L), Err(VarintOutOfRange))
  assert_eq(
    @http3.webtransport_uni_preamble(0x7fffffffffffffffL),
    Err(VarintOutOfRange),
  )
  assert_eq(
    @http3.webtransport_bidi_preamble(0x7fffffffffffffffL),
    Err(VarintOutOfRange),
  )
  assert_eq(@http3.webtransport_uni_preamble(max).unwrap().length(), 10)
  assert_eq(@http3.webtransport_bidi_preamble(max).unwrap().length(), 10)
}

///|
test "http datagram prefix rejects negative stream ids" {
  assert_eq(@http3.http_datagram_prefix(-1L), Err(NegativeStreamId))
  assert_eq(@http3.http_datagram_prefix(-4L), Err(NegativeStreamId))
  assert_eq(
    @http3.http_datagram_prefix(0x7fffffffffffffffL).unwrap(),
    @http3.encode_quic_varint(0x1fffffffffffffffUL).unwrap(),
  )
}

///|
test "webtransport frame error messages and show" {
  assert_eq(
    @http3.NegativeSessionId.message(),
    "WebTransport session ID must be non-negative",
  )
  assert_eq(@http3.NegativeStreamId.message(), "stream ID must be non-negative")
  assert_eq(
    @http3.VarintOutOfRange.message(),
    "QUIC varint value exceeds 2^62 - 1",
  )
  let errors : Array[@http3.WebTransportFrameError] = [
    NegativeSessionId,
    NegativeStreamId,
    VarintOutOfRange,
  ]
  for error in errors {
    assert_eq(error.to_string(), error.message())
  }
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
  let decoded = @utf8.decode(reason_bytes)
  assert_eq(decoded, "あ".repeat(341))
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
  assert_eq(@http3.http3_error_to_webtransport(0x52e4a40fa8daUL), None)
  assert_eq(@http3.http3_error_to_webtransport(0x52e5ac983163UL), None)
  assert_eq(@http3.http3_error_to_webtransport(0x52e4a40fa8f9UL), None)
  assert_eq(@http3.http3_error_to_webtransport(0x52e5ac983152UL), None)
  assert_eq(@http3.http3_error_to_webtransport(0x52e4a40fa918UL), None)
}

///|
test "http3 data frame matches shortest varint encoding across widths" {
  for length in [0, 1, 63, 64, 16383, 16384] {
    let payload = Bytes::make(length, 0x5a)
    let expected = @http3.encode_quic_varint(0UL).unwrap() +
      @http3.encode_quic_varint(length.to_uint64()).unwrap() +
      payload
    assert_eq(@http3.http3_data_frame(payload), expected)
  }
}

///|
test "webtransport preambles match shortest varint encoding across widths" {
  let ids = [0L, 63L, 64L, 16383L, 16384L, 1073741823L, 1073741824L]
  for session_id in ids {
    let encoded_id = @http3.encode_quic_varint(
      session_id.reinterpret_as_uint64(),
    ).unwrap()
    assert_eq(
      @http3.webtransport_uni_preamble(session_id).unwrap(),
      @http3.encode_quic_varint(0x54UL).unwrap() + encoded_id,
    )
    assert_eq(
      @http3.webtransport_bidi_preamble(session_id).unwrap(),
      @http3.encode_quic_varint(0x41UL).unwrap() + encoded_id,
    )
  }
  let max = 0x3fffffffffffffffL
  let encoded_max = @http3.encode_quic_varint(0x3fffffffffffffffUL).unwrap()
  assert_eq(
    @http3.webtransport_uni_preamble(max).unwrap(),
    @http3.encode_quic_varint(0x54UL).unwrap() + encoded_max,
  )
  assert_eq(
    @http3.webtransport_bidi_preamble(max).unwrap(),
    @http3.encode_quic_varint(0x41UL).unwrap() + encoded_max,
  )
}

///|
test "datagram prefix matches shortest varint encoding across widths" {
  for stream_id in [0L, 4L, 252L, 256L, 65532L, 65536L] {
    let expected = @http3.encode_quic_varint(
      (stream_id / 4L).reinterpret_as_uint64(),
    ).unwrap()
    assert_eq(@http3.http_datagram_prefix(stream_id).unwrap(), expected)
  }
}
