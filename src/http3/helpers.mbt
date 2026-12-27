///|
/// Append every byte of `bytes` to `output`.
fn append_bytes_into(output : Array[Byte], bytes : Bytes) -> Unit {
  for index in 0..<bytes.length() {
    output.push(bytes[index])
  }
}

///|
/// Append a QUIC variable-length integer to `output`.
fn append_varint_into(output : Array[Byte], value : UInt64) -> Unit {
  let encoded = encode_quic_varint(value)
  append_bytes_into(output, encoded)
}

///|
/// Build an HTTP/3 frame with `frame_type` and `payload`.
fn http3_frame_bytes(frame_type : UInt64, payload : Bytes) -> Bytes {
  let output : Array[Byte] = []
  append_varint_into(output, frame_type)
  append_varint_into(output, payload.length().to_uint64())
  append_bytes_into(output, payload)
  Bytes::from_array(output)
}

///|
/// Build a DATA frame (type 0x00) carrying `payload`.
///
/// The adapter uses this to wrap a CLOSE_WEBTRANSPORT_SESSION capsule when
/// closing a session.
pub fn http3_data_frame(payload : Bytes) -> Bytes {
  http3_frame_bytes(h3_frame_data, payload)
}

///|
/// Preamble of a WebTransport unidirectional data stream:
/// stream type 0x54 followed by `session_id`.
pub fn webtransport_uni_preamble(session_id : Int64) -> Bytes {
  if session_id < 0L {
    abort("WebTransport session ID must be non-negative")
  }
  let output : Array[Byte] = []
  append_varint_into(output, h3_stream_webtransport)
  append_varint_into(output, session_id.reinterpret_as_uint64())
  Bytes::from_array(output)
}

///|
/// Preamble of a WebTransport bidirectional data stream:
/// signal 0x41 followed by `session_id`.
pub fn webtransport_bidi_preamble(session_id : Int64) -> Bytes {
  if session_id < 0L {
    abort("WebTransport session ID must be non-negative")
  }
  let output : Array[Byte] = []
  append_varint_into(output, h3_signal_webtransport_bidi)
  append_varint_into(output, session_id.reinterpret_as_uint64())
  Bytes::from_array(output)
}

///|
/// HTTP Datagram payload prefix for a CONNECT stream: the Quarter Stream ID
/// varint (`stream_id / 4`). The WebTransport payload follows directly.
pub fn http_datagram_prefix(stream_id : Int64) -> Bytes {
  if stream_id < 0L {
    abort("stream ID must be non-negative")
  }
  encode_quic_varint((stream_id / 4L).reinterpret_as_uint64())
}

///|
/// Build a CLOSE_WEBTRANSPORT_SESSION capsule (type 0x2843) with a 4-byte
/// big-endian error code and UTF-8 reason. A longer reason is truncated to
/// `max_close_reason_bytes` on a UTF-8 character boundary.
///
/// This returns raw capsule bytes, not a DATA frame. Wrap it with
/// `http3_data_frame` (or use `close_webtransport_data_frame`) before
/// sending it on the CONNECT stream.
pub fn close_webtransport_capsule(
  error_code : UInt32,
  reason : String,
) -> Bytes {
  let reason_bytes = @utf8.encode(reason)
  let reason_length = if reason_bytes.length() > max_close_reason_bytes {
    let mut length = max_close_reason_bytes
    while length > 0 && (reason_bytes[length].to_int() & 0xc0) == 0x80 {
      length -= 1
    }
    length
  } else {
    reason_bytes.length()
  }
  let output : Array[Byte] = []
  append_varint_into(output, webtransport_close_session_capsule)
  append_varint_into(output, (4 + reason_length).to_uint64())
  output.push(((error_code >> 24) & 0xffU).reinterpret_as_int().to_byte())
  output.push(((error_code >> 16) & 0xffU).reinterpret_as_int().to_byte())
  output.push(((error_code >> 8) & 0xffU).reinterpret_as_int().to_byte())
  output.push((error_code & 0xffU).reinterpret_as_int().to_byte())
  for index in 0..<reason_length {
    output.push(reason_bytes[index])
  }
  Bytes::from_array(output)
}

///|
/// Build a DATA frame containing a CLOSE_WEBTRANSPORT_SESSION capsule. Send it
/// on the CONNECT stream followed by FIN.
pub fn close_webtransport_data_frame(
  error_code : UInt32,
  reason : String,
) -> Bytes {
  http3_data_frame(close_webtransport_capsule(error_code, reason))
}
