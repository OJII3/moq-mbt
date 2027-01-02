///|
fn append_bytes_into(output : Array[Byte], bytes : Bytes) -> Unit {
  for index in 0..<bytes.length() {
    output.push(bytes[index])
  }
}

///|
fn encode_quic_varint_infallible(value : UInt64) -> Bytes {
  match encode_quic_varint(value) {
    Ok(encoded) => encoded
    Err(_) => abort("QUIC varint value exceeds 2^62 - 1")
  }
}

///|
fn append_varint_into(output : Array[Byte], value : UInt64) -> Unit {
  append_bytes_into(output, encode_quic_varint_infallible(value))
}

///|
fn quic_varint_length(value : UInt64) -> Int32 {
  if value <= 0x3fUL {
    1
  } else if value <= 0x3fffUL {
    2
  } else if value <= 0x3fffffffUL {
    4
  } else {
    8
  }
}

///|
/// Write the shortest QUIC varint encoding of `value` into `output` starting at
/// `offset` and return the offset just past it.
fn write_quic_varint_at(
  output : FixedArray[Byte],
  offset : Int32,
  value : UInt64,
) -> Int32 {
  if value > 0x3fffffffffffffffUL {
    abort("QUIC varint value exceeds 2^62 - 1")
  }
  if value <= 0x3fUL {
    output[offset] = value.to_byte()
    offset + 1
  } else if value <= 0x3fffUL {
    output[offset] = (0x40UL | (value >> 8)).to_byte()
    output[offset + 1] = (value & 0xffUL).to_byte()
    offset + 2
  } else if value <= 0x3fffffffUL {
    output[offset] = (0x80UL | (value >> 24)).to_byte()
    output[offset + 1] = ((value >> 16) & 0xffUL).to_byte()
    output[offset + 2] = ((value >> 8) & 0xffUL).to_byte()
    output[offset + 3] = (value & 0xffUL).to_byte()
    offset + 4
  } else {
    output[offset] = (0xc0UL | (value >> 56)).to_byte()
    output[offset + 1] = ((value >> 48) & 0xffUL).to_byte()
    output[offset + 2] = ((value >> 40) & 0xffUL).to_byte()
    output[offset + 3] = ((value >> 32) & 0xffUL).to_byte()
    output[offset + 4] = ((value >> 24) & 0xffUL).to_byte()
    output[offset + 5] = ((value >> 16) & 0xffUL).to_byte()
    output[offset + 6] = ((value >> 8) & 0xffUL).to_byte()
    output[offset + 7] = (value & 0xffUL).to_byte()
    offset + 8
  }
}

///|
fn http3_frame_bytes(frame_type : UInt64, payload : Bytes) -> Bytes {
  let type_length = quic_varint_length(frame_type)
  let payload_length = payload.length().to_uint64()
  let length_length = quic_varint_length(payload_length)
  let output = FixedArray::make(
    type_length + length_length + payload.length(),
    (0 : Byte),
  )
  let mut offset = write_quic_varint_at(output, 0, frame_type)
  offset = write_quic_varint_at(output, offset, payload_length)
  output.blit_from_bytes(offset, payload, 0, payload.length())
  Bytes::from_array(output)
}

///|
#warnings("-missing_doc")
pub fn http3_data_frame(payload : Bytes) -> Bytes {
  http3_frame_bytes(h3_frame_data, payload)
}

///|
/// Error returned when a WebTransport frame or datagram prefix cannot be
/// encoded from the supplied identifier.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum WebTransportFrameError {
  /// The WebTransport session ID is negative.
  NegativeSessionId
  /// The HTTP/3 stream ID is negative.
  NegativeStreamId
  /// The identifier exceeds the largest QUIC varint value (2^62 - 1).
  VarintOutOfRange
}

///|
/// A user-facing description of the frame encoding error.
pub fn WebTransportFrameError::message(self : WebTransportFrameError) -> String {
  match self {
    NegativeSessionId => "WebTransport session ID must be non-negative"
    NegativeStreamId => "stream ID must be non-negative"
    VarintOutOfRange => "QUIC varint value exceeds 2^62 - 1"
  }
}

///|
pub impl Show for WebTransportFrameError with fn output(self, logger) {
  logger.write_string(self.message())
}

///|
pub extend WebTransportFrameError with Show::{output}

///|
pub extend WebTransportFrameError with Show::{to_string}

///|
fn encode_webtransport_stream_preamble(
  signal : UInt64,
  session_id : Int64,
) -> Result[Bytes, WebTransportFrameError] {
  if session_id < 0L {
    return Err(NegativeSessionId)
  }
  let value = session_id.reinterpret_as_uint64()
  if value > 0x3fffffffffffffffUL {
    return Err(VarintOutOfRange)
  }
  let output = FixedArray::make(
    quic_varint_length(signal) + quic_varint_length(value),
    (0 : Byte),
  )
  let offset = write_quic_varint_at(output, 0, signal)
  let _ = write_quic_varint_at(output, offset, value)
  Ok(Bytes::from_array(output))
}

///|
/// WebTransport unidirectional data stream preamble: stream type 0x54 followed
/// by `session_id` (draft-02 §4.1). Returns `Err(NegativeSessionId)` when
/// `session_id` is negative and `Err(VarintOutOfRange)` when it exceeds
/// 2^62 - 1.
pub fn webtransport_uni_preamble(
  session_id : Int64,
) -> Result[Bytes, WebTransportFrameError] {
  encode_webtransport_stream_preamble(h3_stream_webtransport, session_id)
}

///|
/// WebTransport bidirectional data stream preamble: signal 0x41 followed by
/// `session_id` (draft-02 §4.1). Returns `Err(NegativeSessionId)` when
/// `session_id` is negative and `Err(VarintOutOfRange)` when it exceeds
/// 2^62 - 1.
pub fn webtransport_bidi_preamble(
  session_id : Int64,
) -> Result[Bytes, WebTransportFrameError] {
  encode_webtransport_stream_preamble(h3_signal_webtransport_bidi, session_id)
}

///|
/// HTTP Datagram payload prefix for a CONNECT stream: the Quarter Stream ID
/// varint (`stream_id / 4`, RFC 9297). Returns `Err(NegativeStreamId)` when
/// `stream_id` is negative; `VarintOutOfRange` is retained defensively but
/// cannot occur for a non-negative `Int64` stream ID.
pub fn http_datagram_prefix(
  stream_id : Int64,
) -> Result[Bytes, WebTransportFrameError] {
  if stream_id < 0L {
    return Err(NegativeStreamId)
  }
  let value = (stream_id / 4L).reinterpret_as_uint64()
  if value > 0x3fffffffffffffffUL {
    return Err(VarintOutOfRange)
  }
  let output = FixedArray::make(quic_varint_length(value), (0 : Byte))
  let _ = write_quic_varint_at(output, 0, value)
  Ok(Bytes::from_array(output))
}

///|
/// Build a CLOSE_WEBTRANSPORT_SESSION capsule (type 0x2843, draft-02) with a
/// 4-byte big-endian error code and UTF-8 reason. A longer reason is truncated
/// to `max_close_reason_bytes` on a UTF-8 character boundary.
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
  let payload_length = (4 + reason_length).to_uint64()
  let output = FixedArray::make(
    quic_varint_length(webtransport_close_session_capsule) +
    quic_varint_length(payload_length) +
    4 +
    reason_length,
    (0 : Byte),
  )
  let mut offset = write_quic_varint_at(
    output, 0, webtransport_close_session_capsule,
  )
  offset = write_quic_varint_at(output, offset, payload_length)
  output[offset] = ((error_code >> 24) & 0xffU).reinterpret_as_int().to_byte()
  output[offset + 1] = ((error_code >> 16) & 0xffU)
    .reinterpret_as_int()
    .to_byte()
  output[offset + 2] = ((error_code >> 8) & 0xffU)
    .reinterpret_as_int()
    .to_byte()
  output[offset + 3] = (error_code & 0xffU).reinterpret_as_int().to_byte()
  output.blit_from_bytes(offset + 4, reason_bytes, 0, reason_length)
  Bytes::from_array(output)
}

///|
#warnings("-missing_doc")
pub fn close_webtransport_data_frame(
  error_code : UInt32,
  reason : String,
) -> Bytes {
  http3_data_frame(close_webtransport_capsule(error_code, reason))
}
