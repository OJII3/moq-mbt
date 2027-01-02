///|
priv struct ClientSettings {
  mut h3_datagram : Bool
  mut enable_webtransport : Bool
}

///|
/// HTTP/2 setting identifiers reserved by RFC 9114 §7.2.4.1.
fn is_reserved_http2_setting(id : UInt64) -> Bool {
  id >= 0x02UL && id <= 0x05UL
}

///|
fn parse_client_settings(payload : Bytes) -> ClientSettings? {
  let settings = ClientSettings::{
    h3_datagram: false,
    enable_webtransport: false,
  }
  let seen : Map[UInt64, Unit] = Map([])
  let mut pos = 0
  while pos < payload.length() {
    let id = match decode_quic_varint(payload, pos) {
      Some((value, next)) => {
        pos = next
        value
      }
      None => return None
    }
    let value = match decode_quic_varint(payload, pos) {
      Some((value, next)) => {
        pos = next
        value
      }
      None => return None
    }
    if is_reserved_http2_setting(id) {
      return None
    }
    if seen.contains(id) {
      return None
    }
    seen[id] = ()
    if id == h3_settings_enable_connect_protocol {
      if value > 1UL {
        return None
      }
    } else if id == h3_settings_h3_datagram {
      if value > 1UL {
        return None
      }
      settings.h3_datagram = value == 1UL
    } else if id == h3_settings_enable_webtransport {
      if value > 1UL {
        return None
      }
      settings.enable_webtransport = value == 1UL
    }
  }
  Some(settings)
}

///|
fn write_setting(
  output : FixedArray[Byte],
  offset : Int32,
  identifier : UInt64,
  value : UInt64,
) -> Int32 {
  let next = write_quic_varint_at(output, offset, identifier)
  write_quic_varint_at(output, next, value)
}

///|
fn server_settings_size() -> Int32 {
  quic_varint_length(h3_settings_qpack_max_table_capacity) +
  quic_varint_length(0UL) +
  quic_varint_length(h3_settings_qpack_blocked_streams) +
  quic_varint_length(0UL) +
  quic_varint_length(h3_settings_enable_connect_protocol) +
  quic_varint_length(1UL) +
  quic_varint_length(h3_settings_h3_datagram) +
  quic_varint_length(1UL) +
  quic_varint_length(h3_settings_enable_webtransport) +
  quic_varint_length(1UL)
}

///|
fn write_server_settings(output : FixedArray[Byte], offset : Int32) -> Int32 {
  let mut next = offset
  next = write_setting(output, next, h3_settings_qpack_max_table_capacity, 0UL)
  next = write_setting(output, next, h3_settings_qpack_blocked_streams, 0UL)
  next = write_setting(output, next, h3_settings_enable_connect_protocol, 1UL)
  next = write_setting(output, next, h3_settings_h3_datagram, 1UL)
  next = write_setting(output, next, h3_settings_enable_webtransport, 1UL)
  next
}

///|
/// Kept for whitebox tests that assert the SETTINGS payload bytes; production
/// control streams write the settings directly into their output buffer.
#warnings("-unused_value")
fn server_settings_payload() -> Bytes {
  let output = FixedArray::make(server_settings_size(), (0 : Byte))
  let _ = write_server_settings(output, 0)
  Bytes::from_array(output)
}

///|
fn settings_control_stream_bytes() -> Bytes {
  let payload_size = server_settings_size()
  let payload_length = payload_size.to_uint64()
  let output = FixedArray::make(
    quic_varint_length(h3_stream_control) +
    quic_varint_length(h3_frame_settings) +
    quic_varint_length(payload_length) +
    payload_size,
    (0 : Byte),
  )
  let mut offset = write_quic_varint_at(output, 0, h3_stream_control)
  offset = write_quic_varint_at(output, offset, h3_frame_settings)
  offset = write_quic_varint_at(output, offset, payload_length)
  let _ = write_server_settings(output, offset)
  Bytes::from_array(output)
}

///|
fn server_control_stream_bytes() -> Bytes {
  settings_control_stream_bytes()
}

///|
/// Client control stream (type 0x00) carrying the HTTP/3 SETTINGS frame.
fn client_control_stream_bytes() -> Bytes {
  settings_control_stream_bytes()
}
