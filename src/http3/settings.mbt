///|
/// Parsed client SETTINGS (only fields the server core uses).
priv struct ClientSettings {
  mut h3_datagram : Bool
  mut enable_webtransport : Bool
}

///|
/// Parse a SETTINGS frame payload.
///
/// Duplicate identifiers, HTTP/2 setting identifiers (0x02..0x05), truncated
/// entries, and non-boolean values for boolean settings are rejected.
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
    if id >= 0x02UL && id <= 0x05UL {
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
/// SETTINGS payload advertised by the server. The dynamic QPACK table and
/// blocked streams are disabled; extended CONNECT, HTTP Datagrams, and
/// WebTransport draft-02 are enabled. Draft-07/draft-17 WebTransport settings
/// are intentionally not sent.
fn server_settings_payload() -> Bytes {
  let output : Array[Byte] = []
  let entries : Array[(UInt64, UInt64)] = [
    (h3_settings_qpack_max_table_capacity, 0UL),
    (h3_settings_qpack_blocked_streams, 0UL),
    (h3_settings_enable_connect_protocol, 1UL),
    (h3_settings_h3_datagram, 1UL),
    (h3_settings_enable_webtransport, 1UL),
  ]
  for entry in entries {
    let (identifier, value) = entry
    append_varint_into(output, identifier)
    append_varint_into(output, value)
  }
  Bytes::from_array(output)
}

///|
/// Server control stream bytes: stream type 0x00 followed by the SETTINGS
/// frame.
fn server_control_stream_bytes() -> Bytes {
  let output : Array[Byte] = []
  append_varint_into(output, h3_stream_control)
  let frame = http3_frame_bytes(h3_frame_settings, server_settings_payload())
  append_bytes_into(output, frame)
  Bytes::from_array(output)
}
