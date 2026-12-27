///|
/// QPACK static table from RFC 9204 Appendix A, in index order.
let qpack_static_table : FixedArray[(String, String)] = FixedArray::from_array([
  (":authority", ""),
  (":path", "/"),
  ("age", "0"),
  ("content-disposition", ""),
  ("content-length", "0"),
  ("cookie", ""),
  ("date", ""),
  ("etag", ""),
  ("if-modified-since", ""),
  ("if-none-match", ""),
  ("last-modified", ""),
  ("link", ""),
  ("location", ""),
  ("referer", ""),
  ("set-cookie", ""),
  (":method", "CONNECT"),
  (":method", "DELETE"),
  (":method", "GET"),
  (":method", "HEAD"),
  (":method", "OPTIONS"),
  (":method", "POST"),
  (":method", "PUT"),
  (":scheme", "http"),
  (":scheme", "https"),
  (":status", "103"),
  (":status", "200"),
  (":status", "304"),
  (":status", "404"),
  (":status", "503"),
  ("accept", "*/*"),
  ("accept", "application/dns-message"),
  ("accept-encoding", "gzip, deflate, br"),
  ("accept-ranges", "bytes"),
  ("access-control-allow-headers", "cache-control"),
  ("access-control-allow-headers", "content-type"),
  ("access-control-allow-origin", "*"),
  ("cache-control", "max-age=0"),
  ("cache-control", "max-age=2592000"),
  ("cache-control", "max-age=604800"),
  ("cache-control", "no-cache"),
  ("cache-control", "no-store"),
  ("cache-control", "public, max-age=31536000"),
  ("content-encoding", "br"),
  ("content-encoding", "gzip"),
  ("content-type", "application/dns-message"),
  ("content-type", "application/javascript"),
  ("content-type", "application/json"),
  ("content-type", "application/x-www-form-urlencoded"),
  ("content-type", "image/gif"),
  ("content-type", "image/jpeg"),
  ("content-type", "image/png"),
  ("content-type", "text/css"),
  ("content-type", "text/html; charset=utf-8"),
  ("content-type", "text/plain"),
  ("content-type", "text/plain;charset=utf-8"),
  ("range", "bytes=0-"),
  ("strict-transport-security", "max-age=31536000"),
  ("strict-transport-security", "max-age=31536000; includesubdomains"),
  ("strict-transport-security", "max-age=31536000; includesubdomains; preload"),
  ("vary", "accept-encoding"),
  ("vary", "origin"),
  ("x-content-type-options", "nosniff"),
  ("x-xss-protection", "1; mode=block"),
  (":status", "100"),
  (":status", "204"),
  (":status", "206"),
  (":status", "302"),
  (":status", "400"),
  (":status", "403"),
  (":status", "421"),
  (":status", "425"),
  (":status", "500"),
  ("accept-language", ""),
  ("access-control-allow-credentials", "FALSE"),
  ("access-control-allow-credentials", "TRUE"),
  ("access-control-allow-headers", "*"),
  ("access-control-allow-methods", "get"),
  ("access-control-allow-methods", "get, post, options"),
  ("access-control-allow-methods", "options"),
  ("access-control-expose-headers", "content-length"),
  ("access-control-request-headers", "content-type"),
  ("access-control-request-method", "get"),
  ("access-control-request-method", "post"),
  ("alt-svc", "clear"),
  ("authorization", ""),
  (
    "content-security-policy", "script-src 'none'; object-src 'none'; base-uri 'none'",
  ),
  ("early-data", "1"),
  ("expect-ct", ""),
  ("forwarded", ""),
  ("if-range", ""),
  ("origin", ""),
  ("purpose", "prefetch"),
  ("server", ""),
  ("timing-allow-origin", "*"),
  ("upgrade-insecure-requests", "1"),
  ("user-agent", ""),
  ("x-forwarded-for", ""),
  ("x-frame-options", "deny"),
  ("x-frame-options", "sameorigin"),
])

///|
/// Number of entries in the QPACK static table.
let qpack_static_table_length : Int32 = 99

///|
/// Decode a QPACK prefixed integer. `prefix_bits` is the number of low bits of
/// the first byte available for the value.
fn qpack_decode_prefix_int(
  input : Bytes,
  offset : Int32,
  prefix_bits : Int32,
) -> (UInt64, Int32)? {
  if offset < 0 || offset >= input.length() {
    return None
  }
  let first = input[offset].to_int()
  let mask = (1 << prefix_bits) - 1
  let low = first & mask
  if low < mask {
    return Some((low.to_uint64(), offset + 1))
  }
  let mut value = mask.to_uint64()
  let mut pos = offset + 1
  let mut shift = 0
  while true {
    if pos >= input.length() || shift > 56 {
      return None
    }
    let byte = input[pos].to_int()
    pos += 1
    value = value + ((byte & 0x7f).to_uint64() << shift)
    if (byte & 0x80) == 0 {
      return Some((value, pos))
    }
    shift += 7
  }
  None
}

///|
/// Append a QPACK prefixed integer with high flag bits `high_bits` ORed into
/// the first byte.
fn qpack_encode_prefix_int_into(
  output : Array[Byte],
  value : UInt64,
  prefix_bits : Int32,
  high_bits : Int32,
) -> Unit {
  let mask = (1 << prefix_bits) - 1
  if value < mask.to_uint64() {
    output.push((high_bits | value.to_int()).to_byte())
    return
  }
  output.push((high_bits | mask).to_byte())
  let mut remaining = value - mask.to_uint64()
  while remaining >= 128UL {
    output.push(((remaining & 0x7fUL) | 0x80UL).to_byte())
    remaining = remaining >> 7
  }
  output.push(remaining.to_byte())
}

///|
/// Strictly decode bytes as UTF-8 for a header field name or value.
fn utf8_decode_strict(bytes : Bytes) -> String? {
  let text = @utf8.decode(bytes) catch { _ => return None }
  Some(text)
}

///|
/// Look up a QPACK static table entry by index.
fn qpack_static_entry(index : UInt64) -> (String, String)? {
  if index < qpack_static_table_length.to_uint64() {
    Some(qpack_static_table[index.to_int()])
  } else {
    None
  }
}

///|
/// Decode a QPACK string literal (Huffman bit plus 7-bit length prefix).
fn qpack_decode_string(input : Bytes, offset : Int32) -> (Bytes, Int32)? {
  if offset < 0 || offset >= input.length() {
    return None
  }
  let huffman = (input[offset].to_int() & 0x80) != 0
  let (length, next) = match qpack_decode_prefix_int(input, offset, 7) {
    Some(pair) => pair
    None => return None
  }
  if length > (input.length() - next).to_uint64() {
    return None
  }
  let end = next + length.to_int()
  let raw = input[next:end].to_owned()
  if huffman {
    match huffman_decode(raw) {
      Some(decoded) => Some((decoded, end))
      None => None
    }
  } else {
    Some((raw, end))
  }
}

///|
/// Decode a QPACK field section into header name/value pairs.
///
/// The server advertises a zero-capacity dynamic table, so any dynamic table
/// reference (non-zero Required Insert Count, a dynamic base, or a dynamic
/// index) is rejected with `None`.
fn decode_qpack_field_section(input : Bytes) -> Array[(String, String)]? {
  let mut pos = 0
  let ric = match qpack_decode_prefix_int(input, pos, 8) {
    Some((value, next)) => {
      pos = next
      value
    }
    None => return None
  }
  if ric != 0UL || pos >= input.length() {
    return None
  }
  let sign = (input[pos].to_int() & 0x80) != 0
  let delta = match qpack_decode_prefix_int(input, pos, 7) {
    Some((value, next)) => {
      pos = next
      value
    }
    None => return None
  }
  if sign || delta != 0UL {
    return None
  }
  let fields : Array[(String, String)] = []
  while pos < input.length() {
    let first = input[pos].to_int()
    if (first & 0x80) != 0 {
      let is_static = (first & 0x40) != 0
      if !is_static {
        return None
      }
      let index = match qpack_decode_prefix_int(input, pos, 6) {
        Some((value, next)) => {
          pos = next
          value
        }
        None => return None
      }
      match qpack_static_entry(index) {
        Some(entry) => fields.push(entry)
        None => return None
      }
    } else if (first & 0xc0) == 0x40 {
      let is_static = (first & 0x10) != 0
      if !is_static {
        return None
      }
      let index = match qpack_decode_prefix_int(input, pos, 4) {
        Some((value, next)) => {
          pos = next
          value
        }
        None => return None
      }
      let name = match qpack_static_entry(index) {
        Some((name, _)) => name
        None => return None
      }
      let value = match qpack_decode_string(input, pos) {
        Some((bytes, next)) => {
          pos = next
          match utf8_decode_strict(bytes) {
            Some(text) => text
            None => return None
          }
        }
        None => return None
      }
      fields.push((name, value))
    } else if (first & 0xe0) == 0x20 {
      let huffman_name = (first & 0x08) != 0
      let name_length = match qpack_decode_prefix_int(input, pos, 3) {
        Some((value, next)) => {
          pos = next
          value
        }
        None => return None
      }
      if name_length > (input.length() - pos).to_uint64() {
        return None
      }
      let name_end = pos + name_length.to_int()
      let raw_name = input[pos:name_end].to_owned()
      pos = name_end
      let name_bytes = if huffman_name {
        match huffman_decode(raw_name) {
          Some(decoded) => decoded
          None => return None
        }
      } else {
        raw_name
      }
      let name = match utf8_decode_strict(name_bytes) {
        Some(text) => text
        None => return None
      }
      let value = match qpack_decode_string(input, pos) {
        Some((bytes, next)) => {
          pos = next
          match utf8_decode_strict(bytes) {
            Some(text) => text
            None => return None
          }
        }
        None => return None
      }
      fields.push((name, value))
    } else {
      // Indexed Field Line With Post-Base Index or a literal with a post-base
      // name reference: both require the dynamic table.
      return None
    }
  }
  Some(fields)
}

///|
/// Encode a field section with an empty dynamic table.
///
/// The prefix is Required Insert Count 0 and Delta Base 0; every field is a
/// literal field line with a literal name and no Huffman coding.
fn encode_qpack_field_section(fields : Array[(String, String)]) -> Bytes {
  let output : Array[Byte] = []
  output.push((0 : Byte))
  output.push((0 : Byte))
  for name_and_value in fields {
    let (name, value) = name_and_value
    let name_bytes = @utf8.encode(name)
    qpack_encode_prefix_int_into(
      output,
      name_bytes.length().to_uint64(),
      3,
      0x20,
    )
    for index in 0..<name_bytes.length() {
      output.push(name_bytes[index])
    }
    let value_bytes = @utf8.encode(value)
    qpack_encode_prefix_int_into(output, value_bytes.length().to_uint64(), 7, 0)
    for index in 0..<value_bytes.length() {
      output.push(value_bytes[index])
    }
  }
  Bytes::from_array(output)
}
