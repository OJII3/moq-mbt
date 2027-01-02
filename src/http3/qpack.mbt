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
let qpack_static_table_length : Int32 = 99

///|
/// `prefix_bits` is the number of low bits of the first byte available for the
/// value.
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
/// Exact encoded length of a QPACK prefix integer, including its first byte.
fn qpack_prefix_int_length(value : UInt64, prefix_bits : Int32) -> Int32 {
  let mask = (1 << prefix_bits) - 1
  if value < mask.to_uint64() {
    return 1
  }
  let mut remaining = value - mask.to_uint64()
  let mut length = 2
  while remaining >= 128UL {
    remaining = remaining >> 7
    length += 1
  }
  length
}

///|
/// Write a QPACK prefix integer into `output` at `offset` and return the next
/// offset. The caller must have reserved the exact encoded length.
fn qpack_write_prefix_int_at(
  output : FixedArray[Byte],
  offset : Int32,
  value : UInt64,
  prefix_bits : Int32,
  first_byte_flags : Int32,
) -> Int32 {
  let mask = (1 << prefix_bits) - 1
  if value < mask.to_uint64() {
    output[offset] = (first_byte_flags | value.to_int()).to_byte()
    return offset + 1
  }
  output[offset] = (first_byte_flags | mask).to_byte()
  let mut pos = offset + 1
  let mut remaining = value - mask.to_uint64()
  while remaining >= 128UL {
    output[pos] = ((remaining & 0x7fUL) | 0x80UL).to_byte()
    pos += 1
    remaining = remaining >> 7
  }
  output[pos] = remaining.to_byte()
  pos + 1
}

///|
fn utf8_decode_strict(bytes : Bytes) -> String? {
  let text = @utf8.decode(bytes) catch { _ => return None }
  Some(text)
}

///|
fn qpack_static_entry(index : UInt64) -> (String, String)? {
  if index < qpack_static_table_length.to_uint64() {
    Some(qpack_static_table[index.to_int()])
  } else {
    None
  }
}

///|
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
  let raw = input[next:end]
  if huffman {
    match huffman_decode_view(raw) {
      Some(decoded) => Some((decoded, end))
      None => None
    }
  } else {
    Some((raw.to_owned(), end))
  }
}

///|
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
      let raw_name = input[pos:name_end]
      pos = name_end
      let name_bytes = if huffman_name {
        match huffman_decode_view(raw_name) {
          Some(decoded) => decoded
          None => return None
        }
      } else {
        raw_name.to_owned()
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
      return None
    }
  }
  Some(fields)
}

///|
fn encode_qpack_field_section(fields : Array[(String, String)]) -> Bytes {
  let encoded : Array[(Bytes, Bytes)] = []
  let mut size = 2
  for name_and_value in fields {
    let (name, value) = name_and_value
    let name_bytes = @utf8.encode(name)
    let value_bytes = @utf8.encode(value)
    size += qpack_prefix_int_length(name_bytes.length().to_uint64(), 3) +
      name_bytes.length() +
      qpack_prefix_int_length(value_bytes.length().to_uint64(), 7) +
      value_bytes.length()
    encoded.push((name_bytes, value_bytes))
  }
  let output = FixedArray::make(size, (0 : Byte))
  output[0] = (0 : Byte)
  output[1] = (0 : Byte)
  let mut offset = 2
  for name_and_value in encoded {
    let (name_bytes, value_bytes) = name_and_value
    offset = qpack_write_prefix_int_at(
      output,
      offset,
      name_bytes.length().to_uint64(),
      3,
      0x20,
    )
    output.blit_from_bytes(offset, name_bytes, 0, name_bytes.length())
    offset += name_bytes.length()
    offset = qpack_write_prefix_int_at(
      output,
      offset,
      value_bytes.length().to_uint64(),
      7,
      0,
    )
    output.blit_from_bytes(offset, value_bytes, 0, value_bytes.length())
    offset += value_bytes.length()
  }
  Bytes::from_array(output)
}
