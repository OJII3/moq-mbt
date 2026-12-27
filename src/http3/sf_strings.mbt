///|
/// Skip HTTP Structured Fields OWS (SP / HTAB) starting at `position`.
fn sf_skip_ows(bytes : Bytes, position : Int32) -> Int32 {
  let mut index = position
  while index < bytes.length() {
    let byte = bytes[index].to_int()
    if byte == 0x20 || byte == 0x09 {
      index += 1
    } else {
      break
    }
  }
  index
}

///|
/// Parse a Structured Fields list of Strings with optional parameters, as used
/// by `wt-available-protocols` (for example the MoQ ALPN). Parameters are
/// ignored. Returns `None` for malformed input.
fn parse_sf_string_list(value : String) -> Array[String]? {
  let bytes = @utf8.encode(value)
  let result : Array[String] = []
  let mut pos = 0
  let length = bytes.length()
  while true {
    pos = sf_skip_ows(bytes, pos)
    if pos >= length {
      break
    }
    if bytes[pos].to_int() != 0x22 {
      return None
    }
    pos += 1
    let string_bytes : Array[Byte] = []
    let mut closed = false
    while pos < length {
      let byte = bytes[pos].to_int()
      if byte == 0x22 {
        pos += 1
        closed = true
        break
      }
      if byte == 0x5c {
        pos += 1
        if pos >= length {
          return None
        }
        let escaped = bytes[pos].to_int()
        if escaped < 0x20 || escaped > 0x7e {
          return None
        }
        string_bytes.push(escaped.to_byte())
        pos += 1
      } else {
        if byte < 0x20 || byte > 0x7e {
          return None
        }
        string_bytes.push(byte.to_byte())
        pos += 1
      }
    }
    if !closed {
      return None
    }
    result.push(@utf8.decode_lossy(Bytes::from_array(string_bytes)))
    pos = sf_skip_ows(bytes, pos)
    // Skip parameters without interpreting them.
    while pos < length && bytes[pos].to_int() == 0x3b {
      pos += 1
      let mut in_string = false
      let mut escaped = false
      let mut progressed = false
      while pos < length {
        let byte = bytes[pos].to_int()
        if in_string {
          if escaped {
            escaped = false
            pos += 1
          } else if byte == 0x5c {
            escaped = true
            pos += 1
          } else if byte == 0x22 {
            in_string = false
            pos += 1
          } else {
            pos += 1
          }
        } else if byte == 0x22 {
          in_string = true
          pos += 1
        } else if byte == 0x3b || byte == 0x2c {
          break
        } else {
          pos += 1
        }
        progressed = true
      }
      if !progressed {
        return None
      }
      pos = sf_skip_ows(bytes, pos)
    }
    if pos >= length {
      break
    }
    if bytes[pos].to_int() != 0x2c {
      return None
    }
    pos += 1
  }
  Some(result)
}
