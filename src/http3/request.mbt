///|
/// Decode CONNECT request fields. Returns `None` when `wt-available-protocols`
/// is malformed.
fn decode_request(fields : Array[(String, String)]) -> Request? {
  let mut http_method = ""
  let mut scheme = ""
  let mut authority = ""
  let mut path = ""
  let mut protocol = ""
  let mut available_protocols : Array[String] = []
  let mut has_available_protocols = false
  for field in fields {
    let (name, value) = field
    match name {
      ":method" => http_method = value
      ":scheme" => scheme = value
      ":authority" => authority = value
      ":path" => path = value
      ":protocol" => protocol = value
      "wt-available-protocols" => {
        has_available_protocols = true
        match parse_sf_string_list(value) {
          Some(list) => available_protocols = list
          None => return None
        }
      }
      _ => ()
    }
  }
  Some({
    http_method,
    scheme,
    authority,
    path,
    protocol,
    available_protocols,
    has_available_protocols,
  })
}

///|
/// Whether the request's `wt-available-protocols` list contains `protocol`.
fn request_offers_protocol(req : Request, protocol : String) -> Bool {
  for offered in req.available_protocols {
    if offered == protocol {
      return true
    }
  }
  false
}

///|
/// Build response header fields. `protocol` is the selected WebTransport
/// subprotocol, quoted as a Structured Fields String.
fn response_header_fields(
  status : String,
  protocol : String?,
) -> Array[(String, String)] {
  let fields : Array[(String, String)] = [(":status", status)]
  match protocol {
    Some(selected) => {
      fields.push(("sec-webtransport-http3-draft", "draft02"))
      fields.push(("wt-protocol", "\"" + selected + "\""))
    }
    None => ()
  }
  fields
}

///|
/// Build an HTTP/3 HEADERS frame for the given response fields.
fn response_headers_frame(status : String, protocol : String?) -> Bytes {
  let section = encode_qpack_field_section(
    response_header_fields(status, protocol),
  )
  http3_frame_bytes(h3_frame_headers, section)
}
