///|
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
fn request_offers_protocol(req : Request, protocol : String) -> Bool {
  for offered in req.available_protocols {
    if offered == protocol {
      return true
    }
  }
  false
}

///|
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
fn response_headers_frame(status : String, protocol : String?) -> Bytes {
  let section = encode_qpack_field_section(
    response_header_fields(status, protocol),
  )
  http3_frame_bytes(h3_frame_headers, section)
}

///|
priv struct Response {
  status : String
  has_wt_protocol : Bool
  wt_protocol : String?
  draft : String?
}

///|
fn decode_response(fields : Array[(String, String)]) -> Response? {
  let mut status = ""
  let mut has_wt_protocol = false
  let mut wt_protocol : String? = None
  let mut draft : String? = None
  for field in fields {
    let (name, value) = field
    match name {
      ":status" => status = value
      "wt-protocol" => {
        has_wt_protocol = true
        match parse_sf_string_list(value) {
          Some(list) if list.length() == 1 => wt_protocol = Some(list[0])
          _ => return None
        }
      }
      "sec-webtransport-http3-draft" => draft = Some(value)
      _ => ()
    }
  }
  Some({ status, has_wt_protocol, wt_protocol, draft, })
}

///|
/// Whether a response `:status` value is a 2xx success status.
fn http_status_is_success(status : String) -> Bool {
  let bytes = @utf8.encode(status)
  if bytes.length() != 3 {
    return false
  }
  let mut value = 0
  for byte in bytes {
    let code = byte.to_int()
    if code < 0x30 || code > 0x39 {
      return false
    }
    value = value * 10 + (code - 0x30)
  }
  value >= 200 && value <= 299
}

///|
fn connect_request_header_fields(
  authority : String,
  path : String,
  protocol : String,
) -> Array[(String, String)] {
  [
    (":method", "CONNECT"),
    (":scheme", "https"),
    (":authority", authority),
    (":path", path),
    (":protocol", "webtransport"),
    ("origin", "https://" + authority),
    ("sec-webtransport-http3-draft02", "1"),
    ("wt-available-protocols", "\"" + protocol + "\""),
  ]
}

///|
fn connect_request_headers_frame(
  authority : String,
  path : String,
  protocol : String,
) -> Bytes {
  let section = encode_qpack_field_section(
    connect_request_header_fields(authority, path, protocol),
  )
  http3_frame_bytes(h3_frame_headers, section)
}
