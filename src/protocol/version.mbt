///|
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum Version {
  Draft22
}

///|
#warnings("-missing_doc")
pub fn alpn_for(version : Version) -> String {
  match version {
    Draft22 => "moqt-22"
  }
}

///|
#warnings("-missing_doc")
pub fn alpn_bytes_for(version : Version) -> Bytes {
  @utf8.encode(alpn_for(version))
}

///|
/// TLS ALPN identifier for HTTP/3, which carries WebTransport on the native
/// listener. MoQ over WebTransport is still selected by the `moqt-*`
/// subprotocol, so this identifier is independent of `Version`.
pub let http3_alpn : String = "h3"

///|
#warnings("-missing_doc")
pub fn http3_alpn_bytes() -> Bytes {
  @utf8.encode(http3_alpn)
}

///|
#warnings("-missing_doc")
pub let implementation_version : String = "0.11.0"

///|
#warnings("-missing_doc")
pub fn implementation_name(product : String) -> String {
  "\{product}/\{implementation_version}"
}

///|
#warnings("-missing_doc")
pub fn implementation_name_bytes(product : String) -> Bytes {
  @utf8.encode(implementation_name(product))
}

///|
/// Returns `None` for an identifier that does not name a supported version;
/// callers must treat that as a fatal negotiation failure.
pub fn version_from_alpn(alpn : String) -> Version? {
  match alpn {
    "moqt-22" => Some(Draft22)
    _ => None
  }
}

///|
/// Non-UTF-8 and unknown identifiers both return `None`.
pub fn version_from_alpn_bytes(alpn : Bytes) -> Version? {
  let text = @utf8.decode(alpn) catch { _ => return None }
  version_from_alpn(text)
}
