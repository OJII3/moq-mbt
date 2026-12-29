///|
/// The transport selects the version before constructing a handshake.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum Version {
  Draft22
}

///|
/// WebTransport uses this string for protocol negotiation.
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
/// UTF-8 bytes of `http3_alpn` for the transport ALPN list.
pub fn http3_alpn_bytes() -> Bytes {
  @utf8.encode(http3_alpn)
}

///|
/// The implementation version reported in the MOQT_IMPLEMENTATION setup
/// option. Keep in sync with the `version` field in `moon.mod`.
pub let implementation_version : String = "0.10.0"

///|
/// Build the `product/version` value for the MOQT_IMPLEMENTATION setup option.
pub fn implementation_name(product : String) -> String {
  "\{product}/\{implementation_version}"
}

///|
/// Build the UTF-8 bytes for the MOQT_IMPLEMENTATION setup option value.
pub fn implementation_name_bytes(product : String) -> Bytes {
  @utf8.encode(implementation_name(product))
}

///|
/// Map an ALPN protocol identifier negotiated by the transport back to the MoQ
/// version this build implements. Returns `None` for an identifier that does
/// not name a supported version; callers decide whether that is a fatal
/// negotiation failure or a reason to fall back to the version they offered.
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
