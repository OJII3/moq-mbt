///|
/// The MoQT draft version implemented by this package. The transport selects
/// the version before constructing a handshake.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum Version {
  Draft22
}

///|
/// The ALPN protocol identifier for a MoQT version. WebTransport uses this
/// string for protocol negotiation.
pub fn alpn_for(version : Version) -> String {
  match version {
    Draft22 => "moqt-22"
  }
}

///|
/// The ALPN protocol identifier as bytes for native QUIC.
pub fn alpn_bytes_for(version : Version) -> Bytes {
  @utf8.encode(alpn_for(version))
}

///|
/// The implementation version reported in the MOQT_IMPLEMENTATION setup
/// option. Keep in sync with the `version` field in `moon.mod`.
pub let implementation_version : String = "0.7.0"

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
/// Map negotiated ALPN bytes back to a `Version`. Non-UTF-8 and unknown
/// identifiers both return `None`.
pub fn version_from_alpn_bytes(alpn : Bytes) -> Version? {
  let text = @utf8.decode(alpn) catch { _ => return None }
  version_from_alpn(text)
}
