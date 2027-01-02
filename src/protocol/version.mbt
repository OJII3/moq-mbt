///|
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum Version {
  Draft22
}

///|
priv struct VersionInfo {
  version : Version
  alpn : String
}

///|
let version_infos : Array[VersionInfo] = [
  { version: Draft22, alpn: "moqt-22", },
]

///|
/// All supported versions in table order.
pub fn supported_versions() -> Array[Version] {
  version_infos.map(fn(info) { info.version })
}

///|
/// The version offered when no explicit version is selected: the last entry
/// of the version table, which is the newest supported version because the
/// table is ordered oldest to newest.
pub fn default_version() -> Version {
  version_infos[version_infos.length() - 1].version
}

///|
#warnings("-missing_doc")
pub fn alpn_for(version : Version) -> String {
  for info in version_infos {
    if info.version == version {
      return info.alpn
    }
  }
  ""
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
pub let implementation_version : String = "0.16.0"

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
/// Product name advertised in `MOQT_IMPLEMENTATION` by the native probes
/// (`setup_probe`, `track_probe`) and the interop client. It is also the
/// generated certificate common name and the MsQuic registration name.
pub let native_probe_product_name : String = "moq-mbt"

///|
/// Product name advertised in `MOQT_IMPLEMENTATION` by the relay server.
pub let relay_product_name : String = "moq-mbt-relay"

///|
/// Product name advertised in `MOQT_IMPLEMENTATION` by the native example.
pub let native_example_product_name : String = "moq-mbt-example"

///|
/// Returns `None` for an identifier that does not name a supported version;
/// callers must treat that as a fatal negotiation failure.
pub fn version_from_alpn(alpn : String) -> Version? {
  for info in version_infos {
    if info.alpn == alpn {
      return Some(info.version)
    }
  }
  None
}

///|
#warnings("-missing_doc")
pub fn is_supported_version_alpn(alpn : String) -> Bool {
  version_from_alpn(alpn) is Some(_)
}

///|
/// Non-UTF-8 and unknown identifiers both return `None`.
pub fn version_from_alpn_bytes(alpn : Bytes) -> Version? {
  let text = @utf8.decode(alpn) catch { _ => return None }
  version_from_alpn(text)
}
