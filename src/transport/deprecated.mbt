///|
/// Compatibility wrapper for the pre-trust connection API. Prefer
/// `Connection::connect_with_trust`.
#deprecated("Use Connection::connect_with_trust with trust=Trust::System or trust=Trust::Insecure instead of insecure.")
pub fn Connection::connect(
  host : String,
  port : Int32,
  insecure~ : Bool = false,
  config~ : TransportConfig = TransportConfig::default(),
  version~ : @protocol.Version = Draft22,
) -> Connection raise TransportError {
  Connection::connect_with_trust(
    host,
    port,
    trust=if insecure { Insecure } else { System },
    config~,
    version~,
  )
}

///|
/// Compatibility wrapper for the pre-`ServerTls` listener API. Prefer
/// `Server::listen_tls` with `ServerTls::files`.
#deprecated("Use Server::listen_tls with ServerTls::files(cert_path, key_path) instead.")
pub fn Server::listen(
  cert_path : String,
  key_path : String,
  bind_host : String,
  port : Int32,
  config~ : TransportConfig = TransportConfig::default(),
  version~ : @protocol.Version = Draft22,
  webtransport~ : Bool = false,
) -> Server raise TransportError {
  Server::listen_tls(
    ServerTls::files(cert_path, key_path),
    bind_host,
    port,
    config~,
    version~,
    webtransport~,
  )
}
