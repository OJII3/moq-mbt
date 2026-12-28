///|
/// Compatibility wrapper for the pre-`ServerTls` relay API. Prefer
/// `RelayServer::listen_tls` with `@transport.ServerTls::files`.
#deprecated("Use RelayServer::listen_tls with @transport.ServerTls::files(cert_path, key_path) instead.")
pub fn RelayServer::listen(
  cert_path : String,
  key_path : String,
  bind_host : String,
  port : Int32,
  config~ : RelayServerConfig = RelayServerConfig::default(),
  clock~ : () -> UInt64 = fn() { @transport.monotonic_now_ms() },
) -> RelayServer raise @transport.TransportError {
  RelayServer::listen_tls(
    @transport.ServerTls::files(cert_path, key_path),
    bind_host,
    port,
    config~,
    clock~,
  )
}
