///|
/// PEM certificate chain and private key files served by a listener.
#derive(Debug)
pub(all) struct ServerTlsFiles {
  /// PEM certificate chain, leaf first.
  cert : String
  /// PEM private key matching the leaf certificate.
  key : String
}

///|
/// Host names and IP addresses for a generated self-signed certificate.
#derive(Debug)
pub(all) struct ServerTlsGenerate {
  /// DNS names or IP literals placed in the Subject Alternative Name
  /// extension.
  hosts : Array[String]
}

///|
/// Where a native listener obtains its TLS certificate and private key.
///
/// `Files` loads the PEM files once at startup. `Generate` creates a fresh
/// ECDSA P-256 self-signed certificate for the listed hosts at startup, valid
/// from one day before startup for 14 days, suitable for WebTransport's
/// certificate-hash pinning. There is no reload; restart the listener to
/// rotate.
#derive(Debug)
#non_exhaustive
pub(all) enum ServerTls {
  /// Serve the certificate chain and private key from PEM files.
  Files(ServerTlsFiles)
  /// Generate a self-signed ECDSA P-256 certificate for the hosts.
  Generate(ServerTlsGenerate)
}

///|
/// Serve the given PEM certificate and key files. Empty paths are rejected
/// when the listener is created.
pub fn ServerTls::files(cert : String, key : String) -> ServerTls {
  Files({ cert, key, })
}

///|
/// Generate a self-signed certificate for the given DNS names or IP
/// addresses. An empty host list is rejected when the listener is created.
pub fn ServerTls::generate(hosts : Array[String]) -> ServerTls {
  Generate({ hosts, })
}

///|
/// Validate a server TLS source before any listener or certificate work.
pub fn ServerTls::validate(self : ServerTls) -> Unit raise TransportError {
  match self {
    Files({ cert, key, }) => {
      if cert.is_empty() || cert.contains("\u0000") {
        raise TransportError("invalid certificate path")
      }
      if key.is_empty() || key.contains("\u0000") {
        raise TransportError("invalid private key path")
      }
    }
    Generate({ hosts, }) => validate_generated_hosts(hosts)
  }
}
