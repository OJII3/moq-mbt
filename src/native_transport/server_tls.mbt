///|
#warnings("-missing_doc")
#derive(Debug)
pub(all) struct ServerTlsFiles {
  /// PEM certificate chain, leaf first.
  cert : String
  /// PEM private key matching the leaf certificate.
  key : String
}

///|
#warnings("-missing_doc")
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
  Files(ServerTlsFiles)
  Generate(ServerTlsGenerate)
}

///|
/// Empty paths are rejected when the listener is created.
pub fn ServerTls::files(cert : String, key : String) -> ServerTls {
  Files({ cert, key, })
}

///|
/// An empty host list is rejected when the listener is created.
pub fn ServerTls::generate(hosts : Array[String]) -> ServerTls {
  Generate({ hosts, })
}

///|
#warnings("-missing_doc")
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
    Generate({ hosts, }) =>
      @tls_generate.validate_generated_hosts(hosts) catch {
        TlsGenerateError(message) => raise TransportError(message)
      }
  }
}
