# native_transport

Native MsQuic transport, TLS, and session-driver adapters.

- `Connection` (`connect_with_trust`, `connect_with_alpn`, `connect_h3_with_trust`, `next_event`, `send`, `open_uni` / `open_bidi`, `send_datagram`, `close`, `begin_close` / `poll_close`) and `Server` (`listen_tls`, `accept`, `wait`, `certificate_sha256`).
- `ServerTls::files` / `ServerTls::generate` and `Trust::{System, Roots, Fingerprints, Insecure}`; `TransportConfig` holds all transport limits.
- `QuicSessionTransport` / `QuicSessionDriver` / `QuicSessionPump` implement the `driver` contract for raw QUIC; `WebTransportConnection` adds HTTP/3 WebTransport over `http3.Client`.
- `NativeClient` is the blocking facade (`connect`, `operations`, `next_notice`, `next_opened_stream`, `tick`, `close`).
- `CertificateHttpServer` serves `GET /certificate.sha256`; `monotonic_now_ms()` is the default clock.

Package `OJII3/moq-mbt/native_transport` (`@native_transport`). Target: `native` only.
Depends on `driver`, `http3`, `protocol`, and `session`.
Native stubs: `msquic.c`, `posix_support.c`; links `-lmsquic -lpthread`.
