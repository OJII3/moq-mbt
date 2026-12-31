# native_relay

Native adapter that runs `relay_core.RelayCore` on `native_transport.Server` and connections.

- `RelayServer::listen_tls(tls, host, port, config~, clock~)` listens for raw QUIC (`moqt-22`) and `h3` connections, creates server `Session`s with `QuicSessionPump`s, and registers ports with `RelayCore`.
- `poll`, `run`, `drain`, `close`, `draining`, `stats`, `take_failures`, `port`, and `certificate_sha256`.
- `RelayServerConfig` wraps `relay_core.RelayConfig`; `native_connection.mbt` contains the HTTP/3/WebTransport connection adapter.
- Raw MoQ and WebTransport connections are selected by the negotiated ALPN; `DatagramSendCapability` is converted to `relay_core.RelayDatagramCapability` here.

Package `OJII3/moq-mbt/native_relay` (`@native_relay`). Target: `native` only.
Depends on `driver`, `http3`, `moq_primitives`, `native_transport`, `protocol`, and `relay_core`.
