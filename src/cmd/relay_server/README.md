# cmd/relay_server

Native Draft 22 relay server CLI built on `native_relay.RelayServer`.

```sh
moon run --release --target native src/cmd/relay_server -- \
  --listen-tls-generate=localhost,127.0.0.1 --bind=127.0.0.1 --port=4443
moon run --release --target native src/cmd/relay_server -- \
  --listen-tls-cert=cert.pem --listen-tls-key=key.pem --bind=127.0.0.1 --port=4443
```

Exactly one TLS source is required; `--web-http-listen=HOST:PORT` serves `GET /certificate.sha256`.
The listener offers raw QUIC (`moqt-22`) and HTTP/3 (`h3`) on the same UDP port.
Limits and behavior are documented in `docs/native-relay.md`.

Target: `native` only. Depends on `native_relay`, `native_transport`, and `relay_core`.
