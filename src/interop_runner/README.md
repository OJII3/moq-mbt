# interop_runner

Native-only library implementing the Draft 22 `moq-interop-runner` test client and shared probe helpers.

- `interop_client_mode(args)` / `run_interop_client(args)` run the test client (`--list`, `--relay`, `--test`, TAP 14 output). `RELAY_URL` accepts `moqt://` (raw QUIC) and `https://` (WebTransport over HTTP/3).
- `setup_client`, `take_driver_events`, `drive_probe_transport_event`, `drive_session_result`, `drive_session_result_with_context`.
- `ProbeClient` (raw QUIC or WebTransport implementing `@native_transport.ConnectionOps`), `TrustOptions` (CLI/env TLS options), `LifecyclePeer`, `lifecycle_poll`, `lifecycle_request_stream`.
- `datagram_is_end_of_track` and `stream_frame_is_end_of_track` are shared end-of-track checks.

Package `OJII3/moq-mbt/interop_runner` (`@interop_runner`). Target: `native` only.
Depends on `driver`, `moq_primitives`, `native_transport`, `protocol`, and `session`.
`src/cmd/track_probe` depends on this package for interop client mode and shared probe helpers; its normal probe subcommands (`publish`, `subscribe`, `lifecycle`, `namespace`, `datagram-smoke`, `fetch`, `late-join`) are implemented in `src/cmd/track_probe`.
