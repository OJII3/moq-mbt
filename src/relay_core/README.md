# relay_core

Sans-I/O Draft 22 relay state machine; network I/O and clocks are injected.

- `RelayCore::new(RelayConfig)`, `add_connection(RelayConnectionPort)`, `connected`, `cycle(now_ms)`, `advance_time`, `next_deadline_ms`, `drain`, `close`, `stats`, `take_failures`, `transport_closed`.
- `RelayConnectionPort::from_driver` adapts any `RelayConnectionDriver`; `RelayDatagramCapability` reports datagram send capability without depending on `native_transport`.
- Tracks and namespaces, bounded per-track/global caches, forwarding to subscribers, standalone `FETCH` and fill fetch, upstream FETCH jobs, `SUBSCRIBE_TRACKS`, GOAWAY/drain, and backpressure budgets.
- `RelayConfig` holds every limit and timeout; defaults and zero meanings are documented in its field comments and `docs/architecture.md`. `relay_session(config~, version~)` builds the relay server `Session`.
- `RelayConfig::max_auth_token_cache_size` advertises Draft 22 `MAX_AUTH_TOKEN_CACHE_SIZE` (default 0, bytes; 0 prohibits token aliases). Forwarded Authorization Tokens are normalized to `UseValue` (`Register` becomes `UseValue`, `UseAlias`/`Delete` are dropped) because aliases are session-specific.

Package `OJII3/moq-mbt/relay_core` (`@relay_core`). Targets: all supported targets.
Depends on `driver`, `moq_primitives`, `protocol`, and `session`.
