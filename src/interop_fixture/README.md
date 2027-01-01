# interop_fixture

Shared payload fixtures for interop test clients and probes.

- `object_payload(group_id, object_id, object_bytes)` produces the deterministic payload used by publish/subscribe and interop scenarios.
- `object_properties()`, `object_datagram_payload()`, and `last_in_group_datagram_payload()`.

Package `OJII3/moq-mbt/interop_fixture` (`@interop_fixture`). Targets: all supported targets.
Depends only on `moonbitlang/core/encoding/utf8`. Tests: `moon test src/interop_fixture`.
