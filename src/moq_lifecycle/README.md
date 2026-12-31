# moq_lifecycle

Request and Object lifecycle state machines with proofs, independent of I/O.

- `RequestIdAllocation`, `allocate_request_id`, `peek_request_id` for parity-correct Request IDs.
- `TrackAliasAllocation`, `allocate_track_alias`.
- `RequestLifetime`, `RequestLifetimeEvent`, `RequestLifetimeActions`, `RequestLifetimeUpdate`.
- `ObjectDrainCounters` for `PUBLISH_DONE` Stream Count drain.
- `ObjectWriteState`, `ObjectWriteError` for declared-length Object writes.

Package `OJII3/moq-mbt/moq_lifecycle` (`@moq_lifecycle`). Targets: all supported targets.
`proof_enabled = true`; the `*.mbtp` files hold hand-written proofs checked by `moon prove`.
No package dependencies.
