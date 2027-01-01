# primitives

Pure value helpers with proofs, shared by protocol, session, driver, relay, and adapter packages.

- Deadlines and monotonic time: `deadline_after`, `deadline_after_optional`, `deadline_reached`, `min_deadline`, `monotonic_clock_next`, `min_nonzero_timeout`.
- Location ranges and filters: `FetchLocation`, `FilterSpan`, `FilterClauseSpec`, `fetch_range_invalid`, `range_filter_spec_invalid`, `relative_start_group`, `next_object_start`, `subscription_window_allows`, filter-span predicates.
- Pending budgets and limits: `PendingBudget`, `pending_batch_fits_limits`, `pending_totals_fit_limits`.
- Small utilities: `hex_encode`, `sorted_int64s`, `next_chunk_end`.

Package `OJII3/moq-mbt/primitives` (`@primitives`). Targets: all supported targets.
`proof_enabled = true`; the `*.mbtp` files hold hand-written proofs checked by `moon prove`.
Depends on `moonbitlang/core/encoding/utf8`.
