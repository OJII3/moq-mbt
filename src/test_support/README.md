# test_support

Import `OJII3/moq-mbt/test_support`, `OJII3/moq-mbt/driver`,
`OJII3/moq-mbt/session`, and `OJII3/moq-mbt/protocol` in the consumer's test
package. `ScriptedTransport` implements the public `SessionTransport` contract
without network I/O and works with the real `SessionDriver` on both native and
JavaScript targets.

Use `SessionConfig` to exercise receive budgets and `SessionDriverConfig` to
exercise driver limits. For example, notice-overflow tests can use
`{ ..@driver.SessionDriverConfig::default(), max_pending_notices: 1 }` with
`pending_overflow: Backpressure` or `FailSession`. Pass `clock.clock()` to
`clock~` parameters or `SessionDriver::set_clock`.

Abort and close calls are recorded without automatically settling pending
operations; complete pending operations explicitly with outcomes from `driver`.
Completion callbacks run synchronously and may immediately produce more driver
calls through the pump.

The dependency-free fakes live in the leaf package
`OJII3/moq-mbt/test_fakes`. `test_support` re-exports `FakeClock`, so existing
`@test_support.FakeClock` callers do not change. Tests inside `session` and
`driver` cannot import `test_support` (it depends on them) and import
`OJII3/moq-mbt/test_fakes` directly instead.
