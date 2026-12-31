# Public session test support

Import `OJII3/moq-mbt/test_support`, `OJII3/moq-mbt/driver`,
`OJII3/moq-mbt/session`, and `OJII3/moq-mbt/protocol` in the consumer's test
package. `ScriptedTransport` implements the public `SessionTransport` contract
without network I/O and works with the real `SessionDriver` on both native and
JavaScript targets. The helpers in `helpers.mbt` create sessions, drivers, and a
controllable monotonic clock.

Targets: all supported targets. The package itself depends on `driver`,
`protocol`, and `session`.

## Quick start

```moonbit
let session = @test_support.client_session()
let transport = @test_support.ScriptedTransport::new()
let driver = @test_support.session_driver(transport, session)

driver.dispatch(session.start().unwrap())
assert_eq(transport.take_calls(), [
  OpenStream(Unidirectional, Control),
])
assert_true(transport.complete_open(Opened(StreamId(10L))))
let setup_writes = transport.take_calls()
assert_true(setup_writes.length() > 0)
assert_true(transport.complete_send(StreamId(10L), Written))
// Send completion emits a StreamSendFinished notice.
ignore(driver.take_notices())

// Inject peer input, clock ticks, capability changes, or errors through the
// driver's existing public event API; inspect its notices and failure state.
driver.receive(PeerClosed(0UL))
assert_eq(driver.take_notices(), [
  Lifecycle(SessionEndedNotice(Peer(0UL))),
])
```

## Helpers

- `client_session(setup~, desired_subscriptions~, config~)` and
  `server_session(...)` create Draft 22 sessions with an empty SETUP by default.
  Pass `setup` when the test needs PATH, AUTHORITY, or other SETUP options.
  They unwrap `Session::new`; call `Session::new` directly to test its
  `Result[Session, SessionError]` error path.
- `session_driver(transport, session, config~)` creates a `SessionDriver` with
  `SessionDriverConfig::default()` unless `config` overrides it.
- `session_driver_with_clock(transport, session, clock, config~)` also installs
  the shared monotonic clock.
- `FakeClock::new(now_ms~)`, `now()`, `set(now_ms)`, `advance(delta_ms)`, and
  `clock()` provide a monotonic, injectable time source. `set` clamps so the
  clock never moves backwards; pass `clock.clock()` to `clock~` parameters or
  `SessionDriver::set_clock`.

Use `SessionConfig` to exercise receive budgets and `SessionDriverConfig` to
exercise driver limits. For example, notice-overflow tests can use
`{ ..@driver.SessionDriverConfig::default(), max_pending_notices: 1 }` with
`pending_overflow: Backpressure` or `FailSession`.

## Scripted transport

`script_open`, `script_send`, and `script_datagram` append FIFO acceptance
results for the corresponding operation kind. `script_opens`, `script_sends`,
and `script_datagrams` append an array of results in one call. Scripts are
consumed per attempt, including retries. Once a script is exhausted, opens and
datagrams default to `Accepted`, and sends default to the acceptance set with
`set_send_acceptance` (initially `Accepted`). For example,
`transport.script_send(@driver.Retry)` refuses the next send, while
`transport.set_send_acceptance(@driver.Retry)` refuses every unscripted send
until the acceptance is changed back; `driver.pump()` retries refused sends.
`Fatal(failure)` exercises the driver's transport failure path.

`take_calls()` drains all attempted transport operations, including refused
attempts, aborts, receive stops, and connection closes. It does not drain pending
completions. `complete_open(outcome)` and `complete_datagram(outcome)` complete
the oldest accepted operation of that kind. `complete_send(stream, outcome)`
completes the oldest accepted send on that stream. Each returns `false` when
there is no matching pending operation and removes the callback before invoking
it. Completion may immediately produce more calls through the driver's pump.

Abort and close calls are recorded without automatically settling pending
operations. Tests can explicitly complete those operations with cancellation,
reset, failure, or `Abandoned` outcomes from `driver`. Session parsing, event
handling, notices, and state transitions always belong to the existing session
and driver packages.
