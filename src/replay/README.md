# replay

`TrackHistory` stores MoQ objects in memory and does not publish tracks.
`ReplayResponder` answers peer `SUBSCRIBE`, subscription update, and `FETCH`
requests from a `TrackHistory`; accept a subscription only after the
application has published the track in the session (for example with
`register_published_track`, or by accepting a peer publish).

The session resolves fill fetch ranges from `set_largest_published_location`.
Update that location together with `history.append` and keep it in sync with
`history.latest`.

## TrackHistory

```moonbit
let history = TrackHistory::new()
ignore(history.append(track, object))

let latest = history.latest(track)          // (UInt64, UInt64)?
let objects = history.range(track, start, end, descending=true)
history.remove(track)
```

## ReplayResponder

```moonbit
let responder = ReplayResponder::new(history)

// Publish the track and keep the session's largest location in sync with the
// history before answering peer requests.
let (publisher, _) = ops.register_published_track(track).unwrap()
ignore(ops.set_largest_published_location(publisher, latest_group, latest_object))

// For every notice the driver delivers:
for notice in driver.take_notices() {
  ignore(responder.handle_notice(notice, ops))
}

// After the driver is pumped and the peer's FETCH data stream open completed:
responder.poll(ops)
```

`handle_notice` still answers peer requests while the driver is backpressured
so they do not time out.

Pending limits are checked against the same objects the session will send:
the responder applies the Range Filter parameters before accounting, so
objects excluded by a filter do not count toward `max_pending_objects`,
`max_pending_bytes`, or the accept decision. If an accept operation fails, the
responder tries the matching reject operation with `INTERNAL_ERROR` (`0x0`) and
ignores a reject failure.

A fill fetch response that would exceed a pending limit is aborted with
`EXCESSIVE_LOAD` (`0x9`). If that abort fails and `max_pending_fetches` still
has room, the responder queues an empty response instead. If the abort fails
and `max_pending_fetches` has no room (including zero), the responder drops the
response without sending a response or an abort; the accepted fill fetch then
stays unanswered until the peer or session cancels it, and the responder has no
session-level fallback.

`TrackHistoryConfig` and `ReplayResponderConfig` limits are `UInt64` and treat
zero as a capacity of zero: a zero count limit stores no objects, tracks, or
responses, and a zero byte limit accepts no bytes (an empty response still
fits `max_pending_bytes`). See the field comments on `TrackHistoryConfig` and
`ReplayResponderConfig` for the full convention.
