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

Pending limits are checked against history objects before the session applies
range filters, so a response whose objects are all filtered out can still be
rejected with `EXCESSIVE_LOAD` (standalone) or aborted (fill). If an accept
operation fails, the responder tries the matching reject operation with
`INTERNAL_ERROR` (`0x0`) and ignores a reject failure.
