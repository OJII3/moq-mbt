# app

Application-level helpers built on `driver` and `session`.

## SubscriptionQueue

`SubscriptionQueue` queues `SUBSCRIBE` and `REQUEST_UPDATE` requests and issues
them through a `SessionOperations` only when the driver can accept more work.
Applications use it to:

- issue requests without checking driver backpressure at every call site,
- stop issuing requests after a peer GOAWAY or session end,
- merge repeated updates for one subscription into the latest parameters, and
- retry an update rejected with `RequestUpdatePending` after the retry interval
  or when another update response arrives.

### Behavior

- `subscribe` and `subscribe_latest` queue one entry per track. Calling them
  again for the same track replaces the parameters and latest-fill setting of
  the queued entry while keeping its position.
- `update` and `update_latest` queue one entry per subscription request ID, and
  repeated calls merge into the latest parameters. At most one update per
  subscription is in flight until the matching accepted or rejected notice is
  passed to `on_notice`. An update is deferred while
  `track_alias_for_request(request_id)` is `None` and
  `track_request_pending(request_id)` is true;
  `LocalSubscribeEstablishedNotice` makes it ready for the next poll. An update
  for a terminal, rejected, ended, or unknown request is not deferred and fails
  with `UpdateFailed`. Accepted and rejected notices release the in-flight
  update only when their update ID matches the issued update; stale update IDs
  are ignored, and a notice with no in-flight update unlocks a deferred update.
  Issuing an update consumes its parameters; the notice removes the entry unless
  new parameters were queued while it was in flight.
- `poll(ops, now_ms)` issues ready entries in insertion order. It issues
  nothing while `ops.is_closed()` or `ops.goaway_received()` and marks the queue
  stopped; observing `SessionDraining` or `SessionClosed` from a session
  operation also stops it. While `ops.backpressured()` it defers unsent entries
  by `retry_interval_ms`. A `RequestUpdatePending` rejection defers only that
  update.
- `cancel_subscribe(track)` removes a queued subscribe and
  `cancel_update(request_id)` removes a queued or in-flight update without
  sending it. A notice for a request ID with no queued entry is ignored.
- `pending_count()` returns the number of entries with parameters that have not
  been issued yet, including an in-flight update that received new parameters.
- `next_deadline_ms()` returns the earliest `ready_at` among non-in-flight
  entries with unsent parameters, or `None` when stopped or when no such entry
  exists (for example, while only in-flight updates remain). Call `poll` again
  when the deadline is reached.
- `on_notice(notice)` applies the notices drained from the driver: update
  accepted/rejected notices release the in-flight update, the subscribe
  established notice releases a deferred update, subscribe-ended and
  subscribe-rejected notices drop the update entry for that request, and peer
  GOAWAY or session end stops the queue.
- `clear()` drops all entries and clears the stopped state. Call it when
  reconnecting a new session before queueing requests for it.

### Configuration

`SubscriptionQueueConfig.retry_interval_ms` is the delay in milliseconds before
a deferred request is retried. Zero retries on the next poll without waiting.
The default is 100 ms.

### Usage

```moonbit
let queue = SubscriptionQueue::new()
queue.subscribe(track)
queue.update(request_id, [Forward(true)])

// On each driver iteration, forward notices before polling the queue.
for notice in driver.take_notices() {
  queue.on_notice(notice)
}
let events = queue.poll(driver.operations(), now_ms)
match queue.next_deadline_ms() {
  Some(deadline) => schedule_poll(deadline)
  None => ()
}
```

Forward every notice drained from the driver to `on_notice` so update
completion, subscription end, GOAWAY, and session end are reflected. `poll`
returns `SubscribeSent`, `UpdateSent`, `SubscribeFailed`, and `UpdateFailed`
events for the requests it issued or dropped.
