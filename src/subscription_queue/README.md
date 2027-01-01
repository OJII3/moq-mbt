# subscription_queue

## Usage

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

`poll` also stops issuance when a session operation returns `SessionDraining`
or `SessionClosed`. Readiness is notice-driven: a `SUBSCRIBE` issued by this
queue defers updates for its request ID until `LocalSubscribeEstablishedNotice`
arrives; an update for a terminal, rejected, ended, or unknown request is not
deferred and fails with `UpdateFailed`. Accepted or rejected update notices
with no in-flight update unlock a deferred update, and a notice for a request
ID with no queued entry is ignored.

`SubscriptionQueueConfig::max_entries` bounds queued entries (default `1024`).
Zero accepts no new entries; updating an existing queued entry is always
allowed. The queue keeps only pending work; accepted desired subscriptions are
owned by `Session`.
