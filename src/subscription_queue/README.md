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
or `SessionClosed`. An update for a terminal, rejected, ended, or unknown
request is not deferred and fails with `UpdateFailed`. Accepted or rejected
update notices with no in-flight update unlock a deferred update, and a notice
for a request ID with no queued entry is ignored.
