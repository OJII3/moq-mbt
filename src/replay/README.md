# replay

`src/replay` provides a small application-layer helper for serving MoQ objects
from memory:

- `TrackHistory` is a bounded, in-memory object history keyed by track.
- `ReplayResponder` answers peer `SUBSCRIBE`, `REQUEST_UPDATE` (subscription
  update), standalone `FETCH`, and fill fetch requests from a `TrackHistory`.

`TrackHistory` does not publish tracks. `ReplayResponder` accepts a subscription
only after the application has published the track in the session (for example
with `register_published_track`, or by accepting a peer publish). Fill fetch
ranges are resolved by the session from `set_largest_published_location`, so
update that location together with `history.append`. A track with no stored
objects is treated as unknown. Relative standalone `FETCH` filters
(`RELATIVE_START` / `NEXT_OBJECT`) are resolved by the session from
`largest_published_location` when a local publisher exists. When the session has
no local publisher, it leaves the notice bounds open and `ReplayResponder`
resolves the filter from `history.latest`. When a local publisher exists, keep
the session's largest published location and `history.latest` in sync.

## TrackHistory

```moonbit
let history = TrackHistory::new()
ignore(history.append(track, object))

let latest = history.latest(track)          // (UInt64, UInt64)?
let objects = history.range(track, start, end, descending=true)
history.remove(track)
```

`append` stores an object at `(group_id, object_id)`. Appending the same
location replaces the stored object. It returns `false` and leaves the history
unchanged when the append would exceed a limit.

`range` returns objects in the half-open range `[start, end)` used by
`Session::fill_fetch_bounds` and FETCH ranges: `start` is inclusive, and `end`
excludes locations at or after it. An `end.object` of zero ends after the whole
`end.group`, matching the protocol's end-of-group encoding. Ascending order is
`(group, object)` ascending. Descending order reverses groups while keeping
object order ascending inside each group.

An object accounts for its `properties` and `payload` lengths in bytes.

`TrackHistoryConfig` limits (defaults in parentheses):

| Field | Meaning |
| --- | --- |
| `max_objects_per_track` (1024) | Objects per track. Zero means unlimited. |
| `max_bytes_per_track` (4 MiB) | Properties plus payload bytes per track. Zero means capacity zero, so no object fits. |
| `max_tracks` (64) | Tracks. Zero means unlimited. |
| `max_bytes_total` (32 MiB) | Properties plus payload bytes across all tracks. Zero means capacity zero. |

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

`handle_notice` returns `true` when it answered a peer `SUBSCRIBE`,
`SUBSCRIPTION UPDATE`, or `FETCH`, or when a `PeerFetchResetNotice`,
`PeerFetchCancelledNotice`, or `PeerSubscriptionEndedNotice` discarded a queued
response. A reset/cancel notice discards the matching queued response without
aborting the stream because the peer already ended it. A
`PeerSubscriptionEndedNotice` discards queued fill responses owned by the ended
subscription (the initial `SUBSCRIBE` request id, or the parent subscription
request id for a `REQUEST_UPDATE` fill) without calling `abort_fetch`, because
the session aborts those fill streams when the subscription ends. Other
responses are unaffected. `handle_notice` accepts a subscription when the track
is in the history, and queues the history objects for a fill fetch when the
request carries `FILL_PARAMETERS` and `SessionOperations::fill_fetch_bounds`
reports a range. A fill fetch with no matching history objects queues an empty
response that still finishes the data stream, subject to the pending limit
handling below.

The effective `GROUP_ORDER` of a fill fetch is the inner `FILL_PARAMETERS`
group order when present, otherwise the subscription parameters' group order
(the `SUBSCRIBE` parameters, or the update's effective parameters for
`REQUEST_UPDATE`), otherwise ascending. The session merges the same order into
the fill fetch encoder.

Fill fetch responses use the same pending limit check as standalone `FETCH`
(`max_pending_fetches`, `max_pending_objects`, and `max_pending_bytes`).
Because the subscription is already accepted, the responder cannot reject a
fill fetch; if its objects would exceed a pending limit, it aborts the FETCH
data stream with `SessionOperations::abort_fetch(request_id, 0x9)` after
accepting the subscription, leaving the subscription alive. If the abort fails,
it queues an empty response and finishes the stream instead. A queued fill
response counts toward the pending totals for later standalone `FETCH` requests;
an aborted fill response does not consume a pending entry.

Pending limits are checked against history objects before the session applies
range filters. The check is therefore conservative: a response whose objects are
all filtered out can still be rejected with `EXCESSIVE_LOAD` (standalone) or
aborted (fill).

For a standalone `FETCH`, the responder:

1. Rejects a track with no stored objects with `DOES_NOT_EXIST` (`0x10`).
2. Resolves the `LOCATION_FILTER` parameter. For `RelativeStart` / `NextObject`,
   if the notice bounds are the no-publisher fallback open bounds
   (`start = {0, 0}`, `end = {UInt64::max, 0}`), the responder resolves from
   `history.latest`: `RelativeStart(n)` starts at
   `{relative_start_group(latest_group, n), 0}` and ends after the track's
   latest object, rejecting with `INVALID_RANGE` (`0x11`) if the start is after
   the latest object (normal-group `RelativeStart(0)`; at
   `latest_group == UInt64::max`, `RelativeStart(0)` starts at the max group and
   is valid). `NextObject` is after the latest object and rejects with
   `INVALID_RANGE`. Otherwise the session resolved the bounds when it received
   the FETCH, and the responder uses the notice bounds unchanged. Absolute
   filters and `Unfiltered` also use the notice bounds. Keep the session's
   largest published location and `history.latest` in sync when a local
   publisher exists.
3. Clamps `FETCH_OK.end_location` to the smaller of the requested inclusive end
   and the track's latest object. If the latest object is before `start`, it
   rejects with `INVALID_RANGE` (`0x11`).
4. Reads history in the requested `GROUP_ORDER`.
5. Rejects with `EXCESSIVE_LOAD` (`0x9`) before accepting when the response
   would exceed `max_pending_fetches`, `max_pending_objects`, or
   `max_pending_bytes`. An empty response fits the byte limits even when the
   byte capacity is zero.
6. Accepts the fetch and queues the objects. If the requested range contains no
   objects but the track's latest object is at or after `start`, the fetch is
   still accepted with `FETCH_OK` and `poll` finishes the data stream with an
   empty FIN.

If an accept operation fails, the responder tries the matching reject operation
with `INTERNAL_ERROR` (`0x0`) and ignores a reject failure. `accept_subscriptions`
controls only `SUBSCRIBE` and subscription update notices; when false,
`handle_notice` returns `false` and leaves those requests pending.

`ReplayResponderConfig` limits (defaults in parentheses):

| Field | Meaning |
| --- | --- |
| `max_pending_fetches` (64) | Standalone `FETCH` accept limit for queued responses. Fill requests are never rejected; a fill response that would exceed this or another pending limit is aborted after accept and does not consume a pending entry. Zero means unlimited. |
| `max_pending_objects` (4096) | Queued objects that have not been sent yet. A fill response that would exceed it is aborted (or queued empty if the abort fails). Zero means unlimited. |
| `max_pending_bytes` (16 MiB) | Queued properties plus payload bytes. A fill response that would exceed it is aborted (or queued empty if the abort fails). Zero means capacity zero, so a non-empty response exceeds it while an empty response still fits. |
| `accept_subscriptions` (`true`) | Answer `SUBSCRIBE` and subscription update notices. |

### Accept and poll timing

Accepting a peer fetch or fill fetch opens a unidirectional FETCH data stream.
The session cannot send objects until that stream open completes; until then
`send_fetch_object` and `finish_fetch` return `Session(UnknownStream)`.
`ReplayResponder::poll` keeps such a response queued and retries it on the next
call, so call `poll` again after the driver reports the data stream as opened.

`poll` sends queued responses in insertion order, one object at a time. It does
nothing while `SessionOperations::is_closed()` is true. While
`SessionOperations::backpressured()` is true it sends no object and no FIN, and
the remaining work stays queued for a later `poll`. Accept operations still run
under backpressure so peer requests do not time out.

If `send_fetch_object` or `finish_fetch` fails with an error other than
`Session(UnknownStream)`, `poll` ends the FETCH data stream before discarding
that response: a fill fetch is aborted with `abort_fetch(request_id, 1)` and a
standalone fetch is cancelled with `cancel_request(request_id)`. Errors from
those cleanup calls are ignored.

`pending_fetches()` reports the number of queued responses. A response stays
queued until `finish_fetch` returns `Ok`; after that the FIN has been handed to
the session and the entry is removed.

`clear(ops)` ends each queued response's FETCH data stream before dropping it:
a fill fetch is aborted with `abort_fetch(request_id, 1)` and a standalone fetch
is cancelled with `cancel_request(request_id)`. Errors from those calls are
ignored. The queue and pending totals are then cleared, and a data stream that
opens after `clear` is aborted by the session without sending a header or FIN.
