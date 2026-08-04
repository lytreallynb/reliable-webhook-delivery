# Delivery Semantics

## Contract

The platform provides at-least-once webhook delivery. A logical delivery may
produce more than one HTTP attempt when a worker or acknowledgement fails. The
included receiver prevents those attempts from repeating its logical side
effect, but the platform does not claim exactly-once network delivery.

## Submission identity

The producer identity is `(endpoint_key, event_id)`.

- The first submission stores a canonical JSON payload hash and creates one job.
- A replay with the same identity and payload hash returns the existing delivery.
- A replay with the same identity and a different payload hash returns a conflict.

The server creates the delivery ID, timestamps, attempt count, destination URL,
and retry state. Callers cannot set those internal fields.

## Queue lifecycle

```text
pending
  -> assigned
  -> completed
  -> retry_scheduled -> assigned
  -> dead_lettered
```

SQLite serializes atomic claims so two manager threads cannot claim the same
eligible row. A worker result is accepted only when its worker ID and attempt
number match the current assignment. Duplicate and stale results are ignored.
When a heartbeat expires, the manager reclaims that worker's assigned task and
increments its bounded retry counter.

### Cross-ledger crash boundary

`TaskQueue` and `DeliveryRepository` each open their own SQLite connection and
commit their state transitions in separate transactions. Atomic task claiming
applies within the queue ledger only. There is no atomic commit spanning a queue
transition and its corresponding delivery or attempt-ledger update.

The manager-restart scenario closes the manager after a job has already been
persisted in the pending state, then verifies that a new manager completes it
from the same database. It does not inject a process crash between the delivery
insert and queue enqueue during submission, or between the queue transition and
attempt-ledger update during result handling. Recovery from an arbitrary crash
point between those updates is therefore not tested or claimed.

## HTTP classification

| Result | Classification | Transition |
|---|---|---|
| HTTP 2xx | Success | Delivered |
| Timeout or HTTP transport error | Retryable | Scheduled retry, then DLQ on exhaustion |
| HTTP 408, 425, 429 | Downstream pressure | Scheduled retry, then DLQ on exhaustion |
| HTTP 500-599 | Downstream failure | Scheduled retry, then DLQ on exhaustion |
| HTTP 300-399 | Blocked redirect | Immediate DLQ |
| HTTP 409 | Idempotency conflict | Immediate DLQ |
| Other HTTP 4xx | Permanent request failure | Immediate DLQ |

Redirect following is disabled. Retry delays are configurable and bounded by the
sequence supplied to the manager. Tests use zero delays; the benchmark uses short
local delays and records the actual attempt timeline.

## Receiver idempotency

Each worker sends:

- `Idempotency-Key: <endpoint_key>:<event_id>`
- `X-Payload-SHA256: <canonical payload hash>`

The receiver's state machine is:

```text
UNSEEN -> COMMITTED(receipt_id, payload_sha256)

COMMITTED + same key + same hash -> stored receipt, no new effect
COMMITTED + same key + different hash -> 409, no new effect
```

The commit-before-ack scenario persists the receiver receipt, delays the HTTP
response beyond the sender timeout, and allows the sender to retry. The second
attempt receives the same receipt with a duplicate acknowledgement flag. The
acceptance invariant is one logical side effect and zero duplicate effects.

## Security and scale boundary

Submissions contain an endpoint key rather than a raw URL. The current registry
accepts only HTTP or HTTPS destinations that resolve entirely to loopback
addresses, rejects credentials and fragments, disables redirects, caps payloads
at 64 KiB, and applies a request timeout.

This is a bounded local control, not production-grade SSRF protection. DNS
rebinding controls, public destinations, authentication, authorization, signing,
tenant isolation, secrets, and distributed database coordination are out of scope.
