# Reliable Webhook Delivery Platform

A single-machine background-job platform with a concrete reliable webhook workload. A
caller submits a JSON event through FastAPI, the manager persists it in SQLite,
and a TCP-connected worker delivers it to a registered HTTP receiver. The
platform records every attempt, applies bounded retries, dead-letters permanent
or exhausted failures, and feeds delivery latency and outcomes into an SLO
control loop.

The project is designed as a single-machine systems prototype. It demonstrates
delivery and recovery semantics using real localhost TCP, UDP, HTTP, and SQLite,
not a hosted production service.

![Reliable Webhook Delivery Platform overview](docs/assets/reliable-webhook-delivery-cover-v1.png)

## Workload

`POST /v1/deliveries` accepts an event identity, event type, registered endpoint
key, and JSON payload. The destination URL is resolved from a server-owned local
registry, so callers cannot supply arbitrary URLs or headers.

For each delivery, the platform provides:

- persistent queue and delivery records in SQLite;
- atomic task claims and one in-flight task per worker;
- producer replay protection on `(endpoint_key, event_id)`;
- receiver-side idempotency through stable keys and payload hashes;
- configurable bounded retries for transport errors, HTTP 408/425/429, and 5xx;
- immediate dead-lettering for redirects, idempotency conflicts, and other 4xx;
- per-attempt HTTP status, error class, latency, worker, and duplicate receipt data;
- worker heartbeat monitoring, task reclamation, SLO evaluation, and worker drain.

See [delivery semantics](docs/DELIVERY_SEMANTICS.md) for the contract and
[failure injection](docs/FAILURE_INJECTION.md) for scenario definitions.

## Architecture

```text
FastAPI submission
       |
       v
Manager + SQLite queue/ledgers
       |  TCP assignment/result
       +------------------------> Worker
       |                            |
       | UDP heartbeat              | bounded HTTP POST
       v                            v
Health + SLO control loop       Local idempotent receiver
       |
       +--> reclaim, drain, pause, resume
```

The manager dispatches only to connected, healthy, non-drained, idle workers.
The receiver commits a receipt under the idempotency key before acknowledging a
request. If the acknowledgement is lost, the retry returns the stored receipt
without repeating the logical side effect.

![Webhook delivery architecture](docs/assets/reliable-webhook-delivery-architecture-v1.png)

## Quick start

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

pytest -q
python -m demo.webhook_delivery
```

The benchmark command runs every local failure scenario, reruns the regression
suite, and regenerates:

- `results/webhook_delivery_metrics.json`
- `results/webhook_incident_timeline.jsonl`
- `results/WEBHOOK_DELIVERY_REPORT.md`

Run individual scenarios without replacing the aggregate artifacts:

```bash
python -m demo.webhook_delivery --scenario commit_before_ack_loss
python -m demo.webhook_delivery --scenario slow_worker
python -m demo.webhook_delivery --scenario manager_restart
```

## Failure scenarios

| Scenario | Invariant |
|---|---|
| `baseline` | Every event reaches the receiver once |
| `transient_500` | Two 500 responses are retried, then delivery succeeds |
| `rate_limit_429` | A 429 response is classified and retried |
| `permanent_422` | The delivery dead-letters after one attempt |
| `commit_before_ack_loss` | The sender retries, but the receiver applies one effect |
| `worker_death` | An assigned job is reclaimed with no task loss |
| `manager_restart` | Pending SQLite work survives a manager restart |
| `slow_worker` | The SLO loop drains the slow worker from new assignments |

Measured values are intentionally not copied into this README. The latest local
run, test count, Python version, timestamps, and limitations are recorded in
[the generated report](results/WEBHOOK_DELIVERY_REPORT.md).

![Reliability benchmark evidence](docs/assets/reliable-webhook-delivery-evidence-v1.png)

## API

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/v1/deliveries` | Persist and enqueue a new delivery, or return an idempotent replay |
| `GET` | `/v1/deliveries/{delivery_id}` | Return state and attempt history |
| `GET` | `/v1/deliveries?status=dead_lettered` | List deliveries in one bounded status |
| `GET` | `/healthz` | Report process liveness only |

## Project layout

```text
api/                 FastAPI control surface
common/              JSON protocol and SQLite task queue
delivery/            endpoint registry, HTTP handler, receiver, ledgers
manager/             dispatch, health, SLO evaluation, remediation
metrics/             rolling-window SLI collector
worker/              TCP worker and webhook task execution
demo/                synthetic controller demo and webhook benchmark
tests/               unit and localhost integration tests
docs/                delivery contract and failure-injection guide
results/             generated metrics, report, and incident timeline
```

## Boundaries

- Delivery is at least once. The project does not claim exactly-once network delivery.
- Receiver-side effect idempotency is demonstrated for the included receipt protocol.
- Outbound endpoints are restricted to a server-owned loopback registry. Public or
  tenant-configurable destinations are out of scope.
- Authentication, tenant isolation, signing secrets, Kubernetes, managed queues,
  cloud deployment, and a web UI are not included.
- Benchmark values describe one local machine and are not cloud-scale claims.
- `TaskQueue` and `DeliveryRepository` use separate SQLite connections and
  transactions. The current implementation does not provide an atomic commit
  across the queue and delivery ledgers.
- The manager-restart scenario verifies recovery of a job already persisted in
  the pending state. It does not inject a process crash between the two ledger
  updates during submission or result handling, so arbitrary crash-point
  recovery is not claimed.

The original synthetic task scenarios remain available through
`python -m demo.run_demo`; the webhook workload is the canonical end-to-end path
for current evidence.

## License

Released under the [MIT License](LICENSE).
