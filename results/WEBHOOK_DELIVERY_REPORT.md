# Webhook Delivery Benchmark

Generated: `2026-08-04T21:23:45.885582+00:00`
Revision: `5f3059b78aecab0ffac3cb46f786cca5eda52a30`
Tracked working-tree changes included: `False`
Python: `3.13.7`

## Result

All scenario gates passed: **True**
Regression suite: **112 passed in 20.06s**

| Scenario | Delivered | Retried | DLQ | Attempts | Duplicate effects | Gate |
|---|---:|---:|---:|---:|---:|---|
| baseline | 20 | 0 | 0 | 20 | 0 | True |
| transient_500 | 1 | 1 | 0 | 3 | 0 | True |
| rate_limit_429 | 1 | 1 | 0 | 2 | 0 | True |
| permanent_422 | 0 | 0 | 1 | 1 | 0 | True |
| commit_before_ack_loss | 1 | 1 | 0 | 2 | 0 | True |
| worker_death | 1 | 1 | 0 | 1 | 0 | True |
| manager_restart | 1 | 0 | 0 | 1 | 0 | True |
| slow_worker | 20 | 0 | 0 | 20 | 0 | True |

## Measured observations

- Baseline: 20 local events delivered at 53.02 events/s; delivery latency p50/p95/p99 was 175.36/285.53/297.78 ms.
- Commit-before-ack ambiguity: 2 HTTP attempts, 1 duplicate receiver acknowledgement, 1 logical side effect, and 0 duplicate effects.
- Worker death: 1 task reclaimed, 0 lost, recovery completed in 303.15 ms.
- Manager restart: 1 persisted delivery recovered in 126.56 ms.
- Slow worker: drain action occurred in 672.33 ms; measured p99 changed from 617.6 ms before drain to 14.84 ms for the post-drain sample.

## Reproduce

```bash
python -m demo.webhook_delivery
python -m demo.webhook_delivery --scenario commit_before_ack_loss
python -m demo.webhook_delivery --scenario slow_worker
```

## Boundary

These are deterministic local, single-machine measurements against a loopback receiver. The platform demonstrates at-least-once delivery and receiver-side effect idempotency for the controlled receipt protocol. It does not claim exactly-once network delivery, public-endpoint SSRF safety, multi-tenant isolation, or cloud-scale throughput.
