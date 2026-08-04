# Failure Injection

All scenarios are deterministic, local, and use real loopback TCP, UDP, HTTP,
and temporary or in-memory SQLite databases. They do not call the public internet.

## Run

```bash
# Run all scenarios, rerun pytest, and regenerate results
python -m demo.webhook_delivery

# Inspect one controlled ambiguity scenario
python -m demo.webhook_delivery --scenario commit_before_ack_loss

# Inspect SLO-driven worker drain
python -m demo.webhook_delivery --scenario slow_worker
```

## Matrix

| Scenario | Injection | Expected evidence |
|---|---|---|
| `baseline` | Receiver always returns 200 | Delivered count, throughput, p50/p95/p99 |
| `transient_500` | First two calls return 500 | Three attempts and final delivery |
| `rate_limit_429` | First call returns 429 | Pressure classification and final delivery |
| `permanent_422` | First call returns 422 | One attempt and dead-letter state |
| `commit_before_ack_loss` | Receiver commits, then delays response past timeout | Duplicate attempt, one effect, zero duplicate effects |
| `worker_death` | Assigned worker stops during a pre-send delay | Retry counter, reclaimed count, recovery time, zero lost tasks |
| `manager_restart` | Manager closes with one pending SQLite job | Persisted recovery count and completion state |
| `slow_worker` | One worker adds a controlled 600 ms pre-delivery delay | SLO detection-to-action time, drain action, before/after p99 |

## Artifact provenance

`results/webhook_delivery_metrics.json` is the machine-readable source for every
reported value. `results/webhook_incident_timeline.jsonl` contains scenario events
with timestamps. `results/WEBHOOK_DELIVERY_REPORT.md` is generated from the same
metrics payload.

The payload records the Python version, platform, base Git revision, whether
tracked working-tree changes were included, test command, test count, run time,
and the single-machine localhost boundary. Latency and throughput vary by machine;
only values from a fresh successful run should be quoted.
