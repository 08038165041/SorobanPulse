# Background Job Framework

Use one job abstraction for exports, replays, re-encryption, masking, and maintenance work.

Jobs should include idempotency keys, retry policy, status, progress, and structured error details.

## Bounded Queue-Depth and Oldest-Item Metrics

`JobScheduler` tracks named background job queues with strict capacity and cardinality bounds so operators can monitor backlog growth and queue latency safely.

### Configuration

| Environment Variable | Default | Bounds | Description |
|---|---|---|---|
| `BACKGROUND_JOB_QUEUE_MAX_DEPTH` | `10000` | `1..=1000000` | Default maximum depth per tracked queue |
| `BACKGROUND_JOB_MAX_TRACKED_QUEUES` | `128` | `1..=1024` | Upper bound on distinct queue label values |

### Prometheus Metrics

- `soroban_pulse_background_job_queue_depth{queue="<name>"}` — Current bounded depth of pending items.
- `soroban_pulse_background_job_queue_capacity{queue="<name>"}` — Configured maximum capacity.
- `soroban_pulse_background_job_queue_oldest_item_age_seconds{queue="<name>"}` — Age in seconds of the oldest queued item (`0` when empty).
- `soroban_pulse_background_job_queue_high_water_mark{queue="<name>"}` — Peak depth observed.
- `soroban_pulse_background_job_queue_dropped_total{queue="<name>"}` — Items rejected when the queue is at capacity.

Queue snapshots are also included under the `queues` array in `GET /v1/admin/jobs`.
