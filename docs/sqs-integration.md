# AWS SQS integration

Enable the `sqs` feature and set:

- `AWS_REGION`
- `SQS_QUEUE_URL`
- optional `SQS_DLQ_URL`
- optional `SQS_BATCH_SIZE` from 1 to 10

The publisher signs requests with AWS SigV4 using `AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY`, and optional `AWS_SESSION_TOKEN`. Messages are
serialized Soroban events. Failed batch entries are copied to `SQS_DLQ_URL`
when configured.

## Dead-Letter Replay Visibility & Operator Controls (#1785)

Operators can inspect, dry-run, replay, and discard SQS dead-letter deliveries
per subscription without exposing AWS credentials or SigV4 signing headers:

- **List DLQ deliveries & summary**:
  `GET /v1/subscriptions/{id}/integrations/sqs/dlq?status=pending&limit=50&offset=0`
  - Supported `status` values: `pending`, `replaying`, `replayed`, `exhausted`, `discarded`.
  - Queue URLs have userinfo, query parameters, and fragments stripped.
  - Failure reasons and replay errors are sanitized to redact `Credential=`, `Signature=`, `X-Amz-Security-Token`, `Authorization`, and AWS key strings, and truncated to 512 characters.
- **Replay (or dry-run) DLQ deliveries**:
  `POST /v1/subscriptions/{id}/integrations/sqs/dlq/replay`
  ```json
  {
    "delivery_ids": ["00000000-0000-0000-0000-000000000001"],
    "max_attempts": 5,
    "dry_run": true
  }
  ```
  - Batch size is bounded to `1..=50` deliveries per request.
  - Replay attempts are bounded to `1..=5` (`MAX_SQS_DLQ_REPLAY_ATTEMPTS`), transitioning deliveries that reach the limit to `exhausted`.
  - Payloads are validated against the 256 KiB SQS message limit before redrive.
- **Discard poisoned deliveries**:
  `POST /v1/subscriptions/{id}/integrations/sqs/dlq/discard`
  ```json
  {
    "delivery_ids": ["00000000-0000-0000-0000-000000000001"],
    "reason": "Malformed downstream payload; replaced by backfill"
  }
  ```
  - Already-`replayed` deliveries are never discarded.

### Operator Runbook

1. Inspect `GET /v1/subscriptions/{id}/integrations/sqs/dlq` to check `summary.pending` and `summary.exhausted`.
2. Run `POST .../sqs/dlq/replay` with `"dry_run": true` to confirm which deliveries are eligible.
3. Re-run with `"dry_run": false` once the downstream consumer or IAM policy issue is resolved.
4. For poison-pill messages stuck in `exhausted`, call `POST .../sqs/dlq/discard` with a short audit `reason`.
