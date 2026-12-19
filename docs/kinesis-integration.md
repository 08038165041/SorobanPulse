# AWS Kinesis Integration — Per-Shard Checkpoints & Bounded Failover Recovery

SorobanPulse supports persisting per-shard AWS Kinesis Data Streams checkpoints with bounded failover recovery so event delivery resumes predictably after worker restarts or shard lease expiry.

## Endpoints

- `POST /v1/subscriptions/{id}/integrations/kinesis/checkpoints`
  - Persists a validated checkpoint (`stream_name`, `shard_id`, `sequence_number`, `owner_id`, optional `payload_bytes`, optional `lease_ttl_secs`).
  - Enforces monotonic sequence progression per shard, bounded payload size (`<= 1 MiB`), and bounded lease TTL (`5s..=300s`).
- `GET /v1/subscriptions/{id}/integrations/kinesis/checkpoints?stream_name=<name>[&shard_id=<id>]`
  - Lists persisted per-shard checkpoints, lease expirations, failover attempt counts, and lifecycle states (`active`, `recovering`, `exhausted`, `closed`).
- `POST /v1/subscriptions/{id}/integrations/kinesis/failover`
  - Reclaims an expired shard lease for `new_owner_id` and executes bounded failover recovery.
  - Active leases held by another worker return `409 Conflict`.
  - Failover retries are bounded by `MAX_KINESIS_FAILOVER_RETRIES` (max `5`) with bounded exponential backoff (`<= 30s`). Exhausted shards transition to `exhausted` and return `429 Too Many Requests`.

## Security & Operational Runbook

- **Credential & SigV4 Redaction**: AWS access keys (`AKIA*`, `ASIA*`), `Credential=`, `Signature=`, `X-Amz-Security-Token`, and `Authorization` headers are stripped from provider errors before logging or returning responses.
- **Recovery Procedure for `exhausted` Shards**:
  1. Inspect shard state via `GET /v1/subscriptions/{id}/integrations/kinesis/checkpoints`.
  2. Verify upstream Kinesis stream health and IAM permissions in AWS.
  3. Commit a verified sequence number via `POST /v1/subscriptions/{id}/integrations/kinesis/checkpoints` to reset the shard to `active` and `failover_attempts = 0`.
