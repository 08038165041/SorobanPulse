# Redis Cluster Event Publisher — Topology Refresh Runbook

SorobanPulse's Redis Cluster event publisher maintains a validated slot-to-node topology snapshot (`16,384` hash slots) and automatically refreshes topology on staleness, `MOVED` redirects, and `CLUSTERDOWN` recovery.

## Endpoints

- `POST /v1/subscriptions/{id}/integrations/redis-cluster`
  - Configures seed nodes (`host:port`), optional ACL `username`/`password` (sealed at rest via `integration_secrets`), `channel_prefix`, `refresh_interval_secs` (clamped to `5s..=3600s`), `max_retries` (clamped to `1..=5`), and `tls_enabled`.
- `GET /v1/subscriptions/{id}/integrations/redis-cluster`
  - Returns sanitized configuration with masked credentials and credential-stripped seed endpoints.
- `POST /v1/subscriptions/{id}/integrations/redis-cluster/topology/refresh`
  - Triggers a bounded topology refresh check (set `{"force": true}` to bypass the routine refresh cooldown).

## Redirect & Retry Semantics

- **Hash Slot Routing**: Keys are routed using standard CRC16-CCITT (`crc16(key) % 16384`) with `{hash_tag}` support.
- **`MOVED` Redirects**: Trigger a forced topology refresh and retry on the new slot owner, bounded by `max_retries` (`<= 5`).
- **`ASK` Redirects**: Route only the immediate retry to the migrating target node without mutating the cached topology.
- **`CLUSTERDOWN` / Timeouts**: Retried up to `max_retries`; all provider errors are sanitized to strip `AUTH` tokens and URI credentials (`redis://user:pass@host:port`) before logging or returning responses.
- **Payload & Topology Bounds**: Payloads are capped at `512 KiB` (`MAX_REDIS_EVENT_PAYLOAD_BYTES`) and topology snapshots at `256` nodes (`MAX_REDIS_TOPOLOGY_NODES`).
