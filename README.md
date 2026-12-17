<p align="center"><img src="docs/assets/brand/logo-horizontal.svg" alt="SorobanPulse" width="360"></p>

# Soroban Pulse

<p align="center">
  <a href="https://codespaces.new/Soroban-Pulse/SorobanPulse?quickstart=1">
    <img src="https://github.com/codespaces/badge.svg" alt="Open in GitHub Codespaces" />
  </a>
  <a href="LICENSE">
    <img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="License: MIT" />
  </a>
  <!-- Status badges: enable once the CI and docs workflows are valid again (see "Project status"). -->
  <!-- <a href="https://github.com/Soroban-Pulse/SorobanPulse/actions/workflows/ci.yml">
    <img src="https://github.com/Soroban-Pulse/SorobanPulse/actions/workflows/ci.yml/badge.svg" alt="CI status" />
  </a>
  <a href="https://github.com/Soroban-Pulse/SorobanPulse/actions/workflows/docs.yml">
    <img src="https://github.com/Soroban-Pulse/SorobanPulse/actions/workflows/docs.yml/badge.svg" alt="Docs status" />
  </a> -->
</p>

A lightweight Rust backend service that indexes Soroban smart contract events on the Stellar network and exposes them via a REST API.

## Project status

> **⚠️ `main` is not currently in a buildable state.** A fresh clone fails to build (manifest parse error, missing dependencies) and the CI workflow is invalid, so no status badge is shown yet. We are tracking the work to restore a green build in the **[Restore green build & CI epic](https://github.com/Soroban-Pulse/SorobanPulse/issues?q=is%3Aissue+label%3Aci+green-build)**.

Until that epic is closed:

- Treat the quick start below as **aspirational** — see [docs/onboarding.md](docs/onboarding.md) for known first-build fixes.
- CI and Docs status badges will be re-enabled once the workflows are valid.
- Feature completeness varies by subsystem: see **[Feature maturity](docs/feature-maturity.md)** for what is Stable, Beta, Experimental or Planned.

## Tech Stack

The list below mirrors the dependencies declared in [`Cargo.toml`](Cargo.toml):

- **Rust** + **Axum** 0.8 / **tower-http** (web framework, WebSockets via `axum::extract::ws`)
- **Tokio** (async runtime)
- **PostgreSQL** + **SQLx** (database + migrations)
- **utoipa** (OpenAPI generation), **async-graphql** (GraphQL — experimental, see [feature maturity](docs/feature-maturity.md))
- **metrics** + **metrics-exporter-prometheus** (Prometheus metrics)
- **Stellar Soroban RPC** + **stellar-xdr** 26 (event source and XDR decoding)
- Optional integrations behind cargo features: `kafka`, `pubsub`, `kinesis`, `archive` (S3), `parquet`, `redis-queue`, `lua`, `otel`

## Architecture

![SorobanPulse System Architecture](docs/architecture.svg)

For a full walkthrough of components, data flow, and deployment patterns, see [docs/architecture.md](docs/architecture.md).

The system follows this high-level flow:
- **Stellar RPC** → **Indexer** → **PostgreSQL** → **REST API/SSE** → **Clients**

Key features:
- Multi-replica advisory lock mechanism for safe concurrent indexing
- Real-time event streaming via Server-Sent Events (SSE)
- Webhook delivery with retry logic and HMAC signature verification
- Property-based and mutation testing for quality assurance
- API contract testing for client-server compatibility

## Project Structure

```
SorobanPulse/
├── src/                   # Rust backend service (100+ modules)
│   ├── main.rs            # Binary entry point — wires everything together
│   ├── lib.rs             # Library crate root (shared by tests and binaries)
│   ├── middleware/        # Axum middleware stack (auth, rate-limit, security headers, …)
│   ├── models/            # Shared data types (Event, RPC shapes, notification types)
│   ├── codegen/           # OpenAPI, webhook, and subscription code generators
│   ├── warehouse/         # Data warehouse export (BigQuery, Snowflake)
│   ├── crypto/            # Cryptographic primitives (HMAC, encryption, quantum-ready)
│   ├── costs/             # Per-tenant cost tracking and forecasting
│   └── bin/               # Stand-alone utility binaries (gen_openapi, schema_cli, …)
├── migrations/            # 140+ SQLx migration files (up + down)
├── tests/                 # Integration, e2e, contract, property, and security tests
├── benches/               # Criterion micro-benchmarks (pagination, DB queries, compression)
├── sdk/                   # Client SDKs: TypeScript, Python, Go, JavaScript
├── cli/                   # `spulse` command-line tool (Rust)
├── frontend/              # React event-explorer UI (Vite + TypeScript)
├── dashboard/             # Built-in ops dashboard served at /ui
├── packages/feed-widget/  # <soroban-pulse-feed> embeddable web component
├── web/                   # Public-facing marketing / docs site
├── vscode-extension/      # VS Code extension for contract event inspection
├── helm/                  # Helm chart for Kubernetes deployment
├── terraform/             # Terraform IaC (AWS, GCP, multi-region)
├── k8s/                   # Raw Kubernetes manifests (deployment, HPA, Istio, Linkerd)
├── gitops/                # ArgoCD application definitions
├── edge/                  # Cloudflare Worker edge-cache layer
├── fuzz/                  # cargo-fuzz targets
├── design/                # Design tokens and component CSS
├── scripts/               # Helper shell scripts (CI checks, backups, migrations)
├── docs/                  # All documentation (architecture, runbooks, ADRs, guides)
└── notification_templates/ # Handlebars email templates (i18n)
```

For a detailed breakdown of every `src/` module grouped by domain, see **[docs/module-map.md](docs/module-map.md)**.

See [docs/schema.md](docs/schema.md) for a detailed description of the database schema, indexes, constraints, and an ER diagram.

## Documentation

The published documentation site is built from [`docs/SUMMARY.md`](docs/SUMMARY.md), which is the authoritative table of contents. Every user and operator page is linked from it; planning and design material lives under [`docs/adr/`](docs/adr/README.md) and [`docs/design/`](docs/design/README.md), and superseded pages are kept in [`docs/archive/`](docs/archive/README.md).

### Getting started

- [Tutorial: token transfer alert bot](docs/tutorials/token-alert-bot.md) — index a testnet token and post large transfers to Discord.
- [Developer onboarding guide](docs/onboarding.md) — start here if you're new: a day-1 checklist and fixes for the most common first-build issues.
- [Development environment setup](docs/development-setup.md) — OS-specific setup, IDE/editor configuration, pre-commit hooks, debugging tools, and performance profiling.
- [Stellar & Soroban glossary](docs/glossary.md) — plain-language definitions of ledger, TOID, ScVal, XDR, Strkey, SAC, SEP-41, TTL/archival, RPC retention, and Soroban events 101.

### User guide

- [Configuration reference](docs/configuration.md) — every environment variable with its type, default and feature flag.
- [SDK integration guide](docs/sdk-integration-guide.md) — using the TypeScript, Python, and Go SDKs: auth, subscriptions, streaming, and error handling.
- [Subscription best practices](docs/subscription-best-practices.md) covers filter optimization, delivery frequency, retry/backoff guidance, performance benchmarks, monitoring, common patterns, and anti-patterns.
- [Contract event schemas](docs/contract-event-schemas.md) documents Stellar contract event patterns, XDR encoding, event data types, examples, and validation rules.
- [Platform integration guide](docs/guides/integration-guide.md) — GitHub, Discord, Slack and Telegram notification setup.
- [Web dashboard](docs/dashboard.md) — the built-in UI served at `/ui` (`SERVE_DASHBOARD=true`), its caching and Content-Security-Policy.
- [Embeddable feed widget](packages/feed-widget/README.md) — the `<soroban-pulse-feed>` web component for showing contract activity on your own site, including CORS and API-key guidance.
- [Video tutorials and demonstrations](docs/video-tutorials.md) — the onboarding, API, operations, and troubleshooting video series index and recording scripts.

### Operator guide

- [Deployment guide](docs/deployment.md) — TLS termination options and production security guidance.
- [Troubleshooting decision tree](docs/troubleshooting-guide.md) — symptom-first navigation into the detailed [troubleshooting guide](docs/troubleshooting.md) and runbooks.
- [Data retention policy](docs/data-retention.md) explains default retention periods, archival, GDPR procedures, deletion workflows, and audit trail retention.
- [Multi-deployment architecture](docs/multi-deployment-architecture.md) covers geo-redundancy, failover, cross-region sync, multi-cloud deployment, and consistency trade-offs.

### Reference

- [Module map](docs/module-map.md) — every `src/` module grouped by domain with one-line descriptions and "where do I start?" guidance.
- [Feature maturity](docs/feature-maturity.md) — every subsystem rated Stable / Beta / Experimental / Planned, with links to tracking issues. **Read this before relying on a feature.**
- [Cargo feature matrix](docs/features.md) — every cargo feature, what it enables, its dependencies, and how to build custom images.
- [SDK development guide](docs/sdk-development.md) — building and extending the SDKs themselves: architecture, per-language tutorials, and webhook verification.

### Design and history

- [Architecture Decision Records](docs/adr/README.md) — the numbered, reviewed record of architectural decisions and their trade-offs.
- [Design documents](docs/design/README.md) — design system, component specs and other forward-looking design material. Brand assets are in [docs/assets/brand](docs/assets/brand/README.md).
- [Archived documentation](docs/archive/README.md) — historical implementation reports and superseded pages kept for reference.

## Setup

### 1. Prerequisites

- Rust (stable)
- PostgreSQL 14+
- `sqlx-cli` (optional, for manual migrations)

### 2. Configure environment

Copy the provided `.env.example` template to a new file named `.env`:

```bash
cp .env.example .env
```

Open the newly created `.env` file in your editor and fill in your own real values. Be sure to replace the placeholder credentials (e.g., `<USER>`, `<PASSWORD>`) with your actual database and network details.

For the full list of all environment variables with defaults and descriptions, see **[docs/configuration.md](docs/configuration.md)**.

The table is auto-generated from `src/config.rs` — run `make gen-env-docs` to refresh it.

The most common variables to set are:

| Variable | Description | Default |
|---|---|---|
| `DATABASE_URL` | PostgreSQL connection string | required |
| `STELLAR_RPC_URL` | Soroban RPC endpoint | `https://soroban-testnet.stellar.org` |
| `PORT` | HTTP server port | `3000` |
| `API_KEY` | Optional key for API authentication | (disabled) |
| `RUST_LOG` | Log verbosity level | `info` |
The essentials:

- `DATABASE_URL` — PostgreSQL connection string (required)
- `STELLAR_RPC_URL` — Soroban RPC endpoint (default `https://soroban-testnet.stellar.org`)
- `START_LEDGER` — ledger to start indexing from (default `0` = latest)
- `PORT` — HTTP server port (default `3000`)
- `API_KEY` / `ADMIN_API_KEY` — API and admin authentication (disabled when unset)
- `RUST_LOG` — log verbosity (default `info`)

Every other setting is listed in the [configuration reference](docs/configuration.md), which is generated from `src/config/reference.rs` (`make gen-config-docs`) and checked in CI.

> **Note on Authentication:** You can enable optional API key authentication by setting the `API_KEY` environment variable. When set, all requests (except `/health` and `/healthz/*` endpoints) will require either an `Authorization: Bearer <API_KEY>` or an `X-Api-Key: <API_KEY>` header. If `API_KEY` is unset or omitted from your configuration, authentication is bypassed and all requests pass through.

> **Note on Admin Authentication:** The administrative endpoints under `/v1/admin/*` (pause/resume the indexer, replay, anonymize, schema/ABI management) are protected by a separate `ADMIN_API_KEY`, **independent of `API_KEY`**. This ensures admin operations stay locked down even if `API_KEY` is misconfigured or unset.
>
> - A request to an admin endpoint with **no key** returns **401 Unauthorized**.
> - A request with a **regular `API_KEY`** (but not the admin key) returns **403 Forbidden**.
> - A request with the **`ADMIN_API_KEY`** is allowed.
>
> Send the admin key the same way as a regular key (`Authorization: Bearer <ADMIN_API_KEY>` or `X-Api-Key: <ADMIN_API_KEY>`). Set `ADMIN_API_KEY_SECONDARY` to rotate the admin key without downtime. When `ADMIN_API_KEY` is unset, admin endpoints fall back to the regular `API_KEY` gate for backward compatibility.

### 3. Quick start (one command)

```bash
make dev
```

`make dev` starts PostgreSQL via `docker compose up -d`, runs the service with `cargo run`, waits for `/healthz/ready` to report healthy, and then opens the built-in dashboard at <http://localhost:3000/ui> (`SERVE_DASHBOARD=true`). Press `Ctrl-C` to stop the service; run `make docker-down` to stop the database.

> This target is validated end-to-end by the CI smoke job. If it fails on your machine, see [docs/onboarding.md](docs/onboarding.md).

### 4. Run with Docker Compose

```bash
make docker-up
```

### 5. Run locally

```bash
# Start PostgreSQL, then:
make run
```

Migrations run automatically on startup.

### 6. Common tasks

```bash
make help   # list all available targets with descriptions
make build  # compile
make test   # run the full test suite
make lint   # clippy with warnings as errors
make fmt    # format source code
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for the full developer workflow.

### Testing & Quality Assurance

The project employs a comprehensive testing strategy across multiple dimensions:

- **Unit & Integration Tests**: Standard test suite (`make test`)
- **Property-Based Tests**: Discover edge cases with `proptest` — see [docs/property-based-testing.md](docs/property-based-testing.md)
- **Mutation Testing**: Evaluate test coverage quality with `cargo-mutants` — see [docs/mutation-testing.md](docs/mutation-testing.md)
- **API Contract Tests**: Verify client-server API compatibility — see [docs/contract-testing.md](docs/contract-testing.md)
- **Security Tests**: OWASP Top 10, auth bypass, crypto verification, regression tests — see [docs/security-testing.md](docs/security-testing.md)

Run tests locally:
```bash
# Standard tests
make test

# Property-based tests (discover edge cases)
PROPTEST_CASES=10000 cargo test --test property

# Mutation tests (evaluate test quality)
cargo install cargo-mutants
make -f Makefile.mutations mutants

# Contract tests (verify API compatibility)
cargo test --test contract_tests

# Security tests (OWASP, auth bypass, crypto, regression — no DB needed)
make security-tests

# Full security suite (tests + dependency audit + secrets scan)
make security
```

### Web UI

A React front end with an event explorer, global search, status page, admin console and light/dark themes lives in [`frontend/`](frontend/README.md):

```bash
cd frontend && npm install && npm run dev   # http://localhost:5173
```

## API

All canonical routes are versioned under `/v1/`. The unversioned paths (`/events`, etc.) remain as deprecated aliases and return a `Deprecation: true` response header.

### Interactive Documentation

- **Swagger UI**: `GET /docs` — interactive API explorer
- **OpenAPI JSON**: `GET /openapi.json` — machine-readable OpenAPI 3.0 spec

### `GET /health` (backward-compatible alias)
`/health` is kept as a compatibility path and mirrors `/healthz/ready` semantics.

- `200 OK`: DB reachable and indexer not stalled
- `503 Service Unavailable`: DB unreachable or indexer stalled

### `GET /healthz/live`

- `200 OK`: process is running (no external checks)

```json
{ "status": "alive" }
```

### `GET /healthz/ready`

- `200 OK`: DB reachable and indexer not stalled
- `503 Service Unavailable`: DB unreachable or indexer stalled

```json
{ "status": "ok", "db": "ok", "indexer": "ok" }
```

### `GET /v1/events?page=1&limit=20&exact_count=false`
Returns paginated events across all contracts.

- **`exact_count`**: (Optional) Use `true` for a precise `COUNT(*)` result on a large dataset. Default is `false`, which provides an approximate count via PostgreSQL statistics for low-latency responses.
- **`event_type`**: (Optional) Filter by event type. Accepted values: `contract`, `diagnostic`, `system` (case-insensitive). Returns `400` for unknown values.
- **`from_ledger`**: (Optional) Return only events at or after this ledger sequence number.
- **`to_ledger`**: (Optional) Return only events at or before this ledger sequence number. Returns `400` if `from_ledger > to_ledger`.

#### NDJSON (newline-delimited JSON)

Send `Accept: application/x-ndjson` to receive one JSON object per line instead of a wrapped array. This allows streaming processing — consumers can start handling events before the full response is received.

```bash
# NDJSON — each line is a complete JSON event object
curl -H "Accept: application/x-ndjson" http://localhost:3000/v1/events

# Export as NDJSON (requires API key)
curl -H "Accept: application/x-ndjson" \
     -H "Authorization: Bearer $API_KEY" \
     http://localhost:3000/v1/events/export
```

Example NDJSON output:
```
{"id":"uuid1","contract_id":"CABC...","event_type":"contract","ledger":1234567,...}
{"id":"uuid2","contract_id":"CABC...","event_type":"contract","ledger":1234568,...}
```

Default JSON response:

```json
{
  "data": [
    {
      "id": "uuid",
      "contract_id": "CABC...",
      "event_type": "contract",
      "tx_hash": "abc123...",
      "ledger": 1234567,
      "timestamp": "2026-03-14T00:00:00Z",
      "event_data": { "value": {}, "topic": [] },
      "created_at": "2026-03-14T00:00:01Z"
    }
  ],
  "total": 100,
  "page": 1,
  "limit": 20,
  "approximate": true
}
```

### `GET /v1/events/{contract_id}`
Returns all events for a specific contract.

### `GET /v1/events/tx/{tx_hash}`
Returns all events from a specific transaction. If nothing has been indexed for that hash yet (including valid on-chain transactions that emitted no Soroban events), the response is **200 OK** with an empty `"data"` array — not **404**.

### `GET /v1/events/stream?contract_id=CABC...`
Server-Sent Events stream. New events are pushed to connected clients within one poll cycle of being indexed.

- **`contract_id`**: (Optional) Filter the stream to a specific contract.
- Returns `Content-Type: text/event-stream`.
- Each SSE message is a JSON-serialised event object.
- The connection is cleaned up automatically when the client disconnects.

#### Keep-alive and reconnection

The server emits a named `event: ping` every `SSE_KEEPALIVE_SECS` seconds (default: 15) so that reverse proxies and browsers do not close idle connections. The ping data is an RFC 3339 timestamp.

When the indexer shuts down, the server emits a final `event: close` before terminating the stream. Clients should treat this as a signal to reconnect.

The browser `EventSource` API reconnects automatically using the `Last-Event-ID` header. The server replays any events missed since that ID on reconnect.

```javascript
const es = new EventSource('/v1/events/stream');

es.addEventListener('ping', (e) => {
  // stream is alive, timestamp in e.data
});

es.addEventListener('close', () => {
  // server is shutting down — EventSource will reconnect automatically
});

es.onmessage = (e) => {
  const event = JSON.parse(e.data);
  console.log(event);
};
```

```bash
# Subscribe to all events
curl -N http://localhost:3000/v1/events/stream

# Subscribe to a specific contract
curl -N "http://localhost:3000/v1/events/stream?contract_id=CABC..."
```

### `GET /v1/events/stream/multi?contract_ids=C1,C2,C3`
Multiplexed SSE stream for multiple contracts over a single connection.

- **`contract_ids`**: Required. Comma-separated list of contract IDs to subscribe to.
- Each ID is validated; any invalid ID returns `400 Bad Request` with the list of invalid IDs.
- An empty `contract_ids` parameter returns `400 Bad Request`.
- Returns `Content-Type: text/event-stream`.

```bash
# Subscribe to two contracts simultaneously
curl -N "http://localhost:3000/v1/events/stream/multi?contract_ids=CABC...,CDEF..."
```

### Deprecated unversioned routes

The unversioned paths (`/events`, `/events/{contract_id}`, `/events/tx/{tx_hash}`, `/events/stream`) continue to work but return:

```
Deprecation: true
Link: </v1/events>; rel="successor-version"
```

**Deprecation Timeline:**
- **v0.x**: Unversioned routes remain functional with deprecation headers
- **v1.0**: Unversioned routes will be removed

Migrate to `/v1/` paths at your earliest convenience.

## How It Works

1. On startup, the app connects to PostgreSQL and runs migrations.
2. A background Tokio task (`indexer.rs`) polls the Soroban RPC `getEvents` method in a loop.
3. New events are inserted with `ON CONFLICT DO NOTHING` to avoid duplicates.
4. The Axum HTTP server runs concurrently, serving queries against the indexed data.

### Multi-replica advisory lock

When running multiple replicas, only one should index at a time. The indexer uses a Postgres session-level advisory lock (`pg_try_advisory_lock`) to elect a single leader:

- On startup each replica attempts to acquire the lock.
- The replica that succeeds becomes the **active indexer** and starts polling.
- Replicas that fail enter a **standby retry loop**, re-attempting every `INDEXER_LOCK_RETRY_SECS` seconds (default: 30).
- When the leader's DB connection is dropped (crash, restart, network partition), Postgres automatically releases the lock. A standby replica will acquire it within one retry interval and promote to leader with no manual intervention.
- The `soroban_pulse_indexer_is_leader` gauge is `1` on the active replica and `0` on standbys, making it easy to alert on split-brain or leaderless scenarios.

| Variable | Description | Default |
|---|---|---|
| `INDEXER_LOCK_RETRY_SECS` | How often standby replicas retry the advisory lock | `30` |

## Notes

- The indexer polls every 5 seconds when no new ledgers are available, and 10 seconds on error.
- `START_LEDGER=0` automatically starts from the latest ledger at boot time.
- All endpoints return JSON. Errors include an `"error"` field with a description.

## Observability

Prometheus alerting rules covering all key SLOs are defined in [`docs/alerts.yml`](docs/alerts.yml).

### Grafana Dashboard

A pre-built Grafana dashboard is available at [`docs/grafana-dashboard.json`](docs/grafana-dashboard.json). It covers all key operational metrics with alert thresholds matching `docs/alerts.yml`.

**To import:**

1. In Grafana, go to **Dashboards → Import**
2. Click **Upload JSON file** and select `docs/grafana-dashboard.json`
3. Select your Prometheus datasource from the dropdown
4. Click **Import**

The dashboard includes template variables for the Prometheus datasource and instance label, so it works in any Grafana instance without modification.

### Metrics

The service exposes Prometheus-compatible metrics at `GET /metrics`:

- `soroban_pulse_events_indexed_total` - Total number of events indexed
- `soroban_pulse_indexer_current_ledger` - Current ledger being processed
- `soroban_pulse_indexer_latest_ledger` - Latest ledger from RPC
- `soroban_pulse_indexer_lag_ledgers` - Lag between latest and current ledger
- `soroban_pulse_indexer_is_leader` - 1 if this replica holds the advisory lock (active indexer), 0 if standby
- `soroban_pulse_rpc_errors_total` - Total RPC errors
- `soroban_pulse_webhook_failures_total` - Total webhook delivery failures (all retries exhausted)
- `soroban_pulse_email_failures_total` - Total email notification failures
- `soroban_pulse_http_request_duration_seconds` - HTTP request duration by route, method, and status
- `soroban_pulse_rate_limit_rejected_total` - Total requests rejected by rate limiting (429 Too Many Requests)
- `soroban_pulse_sse_active_connections` - Number of currently active SSE connections
- `soroban_pulse_db_pool_size` - Current number of open database connections
- `soroban_pulse_db_pool_idle` - Number of idle database connections
- `soroban_pulse_db_pool_max` - Configured maximum database connections
- `soroban_pulse_process_memory_bytes` - Process RSS memory in bytes (Linux only, updated every 30 seconds)

### Distributed Tracing

When built with the `otel` feature, the service supports OpenTelemetry distributed tracing:

```bash
# Build with OpenTelemetry support
cargo build --features otel

# Configure the OTLP exporter endpoint
export OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317

# Run the service
cargo run --features otel
```

Each indexer poll cycle produces a root span with child spans for RPC and DB operations, allowing you to trace latency through the system in tools like Jaeger or Honeycomb.

### Structured Logging

Set `RUST_LOG_FORMAT=json` to output logs in JSON format for easier parsing by log aggregation tools:

```bash
export RUST_LOG_FORMAT=json
cargo run
```

## Performance

### Target SLOs

| Metric | Target |
|--------|--------|
| p99 latency (`GET /v1/events`) | < 200 ms at 100 req/s |
| Error rate | < 1% |

### Benchmarks

Criterion micro-benchmarks cover `PaginationParams::offset()` and `limit()`:

```bash
cargo bench
```

Results are written to `target/criterion/`. Run this after changes to `PaginationParams` to catch regressions. The CI pipeline runs `cargo bench` as a non-blocking step so historical results are preserved in the job logs.

#### Database Query Benchmarks

A second benchmark suite in `benches/db_queries.rs` measures real PostgreSQL query performance against a pre-seeded dataset of 10,000 events. It covers the four primary query scenarios:

| Benchmark | Query |
|---|---|
| `db/get_events_no_filter` | `GET /v1/events` — no filters, page 1 |
| `db/get_events_ledger_range` | `GET /v1/events?from_ledger=200&to_ledger=400` |
| `db/get_events_exact_count` | `GET /v1/events?exact_count=true` — `COUNT(*)` |
| `db/get_events_by_contract` | `GET /v1/events/contract/:id` — 500-event contract |

```bash
# Requires DATABASE_URL to point at a running Postgres instance
cargo bench --bench db_queries
```

##### Baseline Numbers (10,000-event dataset, local Postgres)

| Benchmark | Mean | p99 |
|---|---|---|
| `db/get_events_no_filter` | ~1.5 ms | ~2.5 ms |
| `db/get_events_ledger_range` | ~1.8 ms | ~3.0 ms |
| `db/get_events_exact_count` | ~3.5 ms | ~6.0 ms |
| `db/get_events_by_contract` | ~1.2 ms | ~2.0 ms |

> These numbers are indicative baselines measured on a local development machine. Your results will vary based on hardware, Postgres configuration, and dataset size. Use them as a regression reference — a significant increase after a schema or query change warrants investigation.

#### Compression Benchmarks

A benchmark in `benches/compression.rs` measures gzip compression time and ratio for typical event list responses at 10, 100, and 1000 events.

```bash
cargo bench --bench compression
```

##### Baseline Numbers (synthetic event JSON, local machine)

| Events | Uncompressed | Compressed | Ratio | Compression time |
|--------|-------------|------------|-------|------------------|
| 10     | ~1.5 KB     | ~0.6 KB    | ~2.5x | ~5 µs            |
| 100    | ~15 KB      | ~2.5 KB    | ~6x   | ~30 µs           |
| 1000   | ~150 KB     | ~12 KB     | ~12x  | ~250 µs          |

**Recommendation:** The default zlib level 6 (tower-http's `CompressionLayer` default) provides a good balance between CPU overhead and bandwidth savings. For responses of 100+ events the compression ratio exceeds 6x, making it strongly worthwhile. For very small responses (< 10 events, < 1 KB) the overhead is negligible either way. No adjustment to the default compression level is recommended.

### Load Testing

A [k6](https://k6.io) script targeting `GET /v1/events` lives in `tests/load/events.js`. It runs a 30-second constant-arrival-rate scenario at 100 req/s and asserts the SLOs above.

```bash
# Install k6: https://k6.io/docs/get-started/installation/
k6 run tests/load/events.js

# Point at a non-default host
k6 run -e BASE_URL=http://localhost:3000 tests/load/events.js
```

#### SSE Stream Load Testing

A separate k6 script in `tests/load/sse_stream.js` tests the `GET /v1/events/stream` endpoint under load. This endpoint has different characteristics than the REST API:
- Maintains long-lived connections
- Consumes broadcast channel slots
- Requires server to push data to all connected clients

The script tests two scenarios:

**Sustained Connections:** Establishes 50 concurrent SSE connections and holds them for 30 seconds, verifying:
- Connection establishment time (p99 < 500ms)
- Correct `Content-Type: text/event-stream` header
- Event delivery

**Connection Churn:** Rapidly connects and disconnects at 10 connects/sec for 20 seconds, verifying:
- Server handles connection lifecycle correctly
- No resource leaks under rapid churn
- Time-to-first-byte (p99 < 1s)

```bash
# Run SSE load tests
k6 run tests/load/sse_stream.js

# Point at a non-default host
k6 run -e BASE_URL=http://localhost:3000 tests/load/sse_stream.js
```

**SSE SLO Thresholds:**
- p99 connection establishment time: < 500ms
- p99 time-to-first-byte: < 1s
- Connection error rate: < 5%
- Connection churn error rate: < 5%

## Deployment

See [docs/deployment.md](docs/deployment.md) for TLS termination options (nginx, Caddy, AWS ALB) and production security guidance.

## Troubleshooting

**No log output after `cargo run`**
The service uses `RUST_LOG` to control log verbosity. If this variable is not set, you will see no output and may think the service is broken — it is not. Set it in your `.env` file or shell:

```bash
export RUST_LOG=info
cargo run
```

The service defaults to `info` level internally, but the environment variable must be present for the tracing subscriber to emit output. The `.env.example` file includes `RUST_LOG=info` — make sure you copied it to `.env`.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for development setup, branch naming, commit conventions, and the PR process.

## Community

- [Code of Conduct](CODE_OF_CONDUCT.md) — the Contributor Covenant 2.1 and how to report violations.
- [Governance](GOVERNANCE.md) — roles, how decisions and RFCs are made, and how to become a maintainer.
- [Maintainers](MAINTAINERS.md) — who owns which area of the codebase (mirrored in [`.github/CODEOWNERS`](.github/CODEOWNERS)).

## Security

Please **do not** report security vulnerabilities through public GitHub issues.
See [SECURITY.md](SECURITY.md) for supported versions and how to report a
vulnerability privately via GitHub Security Advisories.

## License

Soroban Pulse is licensed under the [MIT License](LICENSE). Unless you
explicitly state otherwise, any contribution you intentionally submit for
inclusion in this project is licensed as above, without any additional terms or
conditions.

## Handsoff notes

<!-- handsoff-issue-1702 -->
- #1702: [Fix] Invalidate contract caches after metadata and ABI mutations

<!-- handsoff-issue-1703 -->
- #1703: [Fix] Report per-row outcomes for partially invalid contract metadata imports

<!-- handsoff-issue-1704 -->
- #1704: [Fix] Make empty-page pagination metadata match the requested cursor

<!-- handsoff-issue-1705 -->
- #1705: [Fix] Emit empty time-series buckets consistently for sparse event windows
