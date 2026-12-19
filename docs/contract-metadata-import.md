# Contract Metadata Registry: Versioned Schema Validation & Bulk Import Preview

Issues #1774 and #1775 harden bulk contract metadata registry imports (`POST /v1/admin/contracts/metadata/import`) with versioned Draft-07 JSON Schema validation and a side-effect-free dry-run preview mode.

## Versioned JSON Schema Validation (#1774)

All untrusted contract metadata entries are validated before any database write:

- **Supported schema versions**: `v1` (default when `schema_version` is omitted) and `v2`.
- **Unknown versions**: Unsupported or malformed `schema_version` values fail explicitly with `400 Bad Request` rather than falling back silently.
- **Strict properties**: `additionalProperties: false` prevents untrusted payloads from smuggling unknown fields.
- **Canonical contract IDs**: Each `contract_id` is trimmed, upper-cased, and verified against Stellar's 56-character `C...` strkey format and CRC16-XModem checksum.
- **Network & spec-version boundaries (`v2`)**:
  - `network` must be one of `mainnet`, `testnet`, `futurenet`, or `standalone`. When the request specifies `?network=<net>`, any entry declaring a different network is rejected.
  - `spec_version` is validated as `v<positive-int>` (e.g. `v1`, `v2`).
  - If an entry declares `schema_version`, it must match the requested import `schema_version`.
- **URL safety**: `project_url` and `source_repo` must be valid absolute `http://` or `https://` URLs with a host.
- **Batch bounds & deduplication**: Requests are bounded to `500` entries and reject duplicate canonical `contract_id` values within the same batch.

### Inspecting the Active Schema

```http
GET /v1/admin/contracts/metadata/schema?version=v2
```

Returns:

```json
{
  "schema_version": "v2",
  "supported_versions": ["v1", "v2"],
  "schema": {
    "$schema": "http://json-schema.org/draft-07/schema#",
    "type": "object",
    "additionalProperties": false,
    "required": ["contract_id", "name"],
    "properties": { "...": "..." }
  }
}
```

## Bulk Import Preview Mode (#1775)

Pass `preview=true` to validate an import payload and compute a deterministic diff against the current registry without mutating the database or invalidating caches:

```http
POST /v1/admin/contracts/metadata/import?preview=true&schema_version=v2&network=mainnet
Content-Type: application/json

[
  {
    "contract_id": "CA7QYNF7SOWQ3GLR2BGMZEHXAVIRZA4KVWLTJJFC7MGXUA74P7UJUWDA",
    "name": "Soroban DEX Router",
    "network": "mainnet",
    "spec_version": "v2",
    "tags": ["dex", "router"],
    "verified": true
  }
]
```

### Preview Response

Each item is classified as `create`, `update` (with per-field `before`/`after` diffs), `unchanged`, or `invalid` (with structured per-field validation errors):

```json
{
  "preview": true,
  "schema_version": "v2",
  "network": "mainnet",
  "valid": true,
  "summary": {
    "total": 1,
    "to_create": 0,
    "to_update": 1,
    "unchanged": 0,
    "invalid": 0
  },
  "items": [
    {
      "index": 0,
      "contract_id": "CA7QYNF7SOWQ3GLR2BGMZEHXAVIRZA4KVWLTJJFC7MGXUA74P7UJUWDA",
      "action": "update",
      "changes": [
        { "field": "verified", "before": false, "after": true }
      ]
    }
  ]
}
```

When `preview` is omitted or `false`, existing write behavior is preserved: valid batches are persisted and return `{"imported": <count>, "schema_version": "<version>", "preview": false}`; invalid batches are rejected with `400` and zero partial writes.
