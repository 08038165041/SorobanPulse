# RFC 9457 Problem Details

HTTP errors should use `application/problem+json` with:

- `type`
- `title`
- `status`
- `detail`
- `instance`
- `trace_id`


## Consolidated Event Handler Error Codes (#1759)

Event streaming and replay handlers (`stream_events`, `stream_events_by_contract`,
`stream_events_multi`, and `replay_events`) map all failures through `AppError`
using `application/problem+json`:

- `SSE_LIMIT_EXCEEDED` (`503 Service Unavailable`) — global SSE connection limit reached
- `SSE_IP_LIMIT_EXCEEDED` (`429 Too Many Requests`) — per-IP SSE connection limit reached
- `CONFLICT` (`409 Conflict`) — optimistic concurrency / version conflict
- `VALIDATION_ERROR` (`400 Bad Request`) — invalid query/path/body parameters (with optional `validation_errors`)
- `FORBIDDEN` (`403 Forbidden`) — action restricted to active indexer or privileged role
- `INTERNAL_ERROR` (`500 Internal Server Error`) — sanitized database/internal errors with `correlation_id`
