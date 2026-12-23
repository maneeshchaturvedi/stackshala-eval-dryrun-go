# Billing & Sync Bridge — Design Write-Up

## Problem interpretation & architecture
I implemented the Billing & Sync Bridge as a single dependency-free Go HTTP service (`main.go`) listening on `127.0.0.1:$PORT`.

## Key NFR priorities
1. **Security & tenant isolation:** Every `/v1/*` endpoint authenticates the caller via `Authorization: Bearer tok-<tenant_id>` and scopes reads and writes to the authenticated tenant ID. Request bodies are capped at 1 MiB (`413 Payload Too Large`) and JSON parse failures return clean `400` responses without stack traces.
2. **Reliability & fault isolation:**
   - `/v1/sync` wraps retries against `$LEGACY_API_URL` inside a strict 2.5-second total request deadline (`context.WithTimeout`) and 900ms per-attempt client timeout, retrying transient `502`/`503`/`504` responses up to 3 times while failing fast on client errors.
   - `POST /v1/records` supports `Idempotency-Key` deduplication per tenant and persists state durably across process restarts so duplicate billing records are never created on retry.

## Consciously deferred for v1
- Multi-instance horizontal scaling with PostgreSQL row-level locking and transactional outbox workers (deferred for v2 once throughput exceeds a single node).
- Per-tenant distributed rate limiting in Redis.
