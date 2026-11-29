# Contract conventions

Draft only. OpenAPI 3.1 and AsyncAPI 3.0 are encoded in JSON syntax (valid YAML 1.2). GraphQL SDL is a separate transport projection. All transports share domain logic; JSON Schemas define persisted data documents.

## Query semantics

REST filters is a percent-encoded JSON array of predicates; GraphQL uses typed inputs. AND across predicates; maximum 20 predicates, IN accepts 1–100 scalar values, other operators accept a single non-null scalar. Enforce field types, allowlists, query cost and depth, including in GraphQL. Price bounds are inclusive calendar dates. Sort comma-separated allowlisted fields with optional minus prefix and deterministic snapshot-local tie breaker. Cursor integrity protected, binds version, filters, sort and expiry; never silently switch snapshots. Default limit 100, maximum 1000 (benchmark before approval). Decimal and GraphQL Long serialize as decimal strings. Dates ISO calendar dates, timestamps RFC3339 UTC.

## Identity and errors

Anonymous access is supported. Optional X-API-Key identifies quota principal; an invalid supplied key returns HTTP 401 INVALID_API_KEY with WWW-Authenticate, never anonymous fallback. Health is unauthenticated. RateLimit-Reset is seconds. REST problem type and code/status triples are constrained by error-codes.json; GraphQL uses extensions.code for execution errors. Invalid credentials are HTTP transport errors before GraphQL execution. Disabled datasets remain discoverable but data operations return 403 DATASET_DISABLED; invalid download format is 400 UNSUPPORTED_FORMAT (a query parameter, not request media type). WebSocket close codes are distinct; see ../docs/event-delivery.md. GraphQL field errors may occur in HTTP 200. Never expose secrets or raw upstream errors. Registry activation requires approval and a known license, plus operational gates.

## Caching and download integrity

Explicit-version manifest, schema and deterministic export representations: Cache-Control: private, max-age=86400, immutable. Retain versions for at least cache lifetime and review takedown policy before enabling this caching. Latest aliases, record pages containing freshness or expiring cursors, and mutable version listings: private, no-cache. Other endpoints and errors: no-store. Use private rather than public caches to avoid replaying per-caller quota headers across identities. ETag covers the selected representation; use strong ETags for export bytes and weak validators where appropriate for JSON. Cached REST envelopes carry X-Request-ID in headers, not per-request body fields; GraphQL requestId remains uncached. Quota headers on locally cached responses are historical, not live balances. Apply authorization/quota checks before origin conditional requests; 304 carries validator and cache policy. Never cache mutable freshness as immutable.

Downloads stream CSV or NDJSON. Only Parquet supports byte ranges: Range requires explicit version (400 otherwise). Return stable strong ETag and Accept-Ranges on 200/206, Link to public manifest and X-Dataset-Version on both. If-Range mismatch returns full 200 for the pinned version; client must replace partial bytes, not append. 416 supplies Content-Range with total length. No silent version substitution; if version unavailable return error. No signed URL infrastructure assumed. Never expose internal storage keys. Public manifest endpoint /v1/datasets/{id}/manifest?version=... is version-pinned.

## Validation

Reviewer reports OpenAPI external refs, GraphQL SDL, five JSON Schema metaschemas, registry instance and AsyncAPI CLI passing at 1258ef5 (also earlier at e7e6b44). These are reviewer-provided results, not independently reproduced. Revised contracts need fresh validation. Runtime parity, auth, caching, resume, error mapping and negative fixtures remain untested. AsyncAPI 3.0 retained pending separately validated upgrade.
