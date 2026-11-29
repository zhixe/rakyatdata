# Ingestion pipeline blueprint

Status: proposed. Portfolio Engineering Standard v1.5.0. Scope unchanged: catalogue, PriceCatcher and required lookups, blood donations, MET forecast/warning/earthquake warning. All connectors remain disabled pending physical source inspection, license/privacy and approval. No live calls, production code or provider provisioning performed here.

## Scheduling and bounded execution

Finite worker invocations claim due jobs with fenced leases (see postgres-transaction-protocols.md). Derive schedule identity from dataset/source, partition and intended UTC slot; convert Malaysian calendar/month boundaries using Asia/Kuala_Lumpur, not worker timezone. Prevent overlap with unique job identity; retries retain identity. Separate fetch cadence from source observation grain. Use database clock for lease expiry. Capture approved source configuration revision, current generation and any semantic input pins before fetch; quality-only lookup pins are captured independently. Cancel on lost fence, deadline or exhausted capacity. No I/O in metadata publication locks.

MVP source policy (documentation evidence in government-data-registry.md and source-audit-02.md; proposed cadence, not verified SLA):
| Source | Unit of replacement | Scheduling |
|---|---|---|
| Catalogue datasets | complete registry snapshot | daily; verify physical fields |
| PriceCatcher | complete authoritative source month | daily after publication window; prior month revisit weekly proposed; historical corrections on approved manual/scheduled scan |
| Item/premise lookups | complete lookup snapshot | daily conditional check; independent dataset; pin for quality assessment, not fact normalization |
| Blood donations | complete source snapshot | daily; preserve all and component categories separately |
| MET forecast | complete forecast response | daily; forecast validity distinct from retrieval |
| MET warnings and earthquake warning | complete endpoint response | 15-minute coalesced managed-pilot checks, conditional on measured budget; no safety alert SLA |

Use one category limiter across all worker invocations; source documentation states 4 requests/minute per listed API category; start at 3/minute, no burst, respect Retry-After. MVP single active fetch scheduler/worker invocation enforced by deployment singleton and durable scheduling coordination; if distributed fetches become necessary, approve persistent shared limiter design before scaling. Bulk file rate limits unknown; one concurrent bulk fetch. No busy idle polling. Scheduler budget, due retries and source latency measured before hosting approval.

## Fetch and evidence

Resolve URL from approved template and validated parameters, allowlist exact HTTPS hosts, revalidate redirects and resolved addresses; reject private/link-local targets unless explicitly approved controlled fixtures. Limit redirects, request duration, compressed/decompressed bytes, record size and parsing resources; reject partial/truncated artifacts, invalid content type/schema and archive traversal. Conditional GET with source-specific ETag/Last-Modified only if matching previously verified source locator, representation and config; 304 reuses verified raw bytes and records new observation, rerun transform if changed. If referenced bytes missing/corrupt, unconditional fetch within budget; never publish 304 without usable prior bytes. A 200 with empty successful warnings is not an error; validate source shape first. 404 on expected source is not empty replacement. No substitution of prior month or cached data without explicit freshness status.

Write bounded temporary bytes, hash exact stored representation, verify length/format and complete parser termination; finalize content-addressed bytes atomically before metadata reference. Persist source URL, timestamp, HTTP status, validators, representation/hash, physical schema, counts, error classification; sanitize diagnostics. Document content coding choice (identity preferred; if source sends encoded bytes, retain exact stored representation and explicit decode policy). No raw hash in logical fingerprint. Transient network/429/5xx retry bounded exponential jitter and Retry-After; permanent policy/403/schema failure stops or quarantines, no tight retry loops. Source observations must link to attempted run, including no-change and errors; raw blob nullable for failed or not-yet-complete fetch; 304 links prior verified blob. Physical DB constraint detail needs review.

## Normalize and validate

Profile actual Parquet/JSON schemas and grain before approving adapters. Check required fields, type/range/nullability, units, coverage, license and privacy; quarantine whole candidate on incompatible required fields, ambiguity or partial input. Additional unknown fields are recorded and excluded only under approved compatible mapping; never silently drop required fields. No automatic schema evolution. Store raw evidence and private diagnostics. Use explicit typed Arrow batches, bounded memory and spill; do not convert arbitrary floats to decimals without approved policy. PriceCatcher preserves duplicate multiplicity, sentinel -1 and unmatched codes; keep codes in fact partitions; validate lookup key uniqueness independently. Record unmatched-code counts/rates and lookup versions in run quality evidence, not fact identity. No ingestion-time enrichment or row multiplication. Missing or ambiguous lookup inputs make lookup-based checks unavailable/failed under reviewed quality policy; they do not silently rewrite facts. Blood donations preserve blood_type all separately; no inferred nationwide coverage. Forecast and warnings preserve actual time/validity fields after profiling; do not mark archived warnings active. Catalogue frequency is observation cadence, not publication cadence.

## Incremental partition publication

For PriceCatcher, replace one complete source month, do not append or infer missing rows from incomplete responses. Compare logical partition digest (see logical-fingerprint.md). Construct a complete candidate manifest by replacing affected partitions in the current immutable version; retain unaffected partitions. Initial bootstrap coverage explicitly bounded and recorded. A semantic transform or schema change requires re-evaluation of affected partitions (all if impact unknown). Independent lookup publication never requires a PriceCatcher fact rewrite. Semantic input pins remain necessary for future transforms whose output depends on them. If candidate partition is unexpectedly empty or coverage shrinks, quarantine until source semantics and authorized correction policy justify replacement; legitimate deletions allowed after evidence. Validate expected month/date coverage but do not demand every date if source legitimately sparse.

Normalize, compute logical multiset digest, stage verified normalized artifacts, build identity preimage and separate provenance manifest. Compare current pointer generation under transaction, rebase stale candidate with fresh generation and compatible pins, never overwrite newer state. If identical current identity, record passed quality and observation, reuse version, no event. If previously seen identity not current, reuse immutable version and emit publication event with incremented generation. New identity creates immutable snapshot and event atomically. Freshness derives from successful observation of current version and expected source publication schedule; failure/quarantine surfaced distinctly; no fabricated timestamp. Exports materialize after pinned snapshot; no serializer-only event. No automatic GC; stop before approved disk budget exhausted.

## Proposed acceptance matrix

| Fixture or failure | Expected outcome |
|---|---|
| Same normalized data, BOM/line ending/order/compression change | raw provenance differs, snapshot identity unchanged |
| Duplicate row removed | different logical digest |
| Null vs zero, changed semantic input pin/schema/transform | identity differs |
| Item/premise lookup-only change | independent lookup version/event; unchanged PriceCatcher identity and partitions |
| 304 with verified bytes and unchanged transform | reuse bytes; record successful observation |
| 304 with missing bytes | bounded unconditional retry, no publication until verified |
| Interrupted/partial month fetch | previous pointer remains |
| Late correction of older month | replace only complete affected partition; rebase on conflict |
| B→previous A | reuse version, publication event once |
| Ambiguous lookup key | reject lookup publication; fact assessment uses only validated lookup or reports unavailable; no row multiplication |
| Valid empty warnings vs failed HTTP | distinguish empty success and failure |
| 429 and lease expiry | bounded retry and stale publication rejected |
| Budget exhaustion | stop before unbounded writes; no automatic deletion |

Managed warning polling retains append-only per-attempt observations, including 304 and errors. Coalesce both warning checks in one finite invocation with shared quota, close pools on completion, no idle SQL pings. At 15 minutes there are at most 192 scheduled endpoint checks/day excluding retries; at 5 minutes, 576. Updates instead of inserts do not remove compute wakeups and would overwrite attempt evidence. No live compute usage measured. See ADR 0006.

No runtime tests or live connectivity evidence; canonical partition golden vectors computed separately. Next milestone: source physical profiling, explicit source mappings, complete fingerprint fixture and implementation gate review. Existing transport specs unchanged.
