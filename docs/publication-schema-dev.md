# Publication schema (DEV)

`202612020001_publication.sql` adds the first-ingestion publication metadata
schema in the synthetic DEV database. It creates `schema_version`,
`ingestion_job`, `ingestion_run`, `source_observation`, `artifact_blob`,
`dataset_version`, `version_artifact`, `quality_report`, `current_version`,
`event_counter`, and `event_outbox`.

The design describes 15 first-ingestion tables. Four catalogue tables
(`agency`, `dataset`, `dataset_agency`, and `source`) were added by
`202611290001_catalogue.sql`; this migration adds the remaining 11, reconciling
the apparent “10 remaining” wording with the explicit 11-table list.

The migration provides structural constraints, dataset-scoped foreign keys,
the event-counter seed, FK-supporting/initial access indexes, and simple
append-only triggers for immutable blobs, versions, version artifacts, and
outbox rows. `tests/database/publication.sql` proves the listed local SQL
constraint and trigger cases in a rolled-back synthetic transaction. It does
not prove publication transaction ordering, fencing, or concurrency behavior.

Deliberately not present: runtime publication logic, Rust/SQLx publication
queries, role grants/provisioning, export tables, or source activation. The
existing `dataset.enabled` activation block is unchanged. No publication logic
exists in this slice.

## Limits and follow-ups

- Immutability triggers (row-level UPDATE/DELETE and statement-level TRUNCATE) on `artifact_blob`, `dataset_version`, `version_artifact` and `event_outbox` are defense in depth. Runtime role grants, a later slice, are the authorization boundary; a table owner can still disable triggers.
- The delete-blocking trigger on `event_outbox` must be revisited by the migration that introduces outbox pruning; `event_counter.pruned_through` exists for that work. The MVP retains all events.
- Cross-row coherence is deliberately not in SQL: `ingestion_run.result_generation` equal to its event's generation, and `source_observation.source_id` equal to its job's source belong to the E2 publication transaction.
- Verification: the SQL fixtures run against a disposable PostgreSQL 18 cluster through `scripts/test-catalogue-db.sh` in both modes. They prove local constraint, scoping and trigger behavior only, not fencing, ordering or concurrency.
