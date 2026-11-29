# ADR 0002: Immutable snapshots

Status: proposed. Use content-addressed artifacts and transactional metadata pointers instead of mutable files or direct upstream proxying. Benefits: reproducibility, rollback and source isolation; costs: storage and retention management. Verify durable writes before pointer commit, preserve provenance and use fenced leases. Alternatives: overwrite latest, database-only storage, Iceberg. Revisit after volume and retention benchmarks. Acceptance: interrupted publication, replay and restore tests.

## Export representation and cache retention

Materialize deterministic CSV, NDJSON and Parquet once per export revision; persist verified exact bytes, size and SHA-256 before availability. Derive strong validators from stored bytes. No live serialization at download time; a byte-changing serializer produces a new export revision, not a dataset version. Anonymous immutable public representations may use a one-year shared cache only with approved retention, privacy and redistribution policy; retain bytes for at least the advertised lifetime after the last cacheable response. Takedown cannot reliably revoke browser copies; ineligible versions revalidate privately. Keyed requests bypass shared cache. See ../../contracts/README.md. Validate interrupted export publication, byte-range reconstruction, stable ETags, cache-key isolation, authenticated cache bypass and retention/takedown gates before rollout.

The logical manifest excludes physical exports. Resolve /download via short-lived 307 to a revision-qualified URL; only the latter serves immutable bytes and ranges. See ../storage-export-revisions.md.
