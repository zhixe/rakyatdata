# ADR 0002: Immutable snapshots

Status: proposed. Use content-addressed artifacts and transactional metadata pointers instead of mutable files or direct upstream proxying. Benefits: reproducibility, rollback and source isolation; costs: storage and retention management. Verify durable writes before pointer commit, preserve provenance and use fenced leases. Alternatives: overwrite latest, database-only storage, Iceberg. Revisit after volume and retention benchmarks. Acceptance: interrupted publication, replay and restore tests.
