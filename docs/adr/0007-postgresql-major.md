# ADR 0007: Initial PostgreSQL major and upgrade policy

Status: revised decision pending acceptance of PostgreSQL 18 CI. Date: 2026-11-30. Baseline develop 6c9d37b9d615d53f072cb290c8b67fefceb8c1fe. Portfolio Engineering Standard v1.5.0. Original request: https://github.com/zhixe/rakyatdata/pull/24#issuecomment-7255487722. Owner review and proposed change to 18: https://github.com/zhixe/rakyatdata/pull/25#issuecomment-7258955789.

## Decision

Select PostgreSQL 18 as the initial metadata control-plane target for Neon and self-hosted deployments, superseding the provisional 16 selection. No production database exists; the one-time CI setup cost is preferable to planning an earlier production major upgrade. SQLx offline metadata generation and online prepare-check must use this major. Existing catalogue migration and frozen contracts are unchanged. No live source activation, managed provisioning or deployment authorized.

As checked on 2026-11-30, PostgreSQL 18.7 is the current published 18 minor, upstream support ends 2030-11-14, and Neon lists 18.7 among supported versions. Use the current security-maintained minor when provisioning; confirm actual region/plan/server availability. CI pins the major, not a historical patch: install the supported package from signed PGDG noble-pgdg repository, verify the full primary key fingerprint B97B0AFCAA1A47F044F244A07FCC7D46ACCC4CF8, scope trust via Signed-By, record installed package and server versions, reject server_version_num outside 180000..189999. The runner setup script is restricted to GitHub-hosted Ubuntu 24.04 Actions jobs, and the acceptance script still uses its own disposable Unix-socket-only cluster. Package updates and signing-key rotation require review on failure; do not disable signature verification. The package install is not a reproducible immutable image build.

## Alternatives and rationale

- 16: previous validated baseline; supported through 2028-11-09. Avoiding a package install and required-check rename is a one-time convenience, not enough to justify shorter production support.
- 17: supported through 2029-11-08; no demonstrated compatibility advantage for this catalogue.
- 18: supported through 2030-11-14, a year of upstream maturity, Neon-supported, no need for newly released major-specific features. No claim of superior measured performance.
- 19: released 2026-11-19; longer support through 2031-11-19, but very recent and not project-tested. Revisit when supported operationally and justified, not merely because newer.

Review before managed provisioning and no later than 2029-11-01. Plan supported-major upgrades before end of support: target-version migrations, SQLx metadata checks, backup/restore, schema and transaction parity, checksum, downtime, cost and rollback review. No in-place upgrade or destructive action authorized.

## Acceptance and branch protection transition

Previous 16 catalogue and both Rust CI jobs passed (run 46260292549); owner reports six mutation tests now catch missing activation constraint, regex, schema/table revocations, widened and reordered source primary keys. New 18 lane must run the unchanged migration and strengthened fixtures successfully; both existing Rust checks must remain green. Rename required database check from PostgreSQL 16 catalogue to PostgreSQL 18 catalogue only after the new check is visible and successful, and before merging this PR. Owner explicitly offered to update required checks; no branch protection change performed here. Do not remove Rust checks or bypass CI. Verify the final required contexts with owner/API evidence. The database engine change is independent of SQLx adapter, whose genuine lockfile and checked query metadata remain next.

Managed TLS verify-full, pooler behavior, least privilege, backup/restore and operational cost remain separate gates. Portfolio synchronization deferred.

## References

- https://www.postgresql.org/support/versioning/
- https://www.postgresql.org/download/linux/ubuntu/
- https://www.postgresql.org/about/news/pgdg-apt-repository-for-debianubuntu-1432/
- https://neon.com/blog/category/changelog
