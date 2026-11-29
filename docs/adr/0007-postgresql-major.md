# ADR 0007: Initial PostgreSQL major and upgrade policy

Status: proposed for owner review. Date: 2026-11-29. Baseline develop 72622cbf171fb6575ef8627ca47f6214f1576af1. Portfolio Engineering Standard v1.5.0. Requested in owner review of catalogue migration 3942205: https://github.com/zhixe/rakyatdata/pull/24#issuecomment-7255487722.

## Decision

Select PostgreSQL 16 as the initial target for the RakyatData metadata control plane, including the intended Neon environment and self-hosted alternative. Preserve the existing PostgreSQL 16 CI job name and major enforcement (explicit executable path, server_version_num range, exact runtime patch recorded). SQLx offline metadata generation and prepare-check must use the same major. Do not provision a Neon project, change branch protection, or deploy by this ADR.

Neon's published November 13, 2026 changelog records supported minor versions 16.16, 17.12 and 18.7; its November 20 changelog announces support for 19. Official upstream support policy lists 16 through November 9, 2028; 17 through November 8, 2029; 18 through November 14, 2030; 19 through November 19, 2031. These are published support horizons, not guarantees of a specific region, managed plan or patch availability. Use the current security-maintained minor release when provisioning, verify the actual server version and region/provider availability, and do not treat owner-tested 16.15 as the production patch target. CI uses the maintained runner package for major 16 and records its actual patch; it is not an immutable patch-pinned distribution or evidence of production security. Verify patch/advisory status before STG and PROD.

## Alternatives and rationale

- 16: existing migration and isolated CI passed; owner tested 16.15 locally. Ubuntu 24.04 runner already supplies the major. Avoid adding package repositories, a new image supply chain or changing a required check name just for a major upgrade. Catalogue/control-plane SQL uses portable core features and has no measured requirement for later major features.
- 17 or 18: longer support runway and reasonable greenfield alternatives. 18 in particular would reduce the need for an earlier major upgrade. The trade-off of choosing 16 is shorter support life; no performance superiority claim is made. A future move should be driven by support lifetime or measured operational requirements, not speculative optimization.
- 19: newly released November 19, 2026 and supported by Neon; no project-specific validation yet. Do not adopt merely because newest.

Review this decision before first managed provisioning and no later than 2027-11-01; if production lifecycle extends near 16 end of support, prefer upgrading before live adoption rather than accumulating migration risk. Plan, test and approve a supported-major upgrade before end of support, with target-version migration/SQLx prepare checks, backup and restore, schema/constraint/transaction parity, data checksums, compatibility tests, downtime/rollback and cost review. No in-place major upgrade or destructive action authorized.

## Acceptance

Existing migration and three CI jobs passed (run 46259371904). Retain the four catalogue tables, disabled-only activation constraint, and frozen contracts. New CI tests strengthen composite source identity and explicit PUBLIC privilege revocation. They have not been executed locally; require all three CI jobs green and owner review before merge. SQLx adapter and generated metadata remain next implementation slice. Managed Neon TLS verify-full, transaction-pooler behavior, least privilege, upgrade and backup/restore tests remain separate gates. Portfolio sync deferred.

References (reviewed 2026-11-29):
- PostgreSQL support policy: https://www.postgresql.org/support/versioning/
- Neon November changelogs: https://neon.com/blog/category/changelog (2026-11-13 and 2026-11-20 entries)
- GitHub runner image: https://github.com/actions/runner-images/blob/main/images/ubuntu/Ubuntu2404-Readme.md
