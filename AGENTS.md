# Contributor and agent instructions

Mandatory baseline: Portfolio Engineering Standard v1.5.0 (canonical workspace copy; obtain before implementation). Read approved project contracts and record source revision, assumptions, evidence and acceptance criteria. Do not expand scope silently. Synthetic-only DEV implementation approved in review of f4a5750 (comment 7253207936). Implement reviewed slices in order; keep all live connectors disabled. CI and owner review are mandatory before merge. Source activation, STG and PROD require separate gates.

Rust-first; prefer composition, reusable typed interfaces, meaningful Rustdoc and minimal dependencies. No redundant code, fake integrations, invented tests or approvals. Use lowercase kebab-case custom paths and idiomatic Rust snake_case. Keep required ecosystem filenames unchanged.

Feature branches target develop (DEV), then staging (STG), then main (PROD) after gates and independent review. Conventional Commits, SemVer, immutable signed release tags, changelog and rollback evidence. Never bypass approval or fabricate delegation. Synchronize canonical portfolio tracker; report blockers. No secrets, private citizen data or unauthorized redistribution. Verify source licenses and rate limits. Documentation is first-class and must match actual code.
