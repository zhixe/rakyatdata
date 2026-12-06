# Contributing

RakyatData is in research. Begin with [the blueprint](docs/phase-0.md) and the latest owner-approved [Portfolio Engineering Standard](https://github.com/zhixe/portfolio-engineering). Record the approved revision, applicable contracts, assumptions, evidence and acceptance criteria before implementation.

## Branches and promotion

The target branches are `dev` (DEV), `stg` (STG) and `prod` (PROD). During the rename, feature branches still target `develop` until `dev` exists. Target `dev` for feature and fix pull requests after the cutover. Promotion to `stg` and then `prod` requires separate approval, required CI and independent review. Follow Conventional Commits, SemVer, immutable signed release tags, changelog and rollback requirements. Keep the canonical portfolio tracker current where authorized.

## Scope and evidence

The current approval covers synthetic DEV work in [reviewed slices](https://github.com/zhixe/rakyatdata/pull/18#issuecomment-7253207936). Keep live connectors disabled and obtain scope approval before implementing a runtime feature. Propose evidence-backed dataset additions with publisher, URL, license, cadence and limitations. Verify source licenses and rate limits. Keep secrets, private citizen data and unauthorized redistribution out of the repository.

Prefer Rust, typed reusable interfaces, composition and minimal dependencies. Use idiomatic Rust naming and lowercase kebab-case custom paths. Keep ecosystem-required filenames unchanged. Document public behavior in Rustdoc and keep contributor documentation aligned with the code.

Describe scope, rationale, evidence, security impact and unverified checks in pull requests. Authors must verify AI-assisted contributions. CI and owner review are mandatory before merge. Record independent review only when it occurred.
