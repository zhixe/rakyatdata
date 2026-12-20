# Isolated D2 dependency fixture

Proposal follow-up to PR #55 and experiment PR #58.
Approved engineering baseline v1.7.0 at `3b550a7e6b77fd1b91933bc283366234fa5439cb`.

This standalone workspace does not change the product graph. CI uses the
committed fixture lockfile with `--locked` on both exact Rust toolchains,
prints its digest and graph evidence, and verifies neither lockfile changed.
It exercises real loopback TLS with a disposable CA, a pinned hostname/peer,
trust and hostname failures, disabled redirects, ambient proxy rejection,
streamed byte limits, truncation, a stalled response and a bounded shared
deadline across controlled redirect hops and a drip-fed body. Fixture keys are
generated and removed inside a temporary directory; no external endpoint
is requested.

## Retained experiment evidence

- Tested revision: `c984813af3d01af609812b352b43edd2554aff67` (PR #58).
- [CI run 47634804569](https://github.com/zhixe/rakyatdata/actions/runs/47634804569):
  successful fixture job 146035351039 (Rust 1.95.0 and 1.100.1).
- The generated Cargo.lock was recovered from the job output, with SHA-256
  independently matched to the runner's recorded digest:
  `e2277e70e8690176a100f753a6bfb563474f9020fb9380d0b5f68c96172b4e71`.
- The lockfile contains 139 package entries (including the fixture itself).
- [Product CI run 47634804531](https://github.com/zhixe/rakyatdata/actions/runs/47634804531):
  both Rust lanes and PostgreSQL 18 catalogue passed.

To reproduce, from the repository root:

```sh
cargo +1.95.0 fetch --locked --manifest-path tests/fixtures/d2-transport/Cargo.toml
python3 tests/fixtures/d2-transport/run.py 1.95.0
python3 tests/fixtures/d2-transport/run.py 1.100.1
```

Future graph changes require explicit review and new evidence. This is not
the D2 adapter or approval of product dependencies. Safe arbitrary DNS,
general redirect handling, DNS/connect/header deadline coverage, spool integration, product
graph unification, full advisory/license/SBOM acceptance and source
activation remain gates. The original evidence does not establish these
claims. Rollback: revert this retention change to restore the temporary
resolution experiment. See [acceptance proposal](../../../docs/d2-transport-acceptance.md).

## Dependency acceptance screening

The isolated audit job installs cargo-deny 0.22.3 and cargo-cyclonedx 0.5.10
with locked tool dependencies on Rust 1.100.1 (see the SBOM tool lock correction below). It records the exact fixture
lock hash, graph metadata, tool versions, source revision, fetched RustSec DB
revision, audit diagnostics and CycloneDX 1.5 JSON SBOM. The SBOM is generated
for all targets; package coverage is checked against the lockfile. Source
and advisory checks reject unknown registries or Git sources, yanked versions,
and applicable unmaintained/unsound advisories; there are no advisory ignores.
The candidate license allowlist is fixture-specific, with a narrow exception
for the certificate data crate webpki-root-certs 1.0.12. Automated license
screening is not legal clearance or permission to redistribute software.
Review licensing notices and all findings before product adoption.

The CI artifact is retained for 14 days; inspect it along with the job logs.
A failed audit or missing evidence blocks adoption, even if compilation passes.
No product graph or production deployment is authorized by this job.

Tool references: [cargo-deny](https://docs.rs/cargo-deny/0.22.3/cargo_deny/),
[cargo-cyclonedx](https://docs.rs/crate/cargo-cyclonedx/0.5.10).

## Audit coverage reconciliation

PR #60's successful run 47639097503 retained all 139 lockfile entries in
its SBOM but cargo-deny gathered only 136. The audit now records its
actual filtered-package diagnostics (debug level) and per-crate JSON
inventory using the same metadata and config. An exact name/version set
difference and count reconciliation is retained as `audit-coverage.json`;
unexpected identities, ambiguous identities or disagreement between the
check and inventory fail CI. A reconciled nonempty filtered set remains
an adoption blocker, not a security clearance. No policy exceptions or
product dependencies change.

The inventory and filtered log formats are verified against pinned
[cargo-deny 0.22.3 list implementation](https://github.com/EmbarkStudios/cargo-deny/blob/0.22.3/src/licenses.rs)
and [graph collection](https://github.com/EmbarkStudios/cargo-deny/blob/0.22.3/src/cargo-deny/common.rs).
The prior tool-install warning for yanked xml-rs 0.8.19 in cargo-cyclonedx's
own lockfile is addressed by the correction below; certificate-data license review remains open.

## Supplemental filtered-package audit

PR #61 identified the filtered entries as serde, serde_core and serde_derive
1.0.229. The supplemental step builds a disposable audit-only workspace
from a copy of the original lockfile with those three exact dependencies.
Offline resolution may prune the copy but each selected registry package
must match the original name, version, source and checksum. The original
fixture manifest and lockfile remain unchanged. The supplemental policy
removes the certificate-only exception and narrows the allowlist to
Apache-2.0, MIT and Unicode-3.0, the licenses encountered in the smaller
graph. It retains all other constraints and does not suppress warnings. It uses the same pinned cargo-deny and
previously fetched RustSec database; the database revision must match.

The artifact retains the supplemental manifest, lock, policy, metadata,
actual audit and inventory, and combined coverage report. CI rejects a
changed filtered set, altered package identity, missing or inconsistent
coverage or supplemental audit warnings/errors. This assesses locked
packages, not a product build or approval of D2 adoption. The SBOM-tool correction and owner certificate-data license decision are
separate from fixture package screening.

## SBOM tool lock correction

The published cargo-cyclonedx 0.5.10 archive is fetched over HTTPS and
verified against its exact crates.io index SHA-256 before extraction.
Its own lockfile pins yanked xml-rs 0.8.19. The CI-only correction replaces
that single dependency with non-yanked 0.8.29 and its registry checksum;
cyclonedx-bom 0.9.0 declares `^0.8.16` and both XML versions have no
dependencies. No upstream code is modified. The original archive digest,
original and corrected tool locks, and fetch/install logs are retained in
`sbom-tool/` within the existing evidence artifact. The lock is checked
semantically before the locked Cargo fetch/install and compared again after
installation; yanked warnings fail the job. The fixture lock remains
unchanged. This removes a specific toolchain yank, not a comprehensive
audit of every tool dependency or an assertion of upstream security.

Registry evidence: [cargo-cyclonedx](https://github.com/rust-lang/crates.io-index/blob/master/ca/rg/cargo-cyclonedx),
[cyclonedx-bom](https://github.com/rust-lang/crates.io-index/blob/master/cy/cl/cyclonedx-bom),
[xml-rs](https://github.com/rust-lang/crates.io-index/blob/master/xm/l-/xml-rs).
Rollback: revert this change; the original tool yank is again an open gate.

## Certificate-data license evidence (issue #64)

The candidate lock contains `webpki-root-certs 1.0.12` (full X.509 root
certificates). The existing product lock separately contains `webpki-roots
1.0.12` (trust-anchor data). Both exact registry checksums are pinned by their
respective locks and matched against the public crates.io index. The audit
step verifies both archives against the locked checksums and declared
CDLA-Permissive-2.0 package licenses. Only the bundled license and README
documents and their SHA-256 inventory are retained under
`certificate-licenses/`; no certificate datasets or crate archives are
published in the evidence artifact.

The [CDLA-Permissive-2.0 agreement, section 2.1](https://cdla.dev/permissive-2.0/)
requires making the agreement text available with shared data. The
[CCADB usage terms](https://www.ccadb.org/rootstores/usage) additionally
state attribution requirements for redistribution and derived works and
restrict endorsement using contributor names/trademarks. The upstream
[rustls certificate-data repository](https://github.com/rustls/webpki-roots)
identifies CCADB as its data source. Treat these as obligations to review,
not a legal opinion or blanket license acceptance.

Before any candidate adoption or distribution, the owner must review
the exact archived license evidence, decide whether the data is present
in the binary/container/package or other distribution, and approve the
notice packaging. Conservatively include the full bundled agreement and
CCADB attribution with any artifact containing either package's data;
retain upstream notices and avoid implied endorsement. Verify actual
distribution contents and the license/notice inventory in release CI,
including source distributions if they contain certificate data, before
STG/PROD promotion. Do not treat a dependency scanner pass, SBOM, or mere
README link as proof that a release includes the notices. The existing
product crate requires the same assessment before distribution; this
change does not modify product dependencies or release packaging.
Version or checksum changes fail this evidence collection until reviewed.
If the owner does not accept the obligations, reevaluate the dependency
and trust-store design separately without weakening TLS.

Registry records: [candidate](https://github.com/rust-lang/crates.io-index/blob/master/we/bp/webpki-root-certs),
[existing product](https://github.com/rust-lang/crates.io-index/blob/master/we/bp/webpki-roots).
Rollback: revert the evidence-collection change; the owner licensing and
release gates remain open.

## Shared whole-chain deadline (issue #66)

The loopback server delays two exact redirect hops by 700 ms each, then
sends seven body bytes 400 ms apart (2.4 s total body delay). The existing
1 s read-idle and 8 s default client request limits are unchanged; the
new chain explicitly sets a 3 s per-request timeout in both cases. The probe follows
only these hard-coded same-origin targets, checks the peer for every response,
and wraps both manual hops and the bounded body read in one Tokio monotonic
absolute deadline. The 8 s control must receive all seven bytes; the 3 s case
must expire at the outer deadline after receiving a nonempty strict prefix.
An inner HTTP/TLS/read error or a complete or empty body fails the regression.
The positive control proves each hop fits the 3 s per-request budget,
while the combined chain does not fit the 3 s shared budget. The fixture logs actual byte counts rather than assuming the
client reached the body. No receipt or result is published on failure.

This is isolated evidence for composing a shared deadline across synthetic
HTTPS hops and body reads, not proof of arbitrary DNS, redirect validation,
production deadline configuration, or spool cancellation. No new dependencies,
network destinations or runtime changes. Rollback: revert the fixture change.


## Fail-closed custom resolver (issue #68)

The isolated probe also exercises Reqwest 0.13.5's custom `Resolve` hook.
Its scripted resolver accepts only the exact synthetic hostname and complete
answer sets containing only the exact loopback TLS peer. It rejects empty
answers, any mixed safe/prohibited set, unlisted hostnames, and a changed
answer on a fresh client before returning addresses to Reqwest. The positive
case proves the selected peer and successful TLS body. The negative cases
assert the custom resolver was invoked for the requested hostname; it never
delegates to system DNS. The prohibited answer uses TEST-NET and is never
passed to the connector.

This is an isolated resolver-boundary contract test, not production resolver
integration or proof that a real DNS implementation is safe. It does not add
a DNS library, external DNS, network endpoint, dependency or product change.
The product D1 policy remains pure and unconnected to this candidate client.
