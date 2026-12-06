# Isolated D2 dependency fixture

Proposal follow-up to PR #55 and experiment PR #58.
Approved engineering baseline v1.7.0 at `3b550a7e6b77fd1b91933bc283366234fa5439cb`.

This standalone workspace does not change the product graph. CI uses the
committed fixture lockfile with `--locked` on both exact Rust toolchains,
prints its digest and graph evidence, and verifies neither lockfile changed.
It exercises real loopback TLS with a disposable CA, a pinned hostname/peer,
trust and hostname failures, disabled redirects, ambient proxy rejection,
streamed byte limits, truncation and a stalled response. Fixture keys are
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
general redirect handling, whole-chain deadlines, spool integration, product
graph unification, full advisory/license/SBOM acceptance and source
activation remain gates. The original evidence does not establish these
claims. Rollback: revert this retention change to restore the temporary
resolution experiment. See [acceptance proposal](../../../docs/d2-transport-acceptance.md).
