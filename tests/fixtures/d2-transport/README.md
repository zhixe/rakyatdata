# Disposable D2 dependency fixture

Proposal follow-up to PR #55; base `5133db6dc90fbcb101bb3233d4c3591cb95ff994`.
Approved engineering baseline v1.7.0 at `3b550a7e6b77fd1b91933bc283366234fa5439cb`.

This standalone workspace does not change the product graph. The path-filtered
CI job generates its temporary lockfile once, prints the lock and digest for
evidence, and reuses it for both Rust toolchains. It exercises real loopback
TLS with a disposable CA, a pinned hostname/peer, trust and hostname failures,
disabled redirects, an ambient proxy rejection, streamed byte limits,
truncation and a stalled response. Fixture keys are generated and removed
inside a temporary directory; no external endpoint is requested.

The fixture is not the D2 adapter. It does not establish safe arbitrary DNS
resolution, general redirect handling, whole-chain deadlines, spool integration,
actual product graph unification, full advisory/license acceptance or source
activation. Those remain explicit gates. Retain the resolved lockfile as
review evidence after obtaining it; the initial graph is an experiment, not
a committed product dependency. CI results are pending. Rollback: revert
the fixture and path-filtered workflow. See [acceptance proposal](../../../docs/d2-transport-acceptance.md).
