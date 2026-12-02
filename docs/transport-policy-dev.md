# Transport policy DEV

Baseline: approved Portfolio Engineering Standard v1.7.0 at revision
`3b550a7e6b77fd1b91933bc283366234fa5439cb`; v1.8.0 is proposed and not
approved. This slice applies the approved synthetic-only DEV scope and the
security-architecture SSRF boundary.

`rakyatdata_sources::transport` is pure policy. It validates explicit exact
HTTPS source hosts, ports and optional path prefixes; validates initial URLs
and every redirect; and rejects unsafe resolved addresses unless an explicit
fixture CIDR approval applies. Error text is intentionally redacted and does
not include input URLs or query values. Redirect depth is derived from the
validated chain, so callers cannot reset it. Unit tests use `example.test`
names.

The module has no network I/O, DNS, TLS, retry, rate limiting or streaming.
Those client responsibilities, plus connection/read/transfer deadlines and
actual resolver integration, remain separate reviewed work.

Acceptance evidence is limited to the repository gates recorded with this
slice. No source activation, live hostname, live connector, data download or
deployment is introduced. Rollback is reverting the change; there is no
persistent state.
