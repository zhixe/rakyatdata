# Data architecture

Bronze immutable bytes and SHA-256; silver typed Parquet with source version and transform revision; gold deferred. Partition PriceCatcher by source month initially; validate actual row grain and lookup keys. Preserve source dates, currency, units and unknown geography. Distinguish retrieval, publication and observation timestamps. Stage artifacts, validate, then atomically switch current pointer. Never overwrite published snapshots. Reconcile orphan artifacts after crash; retention requires approved policy. Record schema drift and quarantine reason. See [database design](database-design.md).

PriceCatcher fact snapshots preserve item/premise codes only; independent lookup snapshots serve quality checks and future version-pinned enrichment. No lookup-only change rewrites fact partitions. See ADR 0006.
