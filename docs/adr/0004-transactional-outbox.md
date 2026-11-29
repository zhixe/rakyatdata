# ADR 0004: Transactional outbox

Status: proposed. Use PostgreSQL outbox committed with publication pointer, ordered by transactional counter; no external broker initially. Alternatives: polling only, Kafka, ephemeral in-memory broadcast. Tradeoff: durable replay with modest operational burden, counter contention and retention costs. Benchmark publication throughput and replay; introduce broker only when justified. See ../event-delivery.md. No runtime approved.

The global transactional counter serializes pointer changes across datasets, enabling one resume cursor. Rollback and publication both emit current_changed atomically; no-op updates emit nothing.
