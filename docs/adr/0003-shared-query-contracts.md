# ADR 0003: Shared query contracts

Status: proposed. REST and GraphQL adapters share typed domain query service; JSON Schema for data documents, OpenAPI and SDL for transport projections. No arbitrary SQL. Alternatives: REST only, GraphQL only, direct Arrow Flight. Tradeoff: two transport contracts require compatibility checks, but support broad clients and typed queries. Generate docs and clients from reviewed contracts; test equivalent results. AsyncAPI and event replay are specified; WebSocket implementation remains deferred.
