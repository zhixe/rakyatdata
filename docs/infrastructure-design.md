# Infrastructure design

DEV develop, STG staging, PROD main. Isolated credentials, metadata DB and storage; synthetic DEV, sanitized/synthetic STG, approved live PROD. Local containers first, no paid provisioning authorized. CI formatting, lint, tests, docs links, security and dependency checks; signed immutable release tags after gates. Build once/promote same artifact or prove reproducibility. Observe ingestion lag, errors, latency, resource use; set SLOs after baseline. Rollback previous artifact and dataset pointer; test restore. Branch protection and hosting feasibility unverified.
