# agentops-choreography

Event-Driven Architecture (EDA) and Domain-Driven Design (DDD) choreography specification for autonomous multi-agent engineering orchestration.

## Lifecycle

This repository follows a three-stage autonomous solution lifecycle:

1. **`v_sketch` (this tag):** Initial architectural sketch authored with Gherkin scenarios, High-Level Design (HLD), implementation design, exception catalog, recovery design, and Center of Excellence (CoE) thresholds.
2. **`v_draft`:** The orchestrator ingests this repository as an idea, evaluates it through its autonomous planning and review pipeline, and enriches the design into `v_draft`.
3. **`v0.1`:** MVP implementation with measurable goals, driven autonomously by the orchestrator.

## Architectural Decision Summary

- **Event Backbone:** PostgreSQL (`agent_economics`) append-only event store + transactional outbox + Temporal (`agentops`) per-bounded-context workflows and task queues.
- **No New Runtime Broker:** NATS JetStream, Redpanda/Kafka, and RabbitMQ were evaluated and rejected for the single-VM deployment; PostgreSQL `LISTEN/NOTIFY` is used only as a best-effort latency wakeup hint on top of durable outbox polling.
- **Choreography Principle:** *Choreography across bounded contexts; Temporal orchestration strictly inside a single bounded context.* No monolithic cross-lifecycle coordinator workflow.

## Artifact Index

| Artifact | Path | Purpose |
| :--- | :--- | :--- |
| Idea Manifest | `.orchestrator.yaml` | Machine-readable intake metadata for GitHub-repo intake |
| High-Level Design | `docs/HLD.md` | ADR-001, bounded contexts, domain events, choreography rules, GitHub discovery, decision escalation |
| Implementation Design | `docs/IMPLEMENTATION_DESIGN.md` | Postgres DDL, transactional outbox relay, idempotency, ACL for file intake, Temporal workflows |
| Exception Catalog | `docs/EXCEPTIONS.md` | Structured catalog (`EX-001`–`EX-014`) of runtime, API, ordering, and integrity failures |
| Recovery Design | `docs/RECOVERY.md` | Failure recovery playbooks, replay, DLQ re-drive, partial-wave recovery, cold-rebuild reconciliation |
| CoE Thresholds | `docs/COE_THRESHOLDS.md` | Reliability, performance, error budgets, DORA & BCP (RTO/RPO) targets |
| Gherkin Specifications | `features/*.feature` | Executable BDD source of truth across all bounded contexts |

## Bounded Contexts

1. **Intake (`ctx-intake`)** — File-intake anti-corruption layer, periodic GitHub repository discovery, repo classification, canonical order deduplication.
2. **Gating (`ctx-gating`)** — Gate A/B validation workflows, repository registry and family mapping, database-backed quarantine.
3. **Backlog / Queue (`ctx-backlog`)** — Stalled backlog waves, CoE and runtime feature-set dependency graphs, `PRIORITY HOLD` domain invariant.
4. **Dispatch / Routing (`ctx-dispatch`)** — Capability-scored model/effort routing, attempt ledger, per-family chief dispatch, WIP guards.
5. **Delivery (`ctx-delivery`)** — Open pull request tracking and GitHub merge verification.
6. **Debt (`ctx-debt`)** — Non-blocking Gate A/B and CoE debt ledger, escalation uplift tracking, DLQ triage.
7. **Decision (`ctx-decision`)** — Engineering Lead 1-hour SLA, absence detection, automatic Telegram owner escalation, audit trail.
