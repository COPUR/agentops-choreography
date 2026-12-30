# High-Level Design (HLD): Orchestrator Choreography via EDA & DDD

**Stage:** `v_sketch`
**Target Runtime:** Temporal 1.33.0 (`agentops` namespace) + PostgreSQL (`agent_economics` database) on a single Linux VM.

---

## 1. Problem Statement

The orchestrator currently relies on external scheduled routines to release staged order queues (stalled backlog waves, CoE feature sets, and orchestrator runtime feature sets). This creates three structural problems:

1. **Runtime dependency on an external assistant:** If external routines pause, staged queues stall indefinitely even though Temporal workers are healthy.
2. **Polling-based coupling and silent gaps:** A prototype schedule-based releaser exposed concrete integrity bugs—conflicting intake copies silently read as "already released", relative quarantine file paths, missing static-table entries (such as `PLT-735` in the wave table and `PLT-710` in the CoE table), and ambiguous wave-completion semantics ("cleared Gate A / dispatched" vs. "dispatched and finished").
3. **Missing autonomous intake & escalation:** New repositories created under the GitHub account are not automatically discovered or registered, and blocked decisions lack an autonomous fallback when the Engineering Lead is absent or unresponsive for more than 1 hour.

---

## 2. ADR-001: Temporal-Native + PostgreSQL Event Store vs. Adding an Event Bus

### Consultation & Decision
An architectural consultation was executed at high effort (`gemini-4-neon-xhigh`, `xhigh`) evaluating Temporal-native choreography + PostgreSQL against dedicated brokers (NATS JetStream, Redpanda/Kafka, RabbitMQ) and raw PostgreSQL `LISTEN/NOTIFY`.

**Decision:** Stay on **PostgreSQL (`agent_economics`) + Temporal (`agentops`)**. Do **not** add an external message broker.

- Use a **PostgreSQL append-only domain event store + transactional outbox** as the durable event log and fan-out backbone.
- Use **Temporal-native workflows per bounded context** (signals, updates, child workflows, search attributes, durable timers) as event consumers and local state machines.
- Use PostgreSQL `LISTEN/NOTIFY` **strictly as an optional best-effort wakeup hint** on top of durable outbox polling—never as the transport.

### Rationale & Trade-Off Matrix

At this orchestrator's traffic profile (tens to hundreds of high-value lifecycle transitions per day, < 10 events/sec even in bursts), any external broker introduces the **dual-write problem** between PostgreSQL and the broker, requiring a PostgreSQL transactional outbox anyway. On a single VM, a broker adds memory pressure, backup complexity, and an extra failure domain without solving anything PostgreSQL + Temporal cannot already guarantee.

| Dimension | Postgres Event Store + Outbox + Temporal *(Adopted)* | NATS JetStream | Redpanda / Kafka | RabbitMQ | Postgres `LISTEN/NOTIFY` Alone |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Ordering** | Strict per-aggregate `(aggregate_type, aggregate_id, aggregate_seq)` + commit-safe global order `(txid, global_seq)` | Per-subject stream sequence | Per-partition strict order | Weak on redelivery / competing consumers | Session-only; gaps on disconnect |
| **Fan-Out** | Declarative subscriptions materialized atomically into per-consumer outbox rows | Subject wildcards + durable consumers | Consumer groups | Topic/fanout exchanges | Live sessions only; offline consumers miss events |
| **Replay** | Full & selective replay from immutable `eda.domain_events` | Native stream replay | Native log retention | Poor unless Streams enabled | None (ephemeral) |
| **Backpressure** | Per-subscription outbox queues + Temporal task-queue concurrency limits | Pull consumers & `MaxAckPending` | Poll pacing | Prefetch QoS | None (8 KB payload cap) |
| **Single-VM Footprint** | **0 new processes / 0 extra RAM** | ~30–80 MB RAM, 1 new stateful service | 1–2+ GB RAM, heavy disk I/O | 250–500 MB RAM, Erlang VM ops | Zero, but fragile |
| **Failure Modes** | Postgres down halts commits (already critical); Temporal down pauses relay safely in Postgres | Dual-write risk; file-store corruption on hard kill | Dual-write risk; OOM on constrained VM | Dual-write risk; poison-pill loops | Silent event loss on reconnect |
| **No-New-Dependency Rule** | **Fully compliant** | Violates (unjustified at this scale) | Violates (over-engineered) | Violates | Compliant, but fails durability |

---

## 3. DDD Bounded Contexts & Choreography Map

**Core Principle:** *Choreography across bounded contexts; Temporal orchestration strictly inside a single bounded context.*

1. **No God-Orchestrator:** No single workflow coordinates *Intake → Gating → Backlog → Dispatch → Delivery → Debt → Decision*.
2. **Schema Isolation:** Each bounded context owns a dedicated PostgreSQL schema inside `agent_economics` (`intake`, `gating`, `backlog`, `dispatch`, `delivery`, `debt`, `decision`) plus shared infrastructure schema `eda`. Cross-context reads/writes are forbidden; contexts communicate exclusively through immutable domain events.
3. **Dumb Pipe, Smart Endpoints:** Producers commit their local aggregate mutation and append a self-contained domain event in one ACID transaction. A domain-blind **Outbox Relay** delivers each event to subscribed contexts via Temporal `SignalWithStartWorkflow` or `StartWorkflow`.
4. **Isolated Task Queues:** Each context owns its own Temporal worker task queue (`ctx-intake`, `ctx-gating`, `ctx-backlog`, `ctx-dispatch` + `chief-<FAMILY>`, `ctx-delivery`, `ctx-debt`, `ctx-decision`). A stalled consumer in one context never blocks another.

| Bounded Context | Schema & Task Queue | Aggregates / Workflows | Emits | Subscribes To |
| :--- | :--- | :--- | :--- | :--- |
| **Intake** | `intake` / `ctx-intake` | File-intake ACL, `GitHubDiscoveryWorkflow`, repo classifier, canonical order dedup | `RepoDiscovered`, `OrderSubmitted`, `DecisionRequested` | `DecisionResolved` |
| **Gating** | `gating` / `ctx-gating` | `GateAValidationWorkflow`, Gate B verifier, repo registry & family mapping, DB quarantine | `GateAApproved`, `GateAQuarantined`, `DecisionRequested` | `OrderSubmitted`, `RepoDiscovered` *(registration candidates)*, `DecisionResolved` |
| **Backlog / Queue** | `backlog` / `ctx-backlog` | `BacklogFamilyWorkflow` (`backlog-family-<FAMILY>`), wave & feature-set DAGs, `PRIORITY HOLD` invariant | `WaveCompleted`, `OrderSubmitted` *(staged successor release)*, `DecisionRequested` | `GateAApproved`, `CardDispatched`, `ChiefRunCompleted`, `PRMerged`, `GateAQuarantined`, `DebtResolved`, `DecisionResolved` |
| **Dispatch / Routing** | `dispatch` / `ctx-dispatch` | Model/effort capability scorer, attempt ledger, chief router, dispatch-time `PRIORITY HOLD` guard | `CardDispatched`, `ChiefRunCompleted` | `GateAApproved`, `WaveCompleted`, `PRMerged`, `DecisionResolved` |
| **Delivery** | `delivery` / `ctx-delivery` | `DeliveryTrackerWorkflow`, PR status & merge verifier | `PRMerged` | `CardDispatched`, `ChiefRunCompleted` |
| **Debt** | `debt` / `ctx-debt` | Gate A/B & CoE debt ledger, escalation-floor tracker, DLQ triage | `DebtRaised`, `DebtResolved` | `GateAQuarantined`, `ChiefRunCompleted` *(failed/stalled)*, `PRMerged`, `DecisionResolved` |
| **Decision** | `decision` / `ctx-decision` | `DecisionEscalationWorkflow` (1h Lead SLA, absence check, Telegram notifier, reply resolver) | `DecisionResolved` | `DecisionRequested` |

---

## 4. Domain Event Catalog

All events share a standard envelope: `event_id` (UUIDv7), `global_seq`, `event_type`, `schema_version`, `aggregate_type`, `aggregate_id`, `aggregate_seq`, `idempotency_key`, `correlation_id`, `causation_id`, `occurred_at`, `producer_context`, and `payload` (JSONB).

| Event | Producer | Deterministic `idempotency_key` | Key Payload Fields |
| :--- | :--- | :--- | :--- |
| `OrderSubmitted` | Intake, Backlog | `order-submitted:<source_kind>:<card_key>:<canonical_sha256>` | `card_key`, `family`, `repo`, `source_kind` (`file|github|choreography`), `priority_class`, `order_sha256`, `stage` |
| `RepoDiscovered` | Intake | `repo-discovered:gh:<repo_id>:<default_branch_sha>:<topics_hash>` (or `:initial`) | `repo_id`, `full_name`, `visibility`, `archived`, `fork`, `default_branch_sha`, `topics`, `classification` |
| `GateAApproved` | Gating | `gate-a:<card_key>:<order_sha256>:<policy_version>` | `card_key`, `family`, `order_sha256`, `findings_count`, `debt_ids` |
| `GateAQuarantined` | Gating | `gate-a-quarantine:<card_key>:<order_sha256>:<policy_version>` | `card_key`, `family`, `order_sha256`, `reason_code`, `quarantine_id` |
| `CardDispatched` | Dispatch | `card-dispatched:<card_key>:<attempt_no>` | `card_key`, `family`, `attempt_no`, `model`, `effort`, `tier`, `thinking_budget`, `rationale` |
| `ChiefRunCompleted` | Dispatch | `chief-run-completed:<card_key>:<attempt_no>:<workflow_run_id>` | `card_key`, `family`, `attempt_no`, `status` (`succeeded|failed|aborted`), `pr_url`, `pr_number` |
| `PRMerged` | Delivery | `pr-merged:gh:<repo_id>#<pr_number>:<merge_commit_sha>` | `card_key`, `family`, `repo_id`, `repo_full_name`, `pr_number`, `merge_commit_sha` |
| `WaveCompleted` | Backlog | `wave-completed:<family>:<wave_id>` | `family`, `wave_id`, `wave_number`, `member_cards`, `completion_mode`, `completed_at` |
| `DebtRaised` | Debt | `debt-raised:<family>:<source_event_id>:<finding_hash>` | `debt_id`, `family`, `card_key`, `severity`, `category`, `source` |
| `DebtResolved` | Debt | `debt-resolved:<debt_id>:<resolver_event_id>` | `debt_id`, `family`, `resolution`, `resolved_by_card` |
| `DecisionRequested` | Intake, Gating, Backlog | `decision-requested:<origin_context>:<subject_key>:<epoch>` | `decision_id`, `origin_context`, `subject_key`, `summary`, `options`, `recommendation`, `sla_seconds` (default 3600) |
| `DecisionResolved` | Decision | `decision-resolved:<decision_id>` | `decision_id`, `chosen_option`, `actor` (`engineering_lead|owner_telegram`), `resolved_at`, `audit_ref` |

---

## 5. Choreography Rules (Replacing External Queue-Release Routines)

All three external queue-release routines are replaced by event-driven policies inside `BacklogFamilyWorkflow` (`ctx-backlog`):

1. **Stalled Backlog Waves (Explicit Unambiguous Completion Rule):**
   - Wave `N` is **not** complete merely because its cards cleared Gate A or were dispatched.
   - A wave member is considered **finished** only when the Backlog context has observed either `PRMerged` or `ChiefRunCompleted(status=succeeded)` with a verified open PR (configurable per wave via `completion_mode: pr_opened | pr_merged`, defaulting to `pr_opened` for stalled waves so review latency does not stall wave `N+1`, while strictly requiring chief execution to have finished rather than just dispatched).
   - Once every member of Wave `N` for a family is finished (or explicitly waived via `DecisionResolved`), `ctx-backlog` emits `WaveCompleted(family, wave_id)` and immediately emits `OrderSubmitted` for Wave `N+1` members.
2. **CoE & Orchestrator Runtime Feature Sets (`PRMerged` Release):**
   - Each feature-set dependency edge `(predecessor_card -> successor_card)` is stored in `backlog.dependency_edges` (derived from canonical manifests and validated against completeness checks so cards such as `PLT-735` and `PLT-710` cannot silently be omitted).
   - On `PRMerged(predecessor_card)`, `ctx-backlog` evaluates whether the successor's family has an active `PRIORITY HOLD`. If clear, it emits `OrderSubmitted` for the successor.
3. **`PRIORITY HOLD` Domain Invariant:**
   - While any prioritized stalled backlog wave for a family has unfinished members, `backlog.family_state.priority_hold = true`.
   - `ctx-backlog` will not emit `OrderSubmitted` for lower-priority feature sets in that family, and `ctx-dispatch` enforces a defense-in-depth guard rejecting non-stalled dispatches for a held family (allowing already-dispatched in-flight jobs to finish undisturbed).
   - When the final stalled wave emits `WaveCompleted`, `ctx-backlog` atomically clears `priority_hold = false` and releases the next eligible held feature set.

---

## 6. GitHub Periodic Repo Discovery & GitHub-Repo Intake

### Discovery Schedule & Rate-Limit Protection
- **Temporal Schedule:** `schedule-github-repo-discovery` (`OverlapPolicy.SKIP`) runs every **10 minutes**.
- **Endpoints:** Uses authenticated `/user/repos?affiliation=owner&sort=pushed&direction=desc&per_page=100` (and `/orgs/{org}/repos` if organization-owned) so private repositories are visible to the scanner while respecting visibility policies.
- **ETag + Watermark:** Sends `If-None-Match` on page 1 (`304 Not Modified` consumes 0 quota). On `200 OK`, stops paginating once `pushed_at <= last_pushed_watermark`.
- **Circuit Breaker:** Reads `X-RateLimit-Remaining` and `X-RateLimit-Reset`. If remaining < 200, sets `next_allowed_at = reset + 5s` and skips discovery to preserve quota for Delivery and Chief git operations.
- **Canonical Identity:** Deduplicates strictly by immutable numeric GitHub `repo_id` (`github:repo:<repo_id>`), never `owner/name`. Renames update metadata without creating duplicate intake records.

### Deterministic Classification State Machine

Each new or fingerprint-changed repository is classified in strict precedence order:

1. **Hard Policy Guards (No-Agent / Safety):**
   - Matches `keep-private` denylist or `no-agent` / `ignore` topic → `IGNORED_POLICY` (visibility is never altered; no PRs or orders emitted).
   - `archived == true` → `IGNORED_ARCHIVED`.
   - `fork == true` (unless explicitly tagged `orchestrator-opt-in`) → `IGNORED_FORK`.
   - Empty repository (`size == 0` or no default-branch commit) → `DISCOVERED_EMPTY` (re-checked when `pushed_at` advances).
2. **Already Registered:**
   - `repo_id` exists in `gating.repo_registry` → sync rename/visibility drift; if a new `v_sketch` tag or `.orchestrator.yaml` stage change appears, evaluate under Idea Intake below.
3. **Idea Repo Intake (`v_sketch` → `v_draft` → `v0.1`):**
   - Repository carries tag `v_sketch` (or `.orchestrator.yaml` with `kind: idea, stage: v_sketch`) and contains required sketch artifacts (`features/*.feature`, HLD, design docs).
   - Intake emits `OrderSubmitted(source_kind=github, stage=v_draft_enrichment)` referencing the repository URL, `repo_id`, tag `v_sketch`, and commit SHA.
   - Once the orchestrator enriches the design into `v_draft`, a follow-on `OrderSubmitted(stage=v0.1_mvp)` initiates MVP delivery.
4. **Registration Candidate:**
   - Active repository with clear family marker (topic `family:<FAMILY>` or `.orchestrator.yaml`) → `ctx-gating` registers it into `gating.repo_registry` (with default safe dry-run/manifest settings) and emits audit record.
5. **Ambiguous / Private Unclassified Repo:**
   - Active repository with no clear family mapping or private repo without explicit opt-in → emits `DecisionRequested` asking whether to register (and under which family) or add to `keep-private` / ignore list.

---

## 7. Decision Escalation (1-Hour Lead SLA & Telegram Fallback)

When any context emits `DecisionRequested`:

1. `ctx-decision` starts `DecisionEscalationWorkflow` with deterministic ID `decision-<decision_id>`.
2. **Absence Fast-Path:** Checks Engineering Lead heartbeat / availability record. If the Lead is explicitly marked absent/offline, escalates immediately instead of waiting 1 hour.
3. **1-Hour SLA Timer:** Otherwise starts a durable Temporal timer for `sla_seconds` (default **3600s / 1 hour**).
   - If the Engineering Lead resolves via Temporal Signal/Update (`resolve_decision`) before the timer fires, the workflow records the decision, emits `DecisionResolved`, and exits.
4. **Automatic Telegram Escalation:** If the 1-hour timer fires without resolution:
   - Calls the existing deterministic Telegram notification path (no LLM dependency, secret from runtime env) with a concise, anonymized summary: `decision_id`, origin context, subject, options, recommendation (if any), and reply format (`/decide <decision_id> <option>`).
   - Sends bounded reminders (e.g., at +4h and +24h, respecting quiet hours unless marked `urgent`) and never spams.
5. **Owner Reply Resolution & Audit:**
   - Verified replies from `TELEGRAM_ALLOWED_CHAT_ID` signal `DecisionEscalationWorkflow`, which validates the chosen option, persists an immutable row in `decision.escalations`, emits `DecisionResolved`, and sends a brief Telegram confirmation.

---

## 8. Elimination of Known Gaps from Prototype

| Prototype Gap | Architectural Fix in `v_sketch` |
| :--- | :--- |
| Conflicting intake copy silently treated as "already released" | File-intake ACL hashes canonical order content (`canonical_sha256`). Same `card_key` + same SHA = idempotent no-op; same `card_key` + **different** SHA = quarantined as conflict + `DecisionRequested` emitted. |
| Relative quarantine path (`var/gate-a/gate-a-quarantine.json`) | Canonical quarantine state lives in PostgreSQL (`gating.quarantine_records`). Any legacy JSON export uses an explicit absolute configured path validated at startup. |
| Missing static table entries (`PLT-735`, `PLT-710`) | Wave and feature-set graphs are loaded into `backlog.queue_items` with a startup/sync completeness invariant that cross-checks staged manifests and emits `DecisionRequested` on any orphan card. |
| Ambiguous stalled-wave completion rule | Explicitly encoded in Gherkin and `BacklogFamilyWorkflow`: a wave completes only when every member has finished execution (`ChiefRunCompleted(succeeded)` with PR or `PRMerged`), never on Gate A approval or dispatch alone. |
