# Implementation Design: Orchestrator Choreography

**Stage:** `v_sketch`

---

## 1. PostgreSQL Schema (`agent_economics`)

All event-store infrastructure lives in schema `eda`. Each bounded context owns its own schema (`intake`, `gating`, `backlog`, `dispatch`, `delivery`, `debt`, `decision`).

```sql
CREATE SCHEMA IF NOT EXISTS eda;

-- 1. Immutable append-only domain event log
CREATE TABLE eda.domain_events (
    global_seq        BIGSERIAL PRIMARY KEY,
    event_id          UUID NOT NULL UNIQUE,
    txid              XID8 NOT NULL DEFAULT pg_current_xact_id(),
    event_type        TEXT NOT NULL,
    schema_version    INT NOT NULL DEFAULT 1,
    aggregate_type    TEXT NOT NULL,
    aggregate_id      TEXT NOT NULL,
    aggregate_seq     BIGINT NOT NULL,
    idempotency_key   TEXT NOT NULL UNIQUE,
    correlation_id    UUID NOT NULL,
    causation_id      UUID,
    producer_context  TEXT NOT NULL,
    payload           JSONB NOT NULL,
    occurred_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (aggregate_type, aggregate_id, aggregate_seq)
);

CREATE INDEX idx_domain_events_type_seq ON eda.domain_events (event_type, global_seq);
CREATE INDEX idx_domain_events_txid_seq ON eda.domain_events (txid, global_seq);

-- 2. Declarative subscription registry (dumb pipe routing metadata)
CREATE TABLE eda.subscriptions (
    subscription_id        TEXT PRIMARY KEY,
    consumer_context       TEXT NOT NULL,
    event_types            TEXT[] NOT NULL,
    target_task_queue      TEXT NOT NULL,
    target_workflow_type   TEXT NOT NULL,
    delivery_mode          TEXT NOT NULL CHECK (delivery_mode IN ('signal_with_start', 'start_workflow')),
    workflow_id_template   TEXT NOT NULL,
    signal_name            TEXT,
    strict_partition_order BOOLEAN NOT NULL DEFAULT false,
    max_attempts           INT NOT NULL DEFAULT 10,
    enabled                BOOLEAN NOT NULL DEFAULT true
);

-- 3. Transactional outbox delivery queue (expanded atomically on commit)
CREATE TABLE eda.outbox_deliveries (
    delivery_id       BIGSERIAL PRIMARY KEY,
    subscription_id   TEXT NOT NULL REFERENCES eda.subscriptions(subscription_id),
    event_id          UUID NOT NULL REFERENCES eda.domain_events(event_id),
    global_seq        BIGINT NOT NULL,
    partition_key     TEXT NOT NULL,
    status            TEXT NOT NULL DEFAULT 'pending'
                      CHECK (status IN ('pending', 'leased', 'delivered', 'dead_lettered')),
    attempts          INT NOT NULL DEFAULT 0,
    next_attempt_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    lease_owner       TEXT,
    lease_expires_at  TIMESTAMPTZ,
    last_error        TEXT,
    delivered_at      TIMESTAMPTZ,
    UNIQUE (subscription_id, event_id)
);

CREATE INDEX idx_outbox_pending ON eda.outbox_deliveries (status, next_attempt_at, global_seq)
    WHERE status IN ('pending', 'leased');

-- 4. Consumer-side idempotency checkpoints
CREATE TABLE eda.consumer_checkpoints (
    subscription_id   TEXT NOT NULL,
    event_id          UUID NOT NULL,
    processed_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (subscription_id, event_id)
);

-- 5. Dead-letter / quarantine queue for poison pills
CREATE TABLE eda.dead_letter_events (
    dlq_id            BIGSERIAL PRIMARY KEY,
    delivery_id       BIGINT NOT NULL REFERENCES eda.outbox_deliveries(delivery_id),
    subscription_id   TEXT NOT NULL,
    event_id          UUID NOT NULL REFERENCES eda.domain_events(event_id),
    partition_key     TEXT NOT NULL,
    error_code        TEXT NOT NULL,
    error_detail      TEXT NOT NULL,
    attempts          INT NOT NULL,
    quarantined_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    redriven_at       TIMESTAMPTZ,
    redrive_actor     TEXT
);
```

### Context-Specific Key Tables

- `intake.github_poll_cursors(endpoint_key PK, etag, last_pushed_watermark, rate_limit_remaining, rate_limit_reset_at, next_allowed_at)`
- `intake.discovered_repos(repo_id BIGINT PK, full_name, visibility, archived, fork, default_branch_sha, topics_hash, classification, last_seen_at, metadata JSONB)`
- `intake.canonical_orders(card_key PK, canonical_sha256, source_kind, source_ref, status, first_seen_at, last_seen_at)`
- `gating.quarantine_records(quarantine_id UUID PK, card_key, order_sha256, reason_code, detail, status, created_at, resolved_at)`
- `backlog.queue_items(queue_id, card_key, family, wave_number, predecessor_card, priority_class, completion_mode, state)`
- `decision.escalations(decision_id UUID PK, origin_context, subject_key, status, sla_deadline_at, escalated_at, telegram_message_id, reminder_count, resolved_option, resolved_by, resolved_at, audit_log JSONB)`

---

## 2. Atomic Commit Helper & Transaction Visibility

Every producer uses a single shared helper `append_domain_event(conn, event)` inside the same ACID transaction as its local aggregate mutation:

1. Compute deterministic `idempotency_key` and next `aggregate_seq`.
2. `INSERT INTO eda.domain_events (...) ON CONFLICT (idempotency_key) DO NOTHING RETURNING event_id, global_seq`.
   - If no row returned (activity retry), exit cleanly as an idempotent no-op.
3. Expand matching enabled rows from `eda.subscriptions` into `eda.outbox_deliveries` in the **same transaction**.
4. Issue `SELECT pg_notify('eda_outbox', '')` (PostgreSQL fires notifications only on commit).

For any cursor scanning `eda.domain_events` directly (new subscription backfill, projection rebuilds), enforce commit-visibility safety:
```sql
WHERE txid < pg_snapshot_xmin(pg_current_snapshot())
ORDER BY txid, global_seq
```
This guarantees long-running concurrent transactions cannot create sequence gaps that a cursor skips.

---

## 3. Outbox Relay Worker

The Outbox Relay runs as an **in-process async loop** inside the orchestrator worker process (never as a high-frequency Temporal polling workflow that would bloat Temporal history):

- **Wakeup:** Listens on `eda_outbox` via `LISTEN/NOTIFY` with a **1-second fallback poll** (and jittered backoff when Temporal is unavailable).
- **Claiming:** Uses `SELECT ... FROM eda.outbox_deliveries WHERE (status = 'pending' AND next_attempt_at <= now()) OR (status = 'leased' AND lease_expires_at <= now()) ORDER BY global_seq LIMIT 50 FOR UPDATE SKIP LOCKED`.
- **Lease TTL:** 60 seconds, renewed if needed; crash recovery is automatic on lease expiry.
- **Strict Partition Ordering:** When `strict_partition_order = true`, the claim query skips any `partition_key` that has an earlier `pending`, `leased`, or `dead_lettered` delivery for the same `subscription_id`.
- **Temporal Dispatch:**
  - `signal_with_start`: Calls Temporal `SignalWithStartWorkflow` using deterministic `WorkflowId` from `workflow_id_template` (e.g., `backlog-family-{family}`).
  - `start_workflow`: Calls Temporal `StartWorkflow` with deterministic `WorkflowId` and `WorkflowIdReusePolicy.ALLOW_DUPLICATE_FAILED_ONLY`. Treating `WorkflowExecutionAlreadyStartedError` as success makes relay retries idempotent.
- **Failure & DLQ:** Transient failures (Temporal unavailable, network timeout) increment `attempts` and apply capped exponential backoff (2s → 4s → ... → 300s). Non-retryable deserialization/schema errors or `attempts >= max_attempts` transition the row to `dead_lettered`, insert into `eda.dead_letter_events`, and emit an alert.

---

## 4. Three-Layer Idempotency

1. **Write Layer:** `eda.domain_events.idempotency_key UNIQUE` prevents duplicate events on Temporal activity retries.
2. **Relay Layer:** `eda.outbox_deliveries UNIQUE(subscription_id, event_id)` + deterministic Temporal `WorkflowId` prevents duplicate workflow starts.
3. **Consumer Layer:** Every Temporal workflow handler records `event_id` in its local workflow state (bounded LRU / dedup set, persisted to `eda.consumer_checkpoints` by the activity) and ignores already-processed `event_id`s.

---

## 5. Anti-Corruption Layer (ACL) for Legacy File Intake

During the transition from file-based intake to GitHub-repo intake, an ACL in `ctx-intake` bridges existing runtime state without breaking active chief workflows:

- **Existing Intake Folder:** Orders remain in the intake folder after dispatch. The ACL watches the intake directory, normalizes each order + companion `.card.md`, computes `canonical_sha256`, and checks `intake.canonical_orders`:
  - New `card_key` → inserts row, emits `OrderSubmitted`.
  - Existing `card_key` + identical `canonical_sha256` → idempotent no-op.
  - Existing `card_key` + **different** `canonical_sha256` → **never** silently treated as "already released"; marks conflict, records in `gating.quarantine_records`, and emits `DecisionRequested`.
- **Dispatch & Chief Run Bridge:** A lightweight observer activity reconciles existing dispatch ledger entries (`card_keys`, `attempt_keys`), enriched dispatched copies, and the `chief-<FAMILY>` workflow `board` query (`vm_dispatches`: `status`, `timestamp`, `pr_url`) into `CardDispatched` and `ChiefRunCompleted` events until the chief workflow emits them directly.
- **Quarantine Unification:** Replaces relative-path JSON quarantine with `gating.quarantine_records` keyed by `(card_key, order_sha256)`.

---

## 6. Temporal Workflows & Search Attributes

| Workflow | Task Queue | Workflow ID Pattern | Key Search Attributes |
| :--- | :--- | :--- | :--- |
| `GitHubDiscoveryWorkflow` | `ctx-intake` | `gh-discovery-<iso-ts>` (Scheduled every 10m, `SKIP`) | `Context=intake`, `DiscoveryCount` |
| `GateAValidationWorkflow` | `ctx-gating` | `gate-a-<card_key>-<sha8>` | `Context=gating`, `CardKey`, `Family`, `GateStatus` |
| `BacklogFamilyWorkflow` | `ctx-backlog` | `backlog-family-<FAMILY>` (long-lived, `Continue-As-New` every 500 events) | `Context=backlog`, `Family`, `PriorityHold`, `ActiveWave` |
| `DeliveryTrackerWorkflow` | `ctx-delivery` | `delivery-<repo_id>-pr-<pr_number>` | `Context=delivery`, `CardKey`, `Family`, `PRNumber` |
| `DecisionEscalationWorkflow` | `ctx-decision` | `decision-<decision_id>` | `Context=decision`, `DecisionId`, `OriginContext`, `Escalated` |

---

## 7. Phased Migration Plan

1. **`v_sketch` → `v_draft`:** Orchestrator ingests this repo, validates schema and Gherkin completeness, and refines implementation details.
2. **`v0.1` Shadow Mode:** Deploy `eda` schema, Outbox Relay, `GitHubDiscoveryWorkflow`, and `BacklogFamilyWorkflow` emitting events and computing release decisions in shadow mode alongside existing routines, asserting 100% parity (plus catching missing cards / conflicting copies).
3. **Cutover:** Enable live `OrderSubmitted` emission from `BacklogFamilyWorkflow` and `DecisionEscalationWorkflow` Telegram escalation; verify one full wave transition and one PR-merge release end-to-end.
4. **Retire External Routines:** Decommission the three external queue-release routines only after live verification passes.
