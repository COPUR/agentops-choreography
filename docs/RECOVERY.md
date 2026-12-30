# Recovery Design: Orchestrator Choreography

**Stage:** `v_sketch`

---

## 1. Recovery Principles

1. **PostgreSQL is the source of truth for events; Temporal is the source of truth for in-flight workflow execution.**
2. **Zero silent data loss:** Every failure either retries automatically with bounded backoff or lands in an inspectable quarantine/DLQ table with an audit trail.
3. **Blast-radius isolation:** A failure in one family or one bounded context must never block healthy families or contexts.

---

## 2. Automated Recovery Playbooks

### R-01: Worker Crash or Deploy Mid-Flow (`EX-001`)
- **Outbox:** Any row leased by the crashed worker expires automatically after `lease_expires_at` (60s) and is claimed by the restarted worker via `FOR UPDATE SKIP LOCKED`.
- **Temporal Workflows:** In-flight workflows replay from Temporal event history upon worker reconnection. Activities use deterministic `idempotency_key`s so re-executed steps do not duplicate events or dispatches.
- **Target RTO:** ≤ 2 minutes. **RPO:** 0 events.

### R-02: Temporal Outage (`EX-002`)
- Producers continue committing local state + `eda.domain_events` + `eda.outbox_deliveries` in PostgreSQL (for non-Temporal HTTP/CLI/file-ACL producers).
- The Outbox Relay detects gRPC `UNAVAILABLE`, does **not** increment poison-pill DLQ counters, and backs off up to 300s while probing Temporal health.
- When Temporal recovers, the relay drains pending deliveries in strict `global_seq` order.
- An independent native VM watchdog alerts the owner on Telegram if Temporal remains down beyond its health threshold.

### R-03: GitHub API Outage or Rate-Limit Exhaustion (`EX-004`, `EX-005`)
- `intake.github_poll_cursors` retains the last confirmed `etag` and `last_pushed_watermark`; failed scans never advance the watermark.
- On `remaining < 200`, discovery pauses until `rate_limit_reset_at + 5s`. Upon reset, the next scheduled run resumes from the saved watermark and catches every repository pushed during the pause.

### R-04: Dead-Letter Queue (DLQ) Inspection & Safe Re-Drive (`EX-007`)
1. Inspect quarantined rows in `eda.dead_letter_events` (grouped by `subscription_id`, `partition_key`, `error_code`).
2. Fix the underlying consumer bug or schema mismatch and deploy the worker.
3. Run the deterministic re-drive command for a specific `dlq_id` or `subscription_id`:
   - Resets the linked `eda.outbox_deliveries` row to `status='pending', attempts=0, next_attempt_at=now()`.
   - Stamps `redriven_at = now(), redrive_actor = <actor>` on `eda.dead_letter_events`.
4. If `strict_partition_order=true`, unblocking the head-of-line row automatically unblocks subsequent queued events for that `partition_key`.

### R-05: Deterministic Event Replay
The immutable `eda.domain_events` log supports three replay modes:
- **Projection Rebuild:** Truncate a context's read-model table and scan `eda.domain_events` with `txid < pg_snapshot_xmin(pg_current_snapshot()) ORDER BY txid, global_seq`.
- **Selective Subscription Replay:** Re-enqueue deliveries for a specific `subscription_id` and `(from_seq, to_seq)` or `(aggregate_type, aggregate_id)` range; consumer checkpoints skip already-handled `event_id`s unless explicitly cleared for a targeted rebuild.
- **Dry-Run Replay:** Execute replay against a shadow schema to verify invariants before touching live state.

### R-06: Partial Wave Recovery (`EX-008`)
- When a wave member is quarantined (`GateAQuarantined`) or fails execution (`ChiefRunCompleted(failed)`), `BacklogFamilyWorkflow` holds `WaveCompleted`.
- **Automatic path:** Rework/debt escalation dispatches a more capable retry; once that card finishes, `BacklogFamilyWorkflow` re-evaluates the wave and emits `WaveCompleted`.
- **Decision path:** If retry budget is exhausted, `DecisionRequested` offers three options: `retry_with_override`, `waive_card_and_advance_wave`, or `hold_wave`. `DecisionResolved` transitions the wave deterministically.

### R-07: Conflicting Intake Copy Recovery (`EX-009`)
- Conflicting intake files are quarantined in `gating.quarantine_records` with both the existing `canonical_sha256` and the incoming `conflict_sha256`.
- Resolving the `DecisionRequested` event either:
  - `keep_existing`: archives the conflicting copy and closes quarantine, or
  - `supersede_with_new`: updates `intake.canonical_orders.canonical_sha256` and emits a fresh `OrderSubmitted` with the new SHA.

### R-08: Cold VM Rebuild & Reconciliation Sweep
1. Provision VM and restore latest off-VM PostgreSQL backup (`agent_economics` + Temporal databases).
2. Start PostgreSQL, Temporal, and bounded-context workers.
3. Run the **Reconciliation Sweep** activity:
   - Compares `intake.discovered_repos` against live GitHub account state.
   - Compares open PRs in `ctx-delivery` against live GitHub PR merge state (emitting any missed `PRMerged` events).
   - Verifies all active `backlog-family-<FAMILY>` and `decision-<id>` workflows are running and restarts any missing ones via `SignalWithStart`.
4. **Verification:** Execute a monthly restore drill against an isolated test instance to confirm RPO/RTO compliance.
