# Center of Excellence (CoE) Thresholds

**Stage:** `v_sketch`

These thresholds govern operational excellence, resilience, performance, error budgets, and EU DORA / Business Continuity Planning (BCP) alignment for the single-VM orchestrator deployment. Findings from per-PR CoE reviews are non-blocking and automatically attach as debt to the family's next work item.

---

## 1. Resilience & Reliability SLOs

| Metric | Threshold | Measurement Source | Breach Action |
| :--- | :--- | :--- | :--- |
| Outbox delivery success rate (excluding Temporal planned maintenance) | **≥ 99.9%** | `eda.outbox_deliveries` | Raise `DebtRaised` (high) + alert |
| Duplicate side-effect rate across retries/restarts | **0%** | `eda.consumer_checkpoints` + dispatch ledger audit | Immediate P1 defect & block cutover |
| Event dead-letter rate (`eda.dead_letter_events`) | **< 0.5%** of emitted events | `eda.dead_letter_events / eda.domain_events` | Immediate alert on any `strict_partition_order=true` DLQ or ≥ 3 DLQs/hour |
| Gate A false-quarantine rate | **< 2%** of valid orders | `gating.quarantine_records` (`quarantined → released` ratio) | Raise `DebtRaised` on Gating policy |
| Telegram decision escalation delivery within 5 min of 1h SLA breach | **≥ 99.0%** | `decision.escalations` | Retry with backoff + watchdog alert |
| Conflicting intake silent-pass rate | **0%** | `intake.canonical_orders` conflict tests | Hard invariant; must remain 0 |

---

## 2. Performance SLOs (Latency & Throughput)

| Metric | Target | Notes |
| :--- | :--- | :--- |
| Outbox relay end-to-end delivery latency (commit → Temporal signal accepted) | **p50 ≤ 150 ms**, **p95 ≤ 1.0 s**, **p99 ≤ 5.0 s** | With `LISTEN/NOTIFY` wakeup + 1s fallback poll |
| Choreography reaction latency (`PRMerged` / `WaveCompleted` → successor `OrderSubmitted`) | **p95 ≤ 10 s** | Excludes `PRIORITY HOLD` wait time |
| GitHub repo discovery cycle duration (steady-state `304` / incremental) | **p95 ≤ 5 s** (304: **≤ 1 s**) | 10-minute Temporal Schedule |
| GitHub API `304 Not Modified` cache-hit ratio | **≥ 85%** of steady-state polls | Preserves API quota |
| GitHub API rate-limit headroom floor | **≥ 200 requests remaining** | Circuit breaker pauses discovery below floor |
| Sustained event throughput headroom | **≥ 50 events/sec** | ≥ 5× peak burst on single-VM Postgres + Temporal |
| Control-plane overhead share of automated lead time | **< 1%** | Keeps orchestration overhead negligible |

---

## 3. Error Budgets & Alerting

- **Rolling Window:** 30 days.
- **Control-Plane Availability Budget:** 99.5% (3.6 hours/month unplanned control-plane unavailability).
- **Fast-Burn Alert:** > 5% of monthly error budget consumed within 1 hour → immediate Telegram alert via native VM monitoring.
- **Slow-Burn Alert:** > 10% of monthly error budget consumed within 24 hours → automatic `DebtRaised` attached to `PLT` family's next work item.
- **Budget Exhausted:** Freeze non-essential feature releases for `PLT` until reliability debt is resolved.

---

## 4. DORA & BCP Targets (RTO / RPO)

| Category | Metric | Target | Single-VM Operational Reality |
| :--- | :--- | :--- | :--- |
| **DORA** | Deployment / Merge Frequency | **≥ 1 merged PR / active family / day** | Zero manual queue-release interventions |
| **DORA** | Automated Lead Time (`OrderSubmitted` → `PRMerged`, excl. human/hold wait) | **Median ≤ 4 hr**; **p90 ≤ 24 hr** | Control-plane overhead < 1% |
| **DORA** | Change Failure Rate (Gate B/CI failure or revert/debt post-dispatch) | **≤ 15%** *(ratchet target ≤ 10%)* | Autonomous-agent baseline |
| **DORA** | Control-Plane MTTR | **≤ 30 min** | Worker restart + lease expiry + Temporal replay |
| **BCP** | **RPO — Process / VM Crash** | **0 events** | Postgres WAL fsynced on VM disk |
| **BCP** | **RPO — VM Disk Loss** | **≤ 15 min** *(target **≤ 5 min** with continuous WAL archiving)* | Automated off-VM Postgres backup (`agent_economics` + Temporal DBs) |
| **BCP** | **RTO — Worker / Service Crash** | **≤ 2 min** | Supervisor restart + 60s outbox lease expiry + Temporal replay |
| **BCP** | **RTO — Full Cold VM Rebuild** | **≤ 2 hr** | Provision VM → restore Postgres backup → start Temporal & workers → reconciliation sweep (monthly restore drill) |

---

## 5. Per-PR Iterative CoE Review Gate (Non-Blocking)

Every PR implementing `v_draft` and `v0.1` is evaluated against:
1. **Idempotency proof:** Every new event producer and consumer has a red-first test proving duplicate delivery causes zero duplicate side effects.
2. **No new runtime dependency:** No external broker, cache, or sidecar introduced without an approved ADR.
3. **Anonymity & secret hygiene:** Zero personal names, locations, host paths, or raw credentials in code, tests, logs, or Telegram payloads.
4. **Failure-mode coverage:** Every new external I/O call maps to an `EX-*` code with bounded timeout and retry/circuit-breaker policy.
5. **Debt attachment:** Any CoE finding is recorded as `DebtRaised` and attached to the next `PLT` work item rather than blocking pipeline flow.
