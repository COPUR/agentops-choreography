@choreography @eda @outbox @v_sketch
Feature: PostgreSQL event store, transactional outbox, idempotency, replay, and DLQ
  As the orchestrator event backbone
  I want every domain event to be durably persisted, atomically fanned out, and idempotently delivered
  So that retries, restarts, and outages never lose or duplicate domain transitions

  Scenario: Atomic event append and outbox fan-out on commit
    Given bounded context "gating" approves card "PLT-756"
    When the commit helper persists the aggregate mutation and appends "GateAApproved"
    Then the local aggregate row, "eda.domain_events" row, and matching "eda.outbox_deliveries" rows commit in a single PostgreSQL transaction
    And a best-effort "pg_notify('eda_outbox', '')" signal is emitted on commit

  Scenario: Duplicate write-side event emission is an idempotent no-op
    Given "eda.domain_events" already contains an event with idempotency_key "pr-merged:gh:100#42:abc123"
    When a retried Delivery activity attempts to append the same event
    Then the insert conflicts cleanly on "idempotency_key"
    And no duplicate "eda.domain_events" or "eda.outbox_deliveries" rows are created

  Scenario: Outbox relay pauses safely during Temporal outage and resumes in order
    Given pending deliveries exist in "eda.outbox_deliveries"
    And the Temporal server returns gRPC "UNAVAILABLE"
    When the Outbox Relay attempts delivery
    Then the deliveries are not promoted to "eda.dead_letter_events"
    And the relay applies capped exponential backoff
    And once Temporal recovers, the relay delivers all pending rows in "global_seq" order

  Scenario: Poison-pill event is quarantined to DLQ without blocking other families
    Given subscription "backlog-consumer" has "strict_partition_order" enabled per family
    And an event for partition "CON" fails deserialization until "attempts" reaches "max_attempts"
    When the Outbox Relay moves the delivery to "eda.dead_letter_events"
    Then subsequent events for partition "CON" wait behind the quarantined head-of-line item
    And events for partition "PLT" continue delivering normally
    And after remediation and re-drive of the DLQ item, partition "CON" resumes cleanly

  Scenario: Deterministic projection replay skips uncommitted concurrent transactions
    Given an operator triggers a projection rebuild for "backlog"
    When the replay scanner reads "eda.domain_events"
    Then it filters with "txid < pg_snapshot_xmin(pg_current_snapshot())" ordered by "(txid, global_seq)"
    And the rebuilt projection matches live state with zero skipped events
