@choreography @intake @recovery @v_sketch
Feature: Intake integrity, quarantine hygiene, and partial-wave recovery
  As the orchestrator platform
  I want conflicting intake copies, relative quarantine paths, partial waves, and mid-flow crashes handled deterministically
  So that silent data corruption and hidden stalls cannot occur

  Scenario: Conflicting intake copy is quarantined rather than silently treated as already released
    Given card "PLT-745" was previously ingested with canonical_sha256 "aaa111"
    When a file with card "PLT-745" and different canonical_sha256 "bbb222" appears in intake
    Then Intake does not treat it as already released
    And Gating records the conflict in "gating.quarantine_records"
    And Intake emits "DecisionRequested" with options "keep_existing" and "supersede_with_new"

  Scenario: Identical re-scan of an already ingested intake file is an idempotent no-op
    Given card "PLT-745" was previously ingested with canonical_sha256 "aaa111"
    When the file-intake ACL re-scans the same file with canonical_sha256 "aaa111"
    Then no conflict is raised and no duplicate "OrderSubmitted" event is emitted

  Scenario: Quarantine store uses database backing and rejects relative mirror paths
    Given the Gating service starts with a configured relative legacy quarantine path
    When startup configuration validation runs
    Then startup fails fast with error code "EX-010"
    And canonical quarantine records are persisted in PostgreSQL table "gating.quarantine_records"

  Scenario: Partial wave with a failed card holds WaveCompleted until recovered or waived
    Given family "PLT" Wave 2 has 5 cards and 4 emit "ChiefRunCompleted" with status "succeeded"
    And the 5th card emits "GateAQuarantined"
    When Backlog evaluates Wave 2
    Then "WaveCompleted" is held
    And Debt emits "DebtRaised" for the quarantined card
    And once the 5th card succeeds on rework or is waived via "DecisionResolved"
    Then Backlog emits "WaveCompleted" for Wave 2

  Scenario: Mid-flow worker crash recovers automatically via outbox lease expiry and Temporal replay
    Given the Outbox Relay leases a delivery row with a 60-second lease and crashes before acknowledging
    When 60 seconds elapse and a healthy worker restarts
    Then the expired lease is re-claimed and delivered
    And consumer idempotency guarantees zero duplicate side effects
