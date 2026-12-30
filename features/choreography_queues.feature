@choreography @backlog @v_sketch
Feature: Event-driven queue choreography and PRIORITY HOLD enforcement
  As the orchestrator platform
  I want staged waves and feature sets to advance strictly on domain events
  So that no external scheduled routine is required and stalled priorities are always honoured

  Scenario: Stalled wave does not complete merely on Gate A approval or dispatch
    Given family "PLT" has stalled Wave 1 containing cards "PLT-740", "PLT-741", and "PLT-735"
    And all three cards have emitted "GateAApproved" and "CardDispatched"
    And none of the three cards has emitted "ChiefRunCompleted" or "PRMerged"
    When the Backlog context evaluates Wave 1 completion for family "PLT"
    Then "WaveCompleted" is not emitted for Wave 1
    And no Wave 2 card emits "OrderSubmitted"

  Scenario: Stalled wave completes once every member finishes execution
    Given family "PLT" has stalled Wave 1 with completion mode "pr_opened"
    And cards "PLT-740" and "PLT-741" have emitted "ChiefRunCompleted" with status "succeeded" and a valid PR URL
    And card "PLT-735" emits "ChiefRunCompleted" with status "succeeded" and a valid PR URL
    When the Backlog context processes the final "ChiefRunCompleted" event
    Then "WaveCompleted" is emitted for family "PLT" Wave 1
    And "OrderSubmitted" is emitted for every staged member of Wave 2

  Scenario: PRIORITY HOLD blocks lower-priority feature sets until stalled waves clear
    Given family "PLT" has an active stalled backlog wave
    And CoE card "PLT-711" has successor "PLT-712" waiting on "PRMerged"
    When "PRMerged" is emitted for "PLT-711"
    Then the Backlog context records "PLT-711" as merged
    And "OrderSubmitted" is not emitted for "PLT-712" while "priority_hold" is true for family "PLT"
    And when the final stalled wave for family "PLT" emits "WaveCompleted"
    Then "priority_hold" becomes false for family "PLT"
    And "OrderSubmitted" is emitted for "PLT-712"

  Scenario: Feature-set successor releases on predecessor PRMerged when no PRIORITY HOLD is active
    Given family "PLT" has "priority_hold" set to false
    And orchestrator runtime feature "PLT-730" has successor "PLT-731"
    When Delivery emits "PRMerged" for "PLT-730" with a verified merge commit SHA
    Then Backlog emits "OrderSubmitted" for "PLT-731"

  Scenario: Orphan staged card missing from dependency graph raises DecisionRequested
    Given staged manifest synchronization detects card "PLT-710" without a wave or predecessor entry
    When the Backlog completeness check runs
    Then the card is not silently dropped
    And "DecisionRequested" is emitted for the orphan card
