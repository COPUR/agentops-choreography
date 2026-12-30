@choreography @decision @telegram @v_sketch
Feature: Autonomous decision escalation with 1-hour Engineering Lead SLA
  As the owner
  I want pending decisions to escalate automatically to Telegram if Engineering Lead is absent or does not decide within 1 hour
  So that autonomous orchestration never stalls indefinitely waiting on a decision

  Scenario: Engineering Lead resolves decision within 1 hour without Telegram escalation
    Given "DecisionRequested" is emitted with decision_id "DEC-001" and sla_seconds 3600
    And Engineering Lead heartbeat is active
    When Engineering Lead signals "resolve_decision" with a valid option after 15 minutes
    Then "DecisionEscalationWorkflow" records the audit entry
    And "DecisionResolved" is emitted with actor "engineering_lead"
    And no Telegram escalation message is sent to the owner

  Scenario: Decision escalates automatically to Telegram after 1-hour SLA breach
    Given "DecisionRequested" is emitted with decision_id "DEC-002" and sla_seconds 3600
    And Engineering Lead does not resolve the decision within 3600 seconds
    When the durable 1-hour Temporal timer fires
    Then the workflow sends an anonymized escalation message to the owner via the existing Telegram reporting path
    And "decision.escalations" records "escalated_at" and "telegram_message_id"

  Scenario: Immediate escalation when Engineering Lead is absent
    Given Engineering Lead is marked absent or heartbeat is stale beyond threshold
    When "DecisionRequested" is emitted with decision_id "DEC-003"
    Then "DecisionEscalationWorkflow" escalates to the owner on Telegram immediately without waiting 1 hour

  Scenario: Owner Telegram reply resolves the decision and emits DecisionResolved
    Given "DEC-002" has been escalated to Telegram with valid options "approve" and "reject"
    When an authenticated reply "/decide DEC-002 approve" arrives from the allowed owner chat ID
    Then "DecisionEscalationWorkflow" validates the option and persists the resolution in "decision.escalations"
    And "DecisionResolved" is emitted with actor "owner_telegram" and chosen_option "approve"
    And a brief confirmation is sent on Telegram

  Scenario: Unauthorized chat ID reply is rejected and audited
    Given "DEC-002" is awaiting owner resolution on Telegram
    When a message "/decide DEC-002 approve" arrives from a non-allowed chat ID
    Then the workflow ignores the message and does not emit "DecisionResolved"
    And a security audit entry is recorded
