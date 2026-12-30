@choreography @intake @github-discovery @v_sketch
Feature: Periodic GitHub repository discovery and GitHub-repo intake
  As the Intake bounded context
  I want to periodically scan the GitHub account for new or updated repositories
  So that new idea sketches and service repositories enter the orchestrator automatically without breaking visibility rules

  Scenario: Steady-state poll uses ETag and consumes zero quota on 304
    Given the GitHub discovery schedule runs every 10 minutes
    And "intake.github_poll_cursors" stores an ETag from the previous scan
    When the GitHub API responds with HTTP 304 Not Modified
    Then no repository inspection calls are made
    And no duplicate "RepoDiscovered" events are emitted

  Scenario: New v_sketch idea repository enters autonomous v_draft enrichment
    Given a new public repository "COPUR/example-idea" with numeric repo_id 900001 is pushed
    And the repository carries tag "v_sketch" and ".orchestrator.yaml" with kind "idea"
    When the GitHub discovery scan runs
    Then Intake emits "RepoDiscovered" keyed by "github:repo:900001"
    And Intake emits "OrderSubmitted" with source_kind "github" and stage "v_draft_enrichment" referencing tag "v_sketch"

  Scenario: New active repository with family marker registers in Gate A
    Given a new non-fork, non-archived repository with numeric repo_id 900002 has topic "family:CON"
    When Intake emits "RepoDiscovered" for repo_id 900002
    Then Gating registers repo_id 900002 in "gating.repo_registry" mapped to family "CON"

  Scenario: Repository rename updates metadata without duplicate intake
    Given repository repo_id 900002 is already registered as "COPUR/old-name"
    When a scan observes repo_id 900002 renamed to "COPUR/new-name" with no stage change
    Then "intake.discovered_repos" updates full_name to "COPUR/new-name"
    And no duplicate "OrderSubmitted" event is emitted

  Scenario: Forks, archived repos, and keep-private repos are safely ignored
    Given a discovery scan encounters:
      | repo_id | archived | fork  | keep_private |
      | 900010  | true     | false | false        |
      | 900011  | false    | true  | false        |
      | 900012  | false    | false | true         |
    When the classification state machine evaluates each repository
    Then none of those repositories emits "OrderSubmitted"
    And repository visibility is never modified

  Scenario: Ambiguous or private unclassified repository escalates via DecisionRequested
    Given a new active private repository with numeric repo_id 900020 has no family topic and is not on the keep-private denylist
    When the classification state machine evaluates repo_id 900020
    Then Intake emits "DecisionRequested" asking whether to register it to a family or add it to keep-private
    And no code dispatch or visibility change occurs before "DecisionResolved"

  Scenario: Rate-limit circuit breaker pauses discovery below headroom floor
    Given a GitHub API response reports "X-RateLimit-Remaining" of 150
    When the discovery activity processes the response headers
    Then "intake.github_poll_cursors.next_allowed_at" is set to "rate_limit_reset_at + 5s"
    And subsequent scheduled discovery ticks skip API calls until reset
