# Learning guide — personal work pending

Documentation review, a personal code walkthrough and an independently implemented change remain pending. Automated evidence does not complete those learner activities.

Read `models.py`, `participant.py`, `orchestrator.py`, `transport.py`, `api.py`, then the real demonstration. Follow the exact points where local transactions commit and where HTTP begins. Compare actual SQLite tests, mocked transport fixtures and genuine independent-process observations.

A saga is a sequence of local decisions, not one distributed database transaction. An idempotency receipt remembers a decision so a repeated request cannot repeat its effect. Compensation is a new business action that attempts to reverse an earlier effect; it can fail independently.

Predict outcomes for a crash before participant commit, after commit but before response, after the orchestrator records a receipt, and during compensation. Explain why a timeout and a missing receipt cannot prove that an in-flight write failed. Trace the same stable operation ID through reconciliation and restart.

For debugging, compare each participant's actual snapshot with the orchestrator's known receipts and unknown flags. Independently sum available and active resources. Explain how a conserved total can coexist with an unresolved saga holding capacity. Do not delete databases, reset IDs or mark manual review complete to make a check pass.

Interview practice: distinguish local ACID from distributed atomicity; explain durable rejected decisions, reverse compensation order, bounded attempts across restart, stale completion rejection and why compensation is not automatic rollback.

## Reserved independent challenge

Add an operator-approved reconciliation CLI for unresolved synthetic sagas. This challenge remains **unimplemented**. Design authorization, evidence review, exact-action binding, irreversible decision handling and focused tests before implementing it independently. The base completed-saga cancellation endpoint is not that reconciliation workflow.
