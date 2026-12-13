# Verification evidence

The deterministic suite uses actual local SQLite transactions and explicit protocol fixtures. It verifies receipt replay/conflict, stable rejection after capacity changes, rollback, concurrent conservation, restart budgets, exact response binding, reverse compensation, manual review, strict parsing, deadlines and owned cleanup. Mocked transports are labeled and are not real distributed-runtime evidence.

The first genuine direct demo passed all seven checks in 9.4503 seconds with all six owned-cleanup assertions true. Its exact public receipt is retained in `docs/first-runtime.json` (SHA256 `d0fcd45a7dc3bd0bbf7f1234b87ad0a40fa08fc2edf51dd696e0128503a81f40`). After the initialization-sidecar guard, the final-source direct run independently passed all seven checks in 7.85 seconds with all cleanup assertions true. Its receipt is `docs/direct-runtime.json` (SHA256 `bd27a5d1bb495b86f6c89ce5a1d430fd0653b4c5b4806087c12a48bc3e73d375`). Neither duration is a performance benchmark. Observations include successful completion; rejected inventory and fulfillment reservations; reverse compensation; duplicate/conflicting submissions; an actual timeout after a committed effect followed by a separate HTTP receipt reconciliation; orchestrator interruption/restart; one failed compensation followed by recovery; unresolved outcome retained as manual review; and independent final HTTP resource totals.

Expected evidence includes direct `evidence/runtime.json`, separate `evidence/installed-runtime.json`, installed-wheel identity/cleanup, source tests/coverage, hash-locked dependency audit and exact-commit Actions. Failed attempts must retain partial receipts and invalidate an older PASS. Runtime stdout must equal its JSON receipt. All owned processes, listeners, descriptors, clients and temporary state must be cleaned up.

The current deterministic suite passed 66 tests. Database-loss regressions establish that normal reopen cannot silently recreate deleted/truncated/replaced state; initialization also refuses pre-existing sidecars. The full authoring gate and clean installed-package execution passed as recorded below; exact-commit hosted CI is a separate batch release gate. The upstream Starlette TestClient/HTTPX deprecation warning remains visible when emitted. Personal learning and the reserved reconciliation CLI remain pending.

## Recorded authoring verification — 2026-12-12 (America/New_York)

The full quality runner passed Ruff lint and format, pytest, dependency consistency, hash-locked dependency audit, source/wheel builds, and a clean installed-wheel real runtime demonstration.

- Tests: 66 collected, 0 failures, 0 errors, 0 skipped.
- Statements: 721/812 (88.79%).
- Branches: 241/314 (76.75%).
- Combined coverage: 85.44%.
- Dependency audit: 53 distributions, 0 known findings at audit time.
- Direct actual runtime: PASS; 7 named scenario checks, reported separately from pytest cases.
- Clean installed wheel: real network/process demonstration passed from outside the source tree; temporary environment removed.
- Scoped cleanup: every recorded direct and installed-runtime cleanup condition passed.

Measurements: [quality.json](quality.json), [direct runtime](runtime.json), [installed runtime](installed-runtime.json), and [captured demonstration](demo.txt). The two runtime executions are repeated verification, not distinct feature or test-case counts. Their timings are measurements of a tiny synthetic demonstration, not throughput or scalability benchmarks.

This authoring evidence is distinct from Linux GitHub Actions. The batch release checkpoint records the matching published SHA and successful CI run. Source fingerprints cover program, tests, runtime scripts and dependency/CI configuration; report sealing happens afterward. The authoring archive hash describes the archive built during that gate, before these measured reports were sealed. CI builds the published documentation too. Dependency audit coverage does not constitute a complete native-library or infrastructure security assessment. Personal documentation review, code walkthrough and independent practice remain pending.
