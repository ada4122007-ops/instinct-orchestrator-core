# P2 final targeted repair: "leave" shutdown policy

## Problem
`close(inflight="leave")` skipped kill/fail, but it never told the runner it was being detached. The ProcessRunner kept the parent's duplicate stdout/stderr descriptors and its per-assignment bookkeeping, and its `cleanup()` would still delete the workdir artifacts if it were ever reached after detach. Detach was only "not killed", not an explicit contract. The existing test only checked PID survival.

## Change (3 small edits, no refactor)
- `orchestrator/workers.py`
  - `AttemptContext` gets a `detached` flag.
  - `Runner.detach(ctx)`: new hook, default only sets the flag.
  - `ProcessRunner.detach(ctx)`: closes only the parent's own duplicate log descriptors (the child has its own), leaves the process and the whole workdir (spec, heartbeat, result, logs) alone.
  - `ProcessRunner.cleanup(ctx)`: no-op for a detached ctx, so artifacts can never be deleted under a live worker.
- `orchestrator/orchestrator.py`: `close(inflight="leave")` calls `runner.detach(ctx)` per in-flight attempt, after recording `attempt_detached`. No task/assignment state change, no `fail`, no kill.
- `tests/test_orch_review_fixes.py`: new regression test.

## Semantics kept
Lease and recovery policy is unchanged: a detached attempt's lease is not renewed; after expiry the next orchestrator's recovery requeues it (assignment `abandoned`, event `lease_expired`). A result file left by a detached worker is never trusted for completion.

## Regression test `test_leave_detaches_cleanly_and_recovery_follows_lease_policy`
1. Start a real worker (sleep 0.8s, lease 2s), `close(inflight="leave")`.
2. Parent log handles released; spec/stdout/stderr remain.
3. Worker finishes by itself: `result.json` == `{"ok": true, "result": {"i": 7}}`, heartbeat and spec intact.
4. DB state unchanged: task `running`, same `attempt_id`, attempts unchanged, assignment same id and `active`; no `attempt_interrupted`/`completed`/`failed`/`verified` events, no verification rows.
5. Successor orchestrator ticks: task still `running` (not completed on trust), artifacts not deleted.
6. After lease expiry: task `queued`, attempts still 1, old assignment `abandoned`, `lease_expired` event; retry runs as attempt 2 and completes; invariants clean.
Confirmed it fails with the orchestrator's detach call removed (the descriptor-release assertion).

## Results
Targeted (TestShutdownPolicy + test_orch_cli): OK, see TEST_RESULTS_P2_leave.txt.
Full suite: 269 tests, OK, see TEST_RESULTS_P2_full.txt.

## Modified files
orchestrator/workers.py, orchestrator/orchestrator.py, tests/test_orch_review_fixes.py (+ this report and the two result files). No P1, P3, dependency or deployment changes.
