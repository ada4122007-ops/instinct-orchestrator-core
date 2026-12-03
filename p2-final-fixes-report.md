# P2 final-hardening fixes: single-orchestrator ownership (E1) and missing-dependency validation (E2)

Both findings from the audit were real and unimplemented in the submitted code.
This change implements both, with regression tests that fail against the
pre-fix code. P1 (taskcore) is untouched. No P3, deployment, integrations or
external actions.

## Proof the gaps existed (original code, /tmp/p2orig)

Run against the originally submitted tree:

    E2 original: submit(depends_on=['t_ghost']) accepted task: t_84fe73e4d8fd4a9f
    E2 original: eligibility of parked task: blocked_dependency
    E1 original: second instance cancel() returned: True
    E1 original: o2.start() with recovery succeeded (no guard): True

The new test module `tests/test_p2_ownership_and_deps.py` does not pass against
the original code (the symbols `OwnershipError` / `MissingDependency` do not
exist there; the behaviors it pins down did not exist).

## Fix 1 (E1): single-orchestrator ownership guard

Design: a single-row ownership lease in the same database file
(`orch_owner(id=1, instance_id, token, acquired_at, heartbeat_at, expires_at)`).
Acquisition is a `BEGIN IMMEDIATE` check-and-set, so two instances racing on
the same file cannot both win. The lease is acquired by the first mutating
operation or `start()`/`tick()`, renewed on every mutating entry point, and
released on `close()`. A crashed owner's lease expires (wall-clock TTL,
default `max(30s, 3 * lease_seconds)`, configurable via `ownership_ttl`), so a
successor can take over without operator action. Lease timestamps are wall
time on purpose: ownership is real cross-process liveness, and a fake/replay
task clock must not make a live owner look dead or a dead owner look alive.

Every mutating entry point goes through `Orchestrator._ensure_owner()`:
`submit`, `cancel`, `register_worker`, `unregister_worker`, `worker_heartbeat`,
`tick` (hence `run`/`run_until_idle`) and `start(recover=True)`. A second
instance whose instance_id does not hold a live lease gets `OwnershipError`
naming the current holder. `start(recover=False)` stays a diagnostic open:
reads (`status`, `explain`, `history`, `report`, `check_invariants`) work
without ownership; mutations do not. `recover=False` is no longer confusable
with ownership.

Changed files and key excerpts:

- `orchestrator/store.py`
  - `SCHEMA`: new single-row table `orch_owner` (CHECK id = 1).
  - `OwnershipConflict(StoreError)` carrying holder and expires_at.
  - `owner_acquire(instance_id, token, ttl)`: one transaction; raises
    `OwnershipConflict` when a different instance holds a live lease;
    otherwise upserts the row and writes an `ownership_acquired` audit event
    in the same commit (recording the previous holder when it expired).
  - `owner_heartbeat(...)`: renews only our own token; returns False when the
    row is no longer ours (fenced out).
  - `owner_release(...)`: deletes only when instance_id AND token match, so a
    fenced-out former owner cannot release a successor's lease; writes
    `ownership_released`.

- `orchestrator/orchestrator.py`
  - `OwnershipError(OrchestratorError)` with `.holder` / `.expires_at`.
  - `Orchestrator(ownership_ttl=None)`; `_ensure_owner()` (renew, else
    acquire, else raise); `owns()` diagnostic.
  - `start()` acquires before writing meta/events or recovering; a refused
    start leaves `_started` False so a later read-only open still works.
  - `close()` releases the lease first (best-effort, token-checked).
  - Module docstring documents the ownership rule.

- `orchestrator/cli.py`
  - `cancel` while another orchestrator owns the database prints
    `{"cancelled": false, "error": ...}` and exits 2 instead of mutating.
    `main()` maps `OwnershipError` from any command to exit 2.

Tests (`tests/test_p2_ownership_and_deps.py::TestOwnershipGuard`):

- `test_second_orchestrator_cannot_start_with_recovery` — `o2.start()` raises
  OwnershipError naming o1; o1 is still the sole owner.
- `test_readonly_open_cannot_mutate` — read-only o2 reads status/explain, but
  cancel / submit / register_worker / unregister_worker / worker_heartbeat /
  tick all raise OwnershipError; the owner's running task, worker and
  invariants are untouched.
- `test_mutations_acquire_ownership_lazily_but_only_when_free` — first
  mutation acquires when free; a second instance's mutations are refused.
- `test_close_releases_ownership_for_immediate_takeover`.
- `test_expired_lease_allows_takeover_and_fences_out_the_old_owner` — after a
  simulated crash (no close, wall time past the TTL), a successor starts; the
  fenced-out former owner can no longer submit, tick, cancel, or release the
  new owner's lease.
- `test_ownership_transitions_are_audited` — acquired/released events; a
  refused takeover writes nothing.

Existing tests updated to the new, guarded behavior (the old assertions encoded
the absence of a guard):

- `tests/test_final_audit.py::TestCrossProcessCancel` —
  `test_cli_cancel_is_refused_while_another_orchestrator_owns_the_db` (CLI
  exits 2, owner state untouched; the owner's own cancel still works) and
  `test_second_operator_cannot_acquire_ownership_or_mutate` (replaces the
  criticized `o2.start(recover=False); o2.cancel(...)` test, which had
  demonstrated exactly the missing guard).
- `tests/test_orch_review_fixes.py::TestReadOnlyOpen` — probe tick is refused
  while the owner lives, and becomes the operator of record after the owner
  releases the database.
- `tests/test_orch_lifecycle.py::TestStalenessAndDuplicates` —
  `test_stale_attempt_cannot_complete` now plays the successor's TaskCore
  side with a raw TaskCore probe (P1 fencing assertions unchanged, including
  the `stale_execution` detection); `test_duplicate_dispatch_is_prevented`
  asserts the guard while the owner lives, then verifies a successor after a
  clean handoff still never double-dispatches (attempts == 1).
- `tests/test_orch_invariants.py::TestBackupOfCombinedState` — a restore
  revives the ownership lease as of backup time; the test now also pins that
  a restored database refuses takeover until that lease expires.

## Fix 2 (E2): missing-dependency validation before enqueue

`Orchestrator._check_dependencies(spec)` runs inside submit's lock, BEFORE
`TaskCore.enqueue` and before ownership acquisition:

    known = {m["task_id"] for m in self.store.all_tasks()}
    known.add(spec.task_id or "<new>")   # self-dep falls through to cycle check
    missing = [d for d in spec.depends_on if d not in known]
    if missing:
        raise models.MissingDependency(missing)
    self._check_acyclic(spec)

- A nonexistent dependency is rejected immediately with
  `models.MissingDependency` (a `SpecError`); `.missing` lists every absent
  id, sorted, so multiple missing dependencies are reported in one error.
- Valid dependencies (existing, running, or completed tasks) remain accepted.
- Rejection is atomic: validation is a pure read that precedes every write,
  so a rejected submission creates no task row, no assignment, no lease, no
  orchestration metadata, no audit record, and does not even acquire the
  ownership lease. A later valid submit with the same task_id/idem_key is a
  fresh create, not a replay.
- Cycle detection is intact: self-dependencies still raise `DependencyCycle`,
  and multi-node cycles are still caught by the walk when the stored graph
  itself contains one (reachable now only at the store layer, since forward
  references are rejected as missing).

"Exists" means the orchestrator has metadata for the task (`orch_tasks`),
i.e. the dependency is a task this orchestration manages.

Changed files: `orchestrator/models.py` (new `MissingDependency`),
`orchestrator/orchestrator.py` (`_check_dependencies`, submit ordering).

Tests (`tests/test_p2_ownership_and_deps.py::TestMissingDependencies`):
`test_nonexistent_dependency_is_rejected_immediately`,
`test_multiple_missing_dependencies_are_all_reported`,
`test_only_the_missing_ones_are_reported`,
`test_valid_dependencies_remain_accepted` (incl. dependency on a completed
task), `test_rejection_is_atomic`, `test_self_dependency_is_still_a_cycle`,
`test_multi_node_cycle_detection_remains_intact`.

Existing scheduler tests updated where they encoded the old accept-and-park
behavior: `test_missing_dependency` now asserts rejection at submit and
exercises the scheduler's 'missing' branch via a store-level row (it stays as
defense-in-depth); `test_cycle_rejected_at_submit` uses a self-dependency plus
a store-level two-node cycle; `test_blocked_head_does_not_stall_the_queue`
builds its blocked head from a real dependency with no capable worker.

## Test results (after the fixes)

- Full P2 suite: 296 tests, OK (34s) — see TEST_RESULTS_P2_full.txt.
- Full P1 suite: 82 tests, OK (13s), unchanged code — see TEST_RESULTS_P1_full.txt.
- `check_invariants()` is asserted clean throughout the new and updated tests.

## Honest limits

- Ownership is a lease, not a lock held for the whole tick: the check/renewal
  happens at each mutating entry point, so an owner that stalls mid-tick past
  its TTL can lose ownership to a successor before its next mutation. That
  mutation is then refused, and TaskCore's attempt/fence checks remain the
  final guard for task state itself. Closing that window fully would require
  holding the SQLite write lock across an entire tick, a much larger change.
- A cleanly closed owner whose release post-dates a backup (restore rolls the
  file back) reappears as owner until the lease's wall-clock expiry; takeovers
  after a restore wait out that TTL (default max(30s, 3*lease_seconds)).
- The CLI's cancel while another orchestrator is running now exits 2. An
  operator cancel against a live run must go to the owning orchestrator.
- The scheduler's `dependency_state` 'missing' branch is kept as
  defense-in-depth for store-level inconsistencies but is no longer reachable
  through submit.
