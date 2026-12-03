# P1 Task Core: Final Hardening Report (review-driven patch)

Scope: patch of the existing P1 only. No rebuild, no new dependencies, no P2.

## 1. Defects identified (by inspection of the code) and what was done

| # | Defect | Fixed? | Change | Regression tests (tests/test_hardening.py) |
|---|---|---|---|---|
| A1 | One `sqlite3` connection per TaskCore with default `check_same_thread=True`: a shared TaskCore used from a second thread raised ProgrammingError. | Yes | `TaskCore.db` is now a property returning a per-thread connection (`threading.local`). A connection is only ever used by its creating thread. `check_same_thread=False` is set ONLY so `close()`/reaping can close it from another thread. | TestSharedCoreThreads.test_shared_core_many_threads..., test_each_thread_gets_own_connection... |
| A2 | Connection leak: `close()` closed one connection; abandoned cores/threads left connections open. | Yes | All connections tracked; `close()` closes all (idempotent, later use raises `Closed`); connections of dead threads are reaped on the next connection creation; context-manager support. | test_each_thread_..., test_dead_thread_connections_reaped, test_context_manager |
| A3 | `:memory:`/URI paths would silently give each thread a separate empty DB once connections are per-thread; fork reuse of an inherited connection. | Yes | Rejected in constructor; use after `fork` raises `TaskError`. | test_in_memory_and_bad_ctor_rejected, test_fork_use_refused |
| A4 | `COMMIT` failure was not rolled back. | Yes | `_Tx.__exit__` rolls back if COMMIT raises. | (covered indirectly; no dedicated injected-COMMIT-failure test) |
| B1 | `verify()` did `shutil.copyfile` of a live WAL database (can copy a torn/inconsistent main file without its WAL). | Yes | Opens source read-only, takes a SQLite online-backup snapshot into an in-memory DB, runs `integrity_check` and invariants on the snapshot. | test_verify_live_wal_db_no_files_created_or_touched, test_verify_sees_uncheckpointed_wal_data |
| B2 | Fixed temp name `<path>.verify-copy`: concurrent verifies collide, and verify deleted another operation's files. | Yes | No temp file in verify. `backup()` uses a unique `<dest>.tmp-<uuid>` and only removes its own name. | test_concurrent_verify_and_backup_during_writes, test_restore_does_not_touch_foreign_tmp_files |
| B3 | `backup()` had a check-then-write race on the destination and could produce a WAL-mode file with sidecars. | Yes | Writes tmp, verifies, fsyncs, publishes by hard-link (atomic, fails if dest exists; rename fallback with exists-check); output set to journal_mode=DELETE, single file. | test_backup_never_overwrites_and_cleans_tmp, test_backup_is_single_self_contained_file, test_backup_failed_verification_leaves_no_files_or_dest |
| B4 | `verify()` raised on non-DB/missing files instead of reporting; did not check schema presence. | Yes | Returns problem lists for missing file, garbage, wrong schema. | test_verify_nonexistent_and_garbage_and_wrong_schema |
| C1 | `restore()` deleted target WAL/SHM and then replaced with a plain copy: a failure mid-way could destroy a recoverable DB; fixed `.restoring` name; no post-restore check; no quiescence check. | Yes | New order: verify backup -> quiescence probe (exclusive lock + WAL checkpoint TRUNCATE) -> stage snapshot in target's dir under a unique name -> verify staging -> copy original main+sidecars to `<target>.pre-restore-<id>*` -> remove stale sidecars -> `os.replace` -> verify target -> on failure after replace, roll original back. `keep_previous=False` lets the caller drop the preserved copy; we never delete the original ourselves. New `RestoreError`. | test_happy_path..., test_fault_at_each_stage (8 injected stages), test_staging_copy_corruption_detected, test_active_writer_refuses, test_bad_backup_rejected_before_touching_target, test_corrupt_target_can_be_replaced_and_is_preserved, test_unique_staging_names |
| D | No input validation (bad max_attempts, non-JSON payload, NaN, empty ids, wrong types, bool-as-int, duplicate task_id raised raw IntegrityError, bad lease_seconds/clock). | Yes | `ValidationError(TaskError, ValueError)`; checks on every public method; JSON with `allow_nan=False`; max_attempts 1..1000; ids/worker non-empty str with length limits. Validation runs before any DB write. | TestValidation (3 tests) |
| E | Any caller holding task_id+attempt_id+fence could complete/fail/heartbeat; `worker` arg was only a log label. | Partly (by design) | If `worker` is passed it must equal the lease owner, else `StaleAttempt` (also through `LocalTransport`). attempt ids are now 128-bit. **TaskCore does NOT authenticate**: ids are bearer tokens and a caller can pass any `worker` string. Real worker identity binding belongs in the future Broker/API layer. A test pins this limitation. | TestWorkerOwnership (3 tests) |
| F | `check_invariants` missed: tasks deleted while the log exists, running rows without lease, idle rows holding a lease, attempts>max, fence!=attempts, backwards fence, events before enqueue. | Yes | Refactored into `check_connection(db)` (used by `TaskCore.check_invariants` and `verify`); added the checks above. | TestInvariantDetection (4 tests) |

Lease/attempt cleanup, stale-worker rejection, retry/recovery correctness: existing logic reviewed, found correct; regression tests added (TestLeaseCleanupRecovery, 3 tests).

## 2. Supported threading model (also documented at top of core.py / backup.py)
- One TaskCore may be shared across threads; each thread gets its own connection.
- Several TaskCore instances/processes on one file are supported (SQLite locking + BEGIN IMMEDIATE), local single-host filesystem only.
- Not fork-safe. Network filesystems and multi-host: unsupported, untested.

## 3. Restore guarantees stated precisely
- Replacement of the main DB file is a single `os.replace` (atomic on POSIX on one filesystem; staging is in the target's directory).
- The whole restore is NOT claimed atomic: sidecar handling and rollback are separate steps.
- Target must be quiescent. The probe is best effort: it detects an active writer/checkpoint blocker, but cannot see idle readers in other processes. Violating it is undefined behaviour.
- If restore fails before replacement the original is untouched (tests assert byte-equal row content and no litter). After replacement a failed post-verify triggers rollback to the preserved copy.
- Leftover `.pre-restore-*` files are intentional and must be removed by the operator.

## 4. Files
Changed: `taskcore/core.py`, `taskcore/backup.py`, `taskcore/transport.py` (optional `worker` kwarg), `taskcore/__init__.py` (exports `ValidationError`, `Closed`, `RestoreError`).
Added: `tests/test_hardening.py` (42 tests), this report.
Deliberately unchanged: `tests/test_core.py` (all 23 original tests, no assertion altered), state-machine/TRANSITIONS, schema, public method signatures (only added optional args).
Note: the old `test_no_external_deps` passes, but it only inspects the first module on each import line; I did not alter it. Actual imports added are all stdlib: math, os, re, threading.

## 5. Test results (Python 3.10, actually executed)
- Full suite: 65 run, 65 passed, 0 failed, 0 skipped (23 original + 42 new). Run 4 times consecutively with identical result (one earlier invocation was killed by my tool's time limit while I ran new tests against the OLD code; that was not a failure of the patched suite).
- Wall time about 11 s.
- Regression-vs-old-code: I ran only 4 of the new tests against the unpatched archive; they failed there (3 shown, one for a reason that may be a missing-name import error rather than the defect). I did NOT systematically prove every new test fails on old code.

Commands (from the project root):
```
python3 -W ignore -m unittest discover -s tests -v        # full suite
python3 -W ignore -m unittest tests.test_hardening        # new tests only
python3 -W ignore -m unittest tests.test_core             # original tests only
```

## 6. Honesty notes
- All failures are SIMULATED: fault-injection hooks (`taskcore.backup._fault`), monkeypatched staging corruption, and `os._exit` child processes. No real power-loss, disk-full, fsync-lie, or filesystem-fault testing was done.
- Not tested: network filesystems, multiple hosts, very large DBs, Windows, a dedicated injected COMMIT failure, reader-held-idle quiescence detection across processes.
- Exactly-once external execution is NOT guaranteed: the design gives at-least-once with fencing; a worker's side effects outside the DB can repeat after lease expiry.
- Not claimed: production readiness, multi-host safety, disaster-proof recovery.
- Known limits: verify snapshots into memory (RAM scales with DB size); `PRAGMA synchronous=FULL` is relied on, but durability depends on the OS/disk honoring fsync.
- Worker authentication is not provided (see E).
- Section D of your message was partially truncated in what reached me after "including"; I validated all public method inputs. If you listed a specific input I missed, it is not covered.

## 7. Confirmation
No GitHub upload, deployment, server/cloud provisioning, spending, credential/account/permission change, or P2 work occurred. Everything ran locally in a scratch directory.
