# P2 Stage 2: long-running service

Run: `python3 -m orchestrator.service config.json` (stdlib only; P1 untouched).
Tests: `python3 -m unittest discover tests` -> 367 (346 before + 21 new), all OK, 3 repeat runs of the new file clean.

## What it does
- Config file (strict validation, unknown keys rejected). Docs at top of orchestrator/service.py.
- Queue = inbox/ directory of JSON task files. A file moves to inbox/accepted only after the task is durably submitted (idempotent by id), invalid files go to inbox/rejected with a .reason file.
- Dispatches to N ModelWorker instances through the existing Orchestrator, retry taxonomy and verification. Optional `expected_answer` in a task adds a recomputing verifier.
- results/<id>.json: status completed (verified) or failed (failure_kind, error). Failures never appear as completed.
- Model: "auto" = Gemini only when GEMINI_API_KEY is set, else mock. Runs end to end with no key.
- Controls: workers (bounded concurrency), attempt_timeout, max_queue (backpressure leaves files on disk), max_tasks_per_run (run exits `task_cap_reached`).
- SIGTERM/SIGINT: stop intake, wait shutdown_grace for in-flight work, then close; leftovers are re-queued by TaskCore (not failed while attempts remain).
- Restart: same DB, orchestrator recovery resumes. After kill -9 the dead owner's ownership lease must expire; the service waits for it (bounded by ownership_ttl, default max(30, 3*lease) seconds) instead of crashing. Test found this bug; fixed.

## Tests (tests/test_service.py, 21)
Config (4), end to end with no key (3), failure honesty incl. verification failure, permanent, retry bounded, retry then success, malformed (6), resource controls: cap, backpressure, eventual completion, concurrency max==2, timeout (5), real-subprocess kill -9 crash-restart, SIGTERM with in-flight finish, SIGTERM short grace re-queue (3).

## Least sure about
Crash recovery latency and timing-based tests. After kill -9 a restart idles up to the ownership TTL (30s default) before resuming; tests shrink it to 2-3s, so default-TTL behaviour is untested. The crash/SIGTERM tests are subprocess + wall-clock based and passed every run here, but could flake on a slow machine. Also: ThreadRunner cannot kill a hung model call; a timed-out thread lingers until it returns (its late result is fenced out). Not tested live against Gemini; no supervisor (systemd etc.) is included, so "runs on its own" still needs something to restart it.
