# P2 Stage 3: deployable and observable

Tests: 367 before, 389 after (22 new in tests/test_deploy.py), all OK. P1/taskcore untouched.
Run: `python3 -m unittest discover tests` (or `sh ci.sh`). Takes ~2 min on this machine because of subprocess/restart tests.

New: orchestrator/submit.py, orchestrator/status.py, deploy/{supervisor.sh, install.sh, orchestrator.service, orchestrator.config.sample.json}, ci.sh, .github/workflows/ci.yml, DEPLOY.md.
Changed: orchestrator/service.py now writes status.json (heartbeat, last error), survives a failing loop pass (records it, exits non-zero after 20 in a row so the supervisor restarts it).

Verified for real here: install.sh in shell mode (installs, starts, heartbeat-verifies, stop.sh), submit through the installed copy, supervisor restart after kill -9 of the real service followed by a completed task, SIGTERM and SIGKILL escalation, env-file loading, systemd-analyze verify on the rendered unit (caught a misplaced StartLimitIntervalSec, fixed).

Least sure about: the systemd path. The unit parses cleanly, but install.sh's systemd mode (systemctl enable/restart, user vs system unit, linger) was never executed, since this sandbox has no running systemd. Also the GitHub workflow has never run on GitHub; only its content is checked.

## Addendum: live Gemini
Default model is now gemini-3.1-flash-lite (config `gemini_model` or env GEMINI_MODEL override). Key now sent via x-goog-api-key header, not the URL. One live end-to-end run with the real service: see the report message. No key in this archive.

## Stage 4 addendum
See GITHUB_SETUP.md. New: orchestrator/github_runner.py, .github/workflows/issues.yml, tests/test_github_runner.py (31), service max_run_seconds + acceptance_name task key. Counts: 389 -> 424 (final).
