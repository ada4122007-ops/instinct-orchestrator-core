# Deploying the orchestrator on a plain Linux box

Needs: Linux, POSIX `sh`, Python 3.8+ (stdlib only). No internet is needed to run it
(the mock model works offline; Gemini needs outbound HTTPS and a key).

## 1. Install
    tar xzf p2-orchestrator-*.tar.gz -C ~/src/orch && cd ~/src/orch
    python3 -m unittest discover tests        # optional, ~1 min on a slow box
    sh deploy/install.sh --prefix ~/orchestrator

`--mode auto` (default) uses systemd if the machine runs it (root: system unit; other
users: user unit), otherwise the shell supervisor. Force with `--mode systemd|shell`.
The script copies the code to PREFIX/app, writes PREFIX/config.json and
PREFIX/orchestrator.env (kept if they already exist), starts the service and waits up to
30 s for a heartbeat. It prints `VERIFIED: service is alive` or exits non-zero.
User-level systemd units stop at logout unless you run `loginctl enable-linger $USER`.

## 2. Use it
    cd PREFIX/app
    python3 -m orchestrator.submit "What is 2+2?" --config PREFIX/config.json
    python3 -m orchestrator.status --config PREFIX/config.json          # human view
    python3 -m orchestrator.status --config PREFIX/config.json --json   # machine view
    python3 -m orchestrator.status --config PREFIX/config.json --check  # exit 0 only if alive
Results appear in PREFIX/data/results/<id>.json. `submit` options: `--id`, `--max-attempts`,
`--expected-answer` (the task fails unless the model's answer equals it).
Validation errors print `error: ...` and exit 2; nothing is written.

## 3. Config fields (PREFIX/config.json)
| field | default | meaning |
|---|---|---|
| base_dir | "." | holds db/, inbox/, results/, work/, status.json. Use an absolute path |
| model | auto | auto = Gemini only if GEMINI_API_KEY is set, else mock; or mock / gemini |
| workers | 2 | concurrent model workers |
| max_queue | 50 | queued+running above this: files wait in inbox/ (backpressure) |
| max_tasks_per_run | 1000 | hard cap per process run; the run drains then exits (supervisor restarts it) |
| attempt_timeout | 60 | seconds per attempt |
| max_attempts | 3 | attempts per task unless the task sets its own |
| lease_seconds | 30 | task lease; ownership TTL defaults to max(30, 3x this) |
| ownership_ttl | auto | seconds a dead owner blocks a restart |
| shutdown_grace | 10 | seconds SIGTERM waits for in-flight work before re-queueing it |
| exit_when_idle | false | exit when nothing is left (batch use; leave false for a daemon) |
| poll_interval | 0.05 | loop sleep |
| gemini_model | gemini-3.1-flash-lite | Gemini model name; env GEMINI_MODEL also works |
| mock_reply, mock_delay | none, 0 | mock model reply text and delay (testing) |
An `extra_workers` entry may also name `"secrets": {"ENV_NAME": "/abs/path"}`. The file is
read when a task is dispatched, handed to that worker process in its environment only (never
in the spec, a log or a result), and the value is added to the redaction set. A missing or
relative path fails at startup, not on the first task.

Unknown keys are rejected at startup. API key: put `GEMINI_API_KEY=...` in
PREFIX/orchestrator.env (mode 600), then restart. Never put it in config.json.

## 4. Confirm it is running
`status --check` prints `OK pid N`. The heartbeat in status.json must be under 15 s old.
Shell mode: `cat PREFIX/supervisor.pid`, `tail PREFIX/data/service.log`.
systemd: `systemctl [--user] status orchestrator`, `journalctl [--user] -u orchestrator -n 50`.

## 5. Stop
    sh PREFIX/stop.sh
Sends SIGTERM: intake stops, in-flight work gets `shutdown_grace` seconds, leftovers are
re-queued (not failed), then it exits. The supervisor escalates to SIGKILL after 30 s.
Nothing is lost either way: state is in SQLite and a restart resumes.

## 6. Slow machine, killed process
- The supervisor/systemd restarts a dead service after 2 s (shell supervisor backs off up to 60 s while it crashes quickly).
- After `kill -9` or power loss the old owner's lease must expire first, so the restart idles up
  to the ownership TTL (30 s by default) before resuming. That is expected, not a hang.
- Raise `attempt_timeout` on a slow machine, or tasks fail as `timeout`.

## 7. Reading a failure
1. `status` shows failure kinds and the last failed task. Details: `results/<id>.json`
   (`failure_kind`, `error`).
2. Kinds: `permanent` (e.g. no/invalid API key: fix the environment, resubmit with a new id),
   `timeout` (raise attempt_timeout), `malformed_output` (model ignored the JSON contract),
   `verification_failed` (answer rejected by the verifier; never reported as completed),
   `retryable` (API 429/5xx, retries exhausted).
3. Service-level errors appear as `last error` in status and in service.log. If the loop errors
   20 times in a row the process exits non-zero and the supervisor restarts it.
4. `inbox/rejected/` holds malformed task files with a `.reason` file.
5. A task id already used is not run again; resubmit with a new `--id`.

## 8. Live Gemini run (verified once, 2026-12-01)
    echo 'GEMINI_API_KEY=<your key>' >> PREFIX/orchestrator.env     # file is mode 600
    # config: "model": "auto" (or "gemini"); optional "gemini_model": "gemini-3.1-flash-lite"
    sh PREFIX/stop.sh; sh deploy/install.sh --prefix PREFIX         # restart picks up the env file
    python3 -m orchestrator.status --config PREFIX/config.json      # shows model: gemini
The key is sent in the `x-goog-api-key` header, never in the URL. Free-tier model availability
changes; if a model returns 404 set `gemini_model` to one that works.

## 9. A deployment that stays up, at zero cost

`deploy/install.sh` gives you a supervised service on whatever machine you run it on. What
that machine is decides whether the deployment is permanent:

| where | cost | what it really is | what it needs |
|---|---|---|---|
| a machine that is always on (a home box, a spare PC, a phone-hosted Linux) | $0 | a real daemon, restarts on crash, resumes from SQLite | that machine stays on |
| the Codespace already in use | $0 inside the monthly free hours | a daemon while the Codespace is awake; it sleeps when idle | nothing new |
| GitHub Actions on a schedule, `exit_when_idle: true` | $0 inside the private-repo minutes | a queue drainer that runs for a few minutes per schedule, not a daemon | nothing beyond the repository: state is carried on the `orchestrator-state` branch. Built and running, see section 10 |
| a free-tier VM (Oracle Always Free, GCP e2-micro) | $0 | a real daemon | a new account and card verification, which is the owner's decision |

This sandbox is none of those: it restarts, and anything started here stops with it. A
service started here proves the deployment works, not that it is permanent.

## 10. The scheduled deployment that is actually running

`.github/workflows/orchestrator-scheduled.yml` is the service, deployed. Every hour at
minute 47 (and on manual dispatch) it does one drain: restore state, seed the queue, run
the service with `exit_when_idle`, report, save state, keep the artifacts.

### How it is put together

| piece | where it lives | why |
|---|---|---|
| the run | `orchestrator-scheduled.yml`, cron `47 * * * *` | a scheduled run is billed per minute; a drain that answers the queue and exits costs one |
| state | branch `orchestrator-state`: `data/db/state.db`, `data/results/`, `data/status.json`, `data/inbox/` | durable, diffable, and free. An artifact or cache can expire (14 and 7 days) and would silently lose the queue |
| the queue | `queue/*.json` on `main` | work is declared in the repository, so a task is reviewable before it runs |
| one commit of history | the save step writes a tree and force-pushes a single commit per run | the state is a snapshot, not a history; otherwise the branch grows by a commit every hour forever |
| no overlap | `concurrency: group: orchestrator-service, cancel-in-progress: false` | a second run waits; two drains never own the database at once |
| no duplicates | submission is idempotent by task id, and a queue file already in `inbox/accepted/` is not seeded again | a re-run, a retry or a replayed file cannot answer the same task twice |
| secrets | `GEMINI_API_KEY` (and `GROQ_API_KEY` / `OPENROUTER_API_KEY`) from GitHub Secrets | no key in the repository. The run also greps its own log for each key value and fails if one appears |
| what the run leaves behind | run summary (health + results table), artifact `orchestrator-run-<id>` with `results/` and `service.log` (14 days) | evidence for every run without keeping a log forever |

`orchestrator/actions_run.py` holds the two pieces that are not the service itself:
`prepare` writes the run config and seeds the queue; `report` reads the state the run left
behind and exits non-zero on the things that mean the run was broken (no heartbeat, a
refused queue file, a completed task with no result, a task that failed in this run). A
failure from an earlier run does not fail a later one: `--since` takes the epoch the run
started.

### Adding work

Add `queue/<name>.json` on `main` and push. The next scheduled run picks it up:

```json
{"id": "queue-my-task", "prompt": "...", "expected_answer": "...", "max_attempts": 2}
```

The `id` is the idempotency key. To run the same prompt again, use a new id. To retire a
task, delete its file: the result stays in the state branch.

`queue/17-times-3.json` is the smoke task. It is what proved the path end to end on
2026-12-03 (answered by `gemini-3.1-flash-lite`, verified against `expected_answer`, one
attempt), and it is left in place on purpose: later runs skip it as already submitted, and
it keeps the pipeline exercised when the state branch is ever recreated.

### Cost

Checked against docs.github.com on 2026-12-03. A private repository on the free plan gets
$12 of Actions compute a month, and a Linux runner is $0.006 a minute, so about 2,000
minutes; each run is billed at a minimum of one minute.

| workflow | runs a month | minutes | cost |
|---|---|---|---|
| `orchestrator-scheduled` (hourly) | 720 | 720 | $4.32 |
| `answer-issues` (hourly safety net) | 720 | 720 | $4.32 |
| `tests` (on push) | ~50 | ~125 | $0.75 |
| total | | ~1,565 | **~$9.39** |

Under the $12, with about 400 minutes spare. A longer cadence is the lever: every 2 hours
(`0 */2 * * *`) halves the first row, every 6 hours (`0 */6 * * *`) cuts it to a sixth. The
`tests` workflow ignores pushes to `orchestrator-state`, so saving state never triggers CI.

### Runbook: when a run is red

1. Open the run page. The step summary already says what happened; the artifact
   `orchestrator-run-<id>` has `service.log` and every result file.
2. **`the service exited non-zero`**: read the log tail. Missing key means the secret is
   gone from Settings > Secrets. A `ConfigError: unknown config keys` means
   `orchestrator/actions_run.py` and the service config drifted apart. `OwnershipError`
   means two runs owned the database: check that the concurrency group is intact.
3. **`the run report found a problem`**: the summary names it.
   - *no heartbeat*: the service never started; see the step above.
   - *queued task file(s) were refused*: fix the JSON in `queue/`, and delete the file from
     `data/inbox/rejected/` on the state branch (or push the fix under a new id).
   - *completed task with no result file*: the state save probably failed; check the
     "Save state" step.
   - *task(s) failed in this run*: read that task's result in the artifact. A permanent
     failure will not fix itself; remove or fix its queue file.
4. **`Save state` failed**: the job needs `contents: write` and the `orchestrator-state`
   branch must not be protected. Until it succeeds, the next run starts from the previous
   state, so the same tasks run again (harmless, they are idempotent) but results are not
   kept.
5. **No run at all**: scheduled workflows only run from the default branch, GitHub drops
   schedules on a repository with no activity for 60 days, and a schedule can be delayed
   under load. Trigger `workflow_dispatch` to prove the path, then check the Actions tab
   is enabled.
6. **Turn it off**: Actions > orchestrator-scheduled > "Disable workflow". The state branch
   keeps the last state; nothing else needs cleaning up.

### A second opinion

The design was sent to Gemini (free tier, one call) before it was called done, and one finding
was acted on: a run killed mid-write could have committed a corrupt database to the state
branch, so the save step now verifies the database first (`checkpoint`) and keeps the previous
snapshot when it fails. The rest of the review was declined with reasons. Both are recorded in
`docs/actions-deploy-review.md`.

### What this deployment is not

The `schedule` trigger is best effort: GitHub delays scheduled runs under load and drops them on
a repository with no activity for 60 days. That is why the queue push is the primary path and
the schedule is the safety net: every run drains everything waiting, so a delayed fire costs
time, not work. There is no always-on daemon: a task waits for the next run (immediately on a
push, otherwise within the hour). For work that must start within seconds, `deploy/install.sh`
on a machine that stays on is the shape to use.

