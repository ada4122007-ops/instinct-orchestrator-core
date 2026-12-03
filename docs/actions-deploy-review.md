# A second opinion on the scheduled deployment

The owner asked for technical decisions to be made here, with an outside model available as a
reviewer. On 2026-12-03 the scheduled deployment (`.github/workflows/orchestrator-scheduled.yml`
plus `orchestrator/actions_run.py`) was sent to Gemini (`gemini-3.1-flash-lite`, free tier, one
call) with the workflow, the helper module and four questions. The reply, unedited:

```
This is a clever architecture, but relying on `git` as a transactional database has severe failure modes.

### 1. Real, Unhandled Failure Modes
*   **Race Condition/Lost State:** You are using `git push --force` to update the state branch. If two workflows run—e.g., a scheduled run triggers while a `push` trigger is still finishing its "Save state" step—the latter will force-push and silently overwrite the former’s state. You lose the work performed by the first run.
*   **Repo Bloat/GC:** Storing SQLite and results in a git branch will cause the repo size to explode. GitHub's `git gc` or hard-repo limits (usually 10GB for storage, but effectively lower for efficient clones) will eventually trigger performance degradation or hard failures.
*   **SQLite Corruption:** If a workflow is killed (timeout, runner preemption, or `cancel-in-progress` quirks), you risk a malformed SQLite file in the state branch. Git will treat it as a binary blob and version it, effectively "committing" a corrupted database to your state history.

### 2. State Strategy: Git vs. Artifacts
**Force-pushing state to a branch is an anti-pattern.** It bypasses the safety checks of source control.
*   **Artifacts:** Are better for auditability but lack the "persistence" needed for a long-running queue.
*   **The Better Path:** Use **GitHub Actions Cache**. It is designed for this. You can cache the `data/` folder keying off a static name or the commit hash. It is faster, doesn't bloat the repo history, and handles concurrency better than forced git pushes.

### 3. Cron Unreliability
GitHub Actions `schedule` is not a real cron; it is "best effort." During high load, it can be delayed by hours.
*   **Mitigation:** If your service requires timely execution, add a "heartbeat" check in your `report` step. If the time since the last successful state commit > 2 hours, use `gh` CLI to trigger a `workflow_dispatch` event to force an immediate catch-up run.

### 4. Verdict: **Modify before shipping**

**Specific Change:** **Abandon `git push` for state.** 
Implement a simple wrapper using `actions/cache`. If you insist on persistent storage, use **GitHub Releases** (uploading a `.tar.gz` to a "state" release tag) or move to a free-tier managed DB (e.g., Turso or Supabase) which provides an HTTP API and zero-cost persistence without the "database in a git branch" fragility. 

If you stick with git, you **must** implement a file-based lock system in a separate `locks/` branch to prevent concurrent force-pushes.
```

## What was taken from it

- **A killed run could commit a corrupt database.** Real: the state branch is the only copy, and
  a runner that dies mid-write can leave a journal a later process cannot open. Added
  `orchestrator.actions_run checkpoint`: it folds the write-ahead log in and runs
  `PRAGMA quick_check` before the save step, and the save step is gated on it. A corrupt
  database now fails the run and the previous snapshot stays in place, instead of being
  replaced by a broken one. Covered by `tests/test_p6_actions_run.py::TestCheckpoint`.

## What was not taken, and why

- **Use Actions cache instead of a branch.** Cache is evicted after 7 days without access and
  capped per repository, and an eviction would silently lose the queue. The branch is durable,
  readable, and 180 KB. Cache is the less safe of the two for the only copy of state.
- **Repo bloat from a state branch.** The save step writes one tree and force-pushes a single
  commit, so the branch never grows: each run replaces the previous commit instead of adding to
  it. The unreachable objects are small and GitHub garbage-collects them.
- **A lock branch against concurrent force-pushes.** The workflow's `concurrency` group already
  prevents two drains from existing at the same time, across schedule, push and manual events.
  A second lock would be a second thing to get wrong.
- **A managed database (Turso, Supabase).** Both need an account and a token, and the
  requirement was no new accounts and no cost.
- **A catch-up dispatch when the last state commit is old.** Worth knowing that GitHub's
  `schedule` is best-effort and can be delayed. The mitigation here is structural rather than a
  self-trigger: the queue push trigger is the primary path (adding work runs it immediately),
  the hourly schedule is the safety net, and every run drains everything waiting, so a delayed
  fire loses time and nothing else.
