# P2 threat model (pinned at 9629f05)

What this branch's fixes are defending against, and what they are not. Written
before the fix commits; every claim below is read from the code at 9629f05, and
the ones marked *inferred* were not proven by a test.

## Who can create or edit a task spec

A task spec is `orchestrator.models.TaskSpec`: payload, requires, acceptance,
deadlines, retries. `acceptance` is stored verbatim and is the part that decides
how a result gets verified. Four callers submit:

| Caller | Path | Can it set `acceptance`? |
| --- | --- | --- |
| `Orchestrator.submit()` | library, any process holding the sqlite db | yes, any dict |
| `orch submit` | operator shell (`cli.cmd_submit`) | yes, `--acceptance` JSON |
| `Service.ingest()` | JSON files dropped in the service inbox dir | partly: the file may pick a *registered callable* by name (`acceptance_name`), never argv |
| `Pipeline` / `submit.py` | internal sub-tasks | fixed internal acceptance |

So the trust boundary is "who can run code as, or write files for, the
orchestrator's user", not "who can open a GitHub issue". The issue-text path
(`github_runner`) never sets `verifier: command`, so the pre-fix hole was
reachable through the library and the CLI, not through issue text.

## Who supplies `acceptance.command`

Any spec author. At 9629f05 `VerificationEngine.verifier_for()` built a
`CommandVerifier` straight from `spec.acceptance` (`argv`, `timeout`, `cwd`), so
the spec named the program that verified it.

## What a worker runs as

- Same OS user as the orchestrator. `ProcessRunner` uses `subprocess.Popen` with
  `start_new_session=True` and no privilege drop; there is no sandbox, cgroup,
  namespace or seccomp.
- Therefore a worker can read every file that user can read, use the network
  freely, and signal or inspect the orchestrator process (`kill`, `/proc`).
- What it is *not* given: the database path, the attempt id, the fence, the
  lease. It gets a spec file, a result file, a heartbeat file and its workdir.
- Environment at 9629f05: `PATH LANG LC_ALL TZ TMPDIR HOME PYTHONPATH
  PYTHONHASHSEED` from the orchestrator's own environment. `HOME` pointed at the
  operator's real home.
- *Inferred, not tested:* a worker that scans `/proc` or the filesystem can find
  the db and the orchestrator's environment. This branch narrows what a worker
  is handed; it does not isolate the uid.

## What the verification command ran as (before this branch)

The verifier was the orchestrator itself: same process, same uid, spec-chosen
argv, spec-chosen `cwd`, `dict(os.environ)` (every secret the orchestrator
holds), and it ran inline inside the tick, so it could also stall every other
attempt's lease renewal.

## Residual risk after this branch

1. Same-uid execution: worker and orchestrator are not isolated from each other.
2. No network restriction for workers or for registered verifiers.
3. A worker can still discover the db path by scanning; it is not handed it.
4. The operator-registered command verifier is trusted code: once registered it
   runs with the orchestrator's uid (though now with an allowlisted environment
   and the workdir as cwd).

## What each fix is tested against

- E-06: a spec-declared command does not run at all unless the operator opted in;
  when it does run it cannot read the orchestrator's secrets from the
  environment, and its cwd is the attempt workdir.
- N-07: a worker's HOME is its own workdir; a file planted in the real home is
  not reachable through `~`.
- N-10: a slow verifier no longer starves other attempts' leases.
- Verification: an unreadable reviewer verdict no longer publishes an answer or
  closes the issue.
- Malformed 200: a provider reply the client cannot read walks to the next
  provider instead of ending the chain.
- Alerting: a run where every processed issue failed exits non-zero.
