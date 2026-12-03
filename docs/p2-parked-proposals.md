# Parked fixes: written proposals, not in this branch

Four defects were found, fixed and tested, then parked on 2026-12-03 because the
branch is scoped to E-06 and the verification gate. Each has a failing-first test
that passes on the parked code; the test files are held outside the branch and
can be added with the fix on approval.

## 1. N-07: a worker inherits the operator's HOME

Defect: `DEFAULT_ENV_ALLOW` in `orchestrator/workers.py` passed `HOME` through, so
every worker could read the operator's `~/.ssh`, `~/.gitconfig`, `~/.config/gh` and
anything else in the real home.

Test: `tests/test_p2_audit_n07.py` (2 tests). Both fail on 9629f05. One plants a
file in the real HOME and shows the worker reads it through `~`.

Why it matters: a worker runs as the same user as the orchestrator. Handing it the
operator's home turns any task payload that can influence a worker into read access
to the operator's credentials.

Fix: drop `HOME` from the allowlist and give the worker its own workdir as `HOME`,
so tools that need one still work. About 16 lines in `workers.py`.

## 2. N-10: a slow verifier starves other attempts' leases

Defect: verification runs inside the tick, so while a command verifier runs, `_poll`
cannot renew any other attempt's lease. With `lease_seconds=30` and a 30s verifier,
the next recovery pass abandons attempts whose worker never stopped, and a late
renewal is refused because the lease already lapsed.

Test: `tests/test_p2_audit_n10.py` (1 test). Fails on 9629f05 with the other
attempt `queued` instead of `running`.

Why it matters: a slow but correct verifier silently destroys other in-flight work.

Fix (the smaller option, approved over the prescribed refactor): the lease keeper
that already holds the verifying attempt's lease renews every other live attempt
while the block runs. About 36 lines in `orchestrator.py`. Moving verification out
of the tick is the larger alternative and is not done.

## 3. Malformed HTTP 200 ends the whole provider chain

Defect: `_walkable()` said "bad output never walks", so a provider answering 200
with an error body, an empty completion or a non-JSON page stopped the chain and
every other provider went unused.

Test: `tests/test_p2_audit_malformed.py` (2 tests). Both error on 9629f05.

Why it matters: one broken provider (a gateway returning an HTML error page) takes
down the fallback that exists to survive exactly that.

Fix: `MalformedModelOutput` walks. Auth and bad request still do not. About 9 lines
in `modelclient.py`, plus the old `test_stage7` test that asserted "does not walk"
becomes "walks to the next provider".

## 4. A run where every issue failed is green

Defect: the runner returns 0 whenever publishing did not error, so a total outage
(no model reachable, every provider rejecting the key) showed as a green workflow
and nobody was alerted.

Test: `tests/test_p2_audit_alerting.py` (3 tests, 2 failing on 9629f05).

Why it matters: silence is indistinguishable from success. The only signal a
scheduled outage produces is the workflow colour.

Fix: a run that processed issues and answered none exits 1 and logs
`all N issue(s) processed this run failed`. Partial success stays green. About 11
lines in `github_runner.py`, plus five existing assertions that expected 0 on a
total failure. Not covered by this fix: `Retry-After` is not honoured anywhere in
the runner.
