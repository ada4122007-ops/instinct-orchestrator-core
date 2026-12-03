# instinct-orchestrator

A task queue that runs work, checks the work, and refuses to call it done until something
independent accepted it. Python 3.8+, standard library only.

It has four layers, each usable on its own:

| layer | what it owns | where |
| --- | --- | --- |
| task core | durable state, leases, fences, attempts, recovery, quarantine | `taskcore/` |
| orchestrator | dispatch, retries by failure class, verification engine, scheduler | `orchestrator/` |
| service | inbox directory, config, heartbeats, redaction, effects gate, supervisor | `orchestrator/service.py`, `deploy/` |
| pipeline | planner -> steps -> reviewer, every role call verified | `orchestrator/pipeline.py` |

Workers are either in-process model workers (Gemini, or any OpenAI-compatible provider)
or out-of-process programs spoken to over a signed JSON spec (`orchestrator/workerlib.py`).
`examples/cli_worker.py` runs a CLI agent as a worker; `examples/mc_worker.py` dispatches a
step through a Mission Control fleet router.

## Quick start

    python3 -m unittest discover tests          # full suite (module-per-process on slow boxes)
    sh deploy/install.sh --prefix ~/orchestrator # install, start, verify heartbeat
    python3 -m orchestrator.submit "What is 2+2?" --config ~/orchestrator/config.json
    python3 -m orchestrator.status --config ~/orchestrator/config.json

Deployment, config fields, failure kinds and recovery: `DEPLOY.md`.
HTTP front (submit, status, result, cancel): `orchestrator/http_api.py`.
What is built versus what is still open, decision by decision: `docs/scope-status.md`.

## The one rule

A result is `completed` only when a verifier accepted it. A refused submission returns a
4xx with the reason and is kept in `inbox/rejected/`. A quota refusal is its own failure
class and waits for the quota window instead of burning attempts. A worker that cannot
prove it is who it says it is does not get a payload.
