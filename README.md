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

## Translation accuracy QA (gate check)
A task file can carry a `translation_qa` object (Arabic source SRT, who made the translation, a back-translation from a different provider, optional model review). The worker's answer must be the translated SRT. The check runs glossary, Quran/hadith, back-translation, structure and translation-memory layers (`translation_qa/`, see `translation_qa/PROCEDURE.md`) and passes only with no blocker and no review item. Anything it cannot run fails. A pass is not publication approval. Scripture corpora (Quran Arabic + Saheeh International, Bukhari, Muslim; ~27 MB) are committed in `translation_qa/data/`; the search index is built on first use and cached. To refresh them run `python3 translation_qa/mtqa.py build-data`. If no `back_translation` is supplied, the check makes one itself with a provider other than the forward one (google-gtx <-> mymemory; optional `target_lang`, default `en`; `auto_back_translate: false` turns it off). A failed or quota-limited provider fails the task. This needs network access when the gate runs.
