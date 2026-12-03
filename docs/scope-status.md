# Scope status - what is built, what is not

Honest inventory as of 2026-12-03, against the approved scope: decisions 01-14, the
Mission Control fleet, the ChatGPT and Gemini integrations, and a real end-to-end run.

## Decisions 01-14

| # | Decision | Status | Where |
| --- | --- | --- | --- |
| 01 | delivery identity, stable across attempts | done, by task id | the task id IS the delivery identity: `Orchestrator.submit` refuses a second submission of the same id (`idem_key` / task id), every retry and reassignment reuses it, and `results/<id>.json` is written once per id. A separate `delivery_id` column would rename the same thing and need a migration, so it was not added |
| 02 | assignment id + fence per attempt | done | `store.py`, `workers.py`, `scheduler.py` |
| 03 | attempt id, not a bare number | done | `taskcore/core.py`, `store.py` |
| 04 | validation split: shape at enqueue, state at dispatch | done | `service._prepare`, dispatch checks in `orchestrator.py` |
| 05 | external effect needs a recorded authorization | done | `service.py` effects gate, `tests/test_p3_effect_gate.py` |
| 06 | effect idempotency key from delivery + effect kind | done | `service.py` (`idempotency` derived from the effect) |
| 07 | transport: UDS on one host, TCP+TLS across hosts | partial | transport is a signed JSON spec over a subprocess pipe with per-worker HMAC; no UDS/TCP socket, no TLS. TLS was explicitly deferred by the owner |
| 08 | per-worker MAC over the payload | done | `workerlib.sign/verify`, `tests/test_p3_worker_auth.py` |
| 09 | worker sees payload and its own directory only | done | `ProcessRunner` allowlisted env, scratch cwd, no db path in the spec |
| 10 | secrets fetched at run time, never in payload or log | done | `extra_workers[].secrets` maps an env name to a file read at dispatch; the value goes into that child's environment only, never the spec, a log or a result, and joins the redaction set (`workers.py`, `service.learn_secret`, `tests/test_p3_runtime_secrets.py`) |
| 11 | sensitive payloads marked and redacted in logs | partial | secret values are scrubbed from every file the service writes (`redact.py`, `tests/test_p3_redaction.py`, `service.learn_secret`). A per-task `sensitive` flag that would scrub payload text from status and error strings is NOT built: the risk is that the same scrub would damage a legitimate answer that quotes the question, and that trade needs the owner, not a guess |
| 12 | failure classes incl. quota, quota never retried immediately | done | `models.RETRYABLE_KINDS`, `policy.RetryPolicy.quota_delay`, `tests/test_p3_quota_class.py` |
| 13 | quarantine after N failures, escalate to a human | done | `orchestrator.py`, `registry.py` |
| 14 | same machine, one free worker, no VPS, no paid API | done | `deploy/install.sh`, config defaults |

## The other scope items

- **Mission Control fleet**: the fleet repo has the 11 CLIs, `agents.conf`, `router.sh` with
  daily quotas and `dashboard.html`. The join on the orchestrator side is
  `examples/mc_worker.py` (step -> router call, agent choice recorded, quota refusal mapped
  to the quota class). Not yet exercised against the live Codespace fleet.
- **Gemini**: live and verified (`orchestrator/modelclient.py`, `orchestrator/analyst.py`).
  The analyst verifier makes one bounded call and can only answer ok / did_not_run /
  not_verified.
- **ChatGPT**: enabled 2026-12-03 with the owner's explicit approval, and run once for real
  (`orchestrator/chatgpt.py`, `examples/chatgpt_worker.py`, `examples/chatgpt_bridge.py`,
  `docs/chatgpt-channel.md`). No API is used or assumed: the only route is his browser
  session. The browser step is operator-serviced through a recorded-session bridge that
  refuses any prompt it has no record for. See `docs/chatgpt-channel.md` for the live result
  and the rules while it is on.
- **Real end-to-end run**: done repeatedly on this machine (submit -> plan -> steps ->
  verification -> result, plus a refused submission and a negative CLI run), see
  `PIPELINE_LIVE_RUN*.txt`, `LIVE_*.txt`, `TEST_RESULTS*.txt`. There is no long-running
  deployment: nothing is supervised on a persistent host yet.

## Built, tested, and not used in the normal flow

- `orchestrator/github_runner.py` (675 lines): GitHub Actions runner support. Tested, not
  wired into the service config.
- `orchestrator/scheduler.py`: time-based task scheduling. Tested, unused by default.
- `orchestrator/http_api.py`: works, nothing calls it yet.
- `orchestrator/analyst.py`: the Gemini verifier, default off.
- The whole worker plane: exercised in tests and the CLI e2e run, not part of the default
  config.
