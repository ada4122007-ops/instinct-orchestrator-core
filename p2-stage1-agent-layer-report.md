# P2 Stage 1: agent/model layer

## What changed

Two new modules, one new test file, two export lines. No changes to P1
(taskcore) or to any existing P2 module semantics; `orchestrator/__init__.py`
only gained exports.

### `orchestrator/modelclient.py` (new)
- `ModelClient` interface: `generate(prompt, *, timeout=None) -> str`.
- Failure taxonomy, each carrying the orchestrator's own failure `kind` so both
  ThreadRunner and workerlib map it without translation:
  - `ModelAuthError` (permanent) - missing/rejected credentials.
  - `ModelAPIError` (retryable for 429/5xx/unreachable, permanent for other 4xx).
  - `ModelTimeout` (timeout; also a `TimeoutError` subclass).
  - `MalformedModelOutput` (malformed_output).
- `MockModelClient`: scripted offline client (strings, exceptions, callables),
  records every call.
- `GeminiModelClient`: stdlib-only (`urllib`) client for the Gemini
  generateContent API, model `gemini-2.0-flash` (free tier), key read from
  `GEMINI_API_KEY` at call time. With no key it raises `ModelAuthError` naming
  the variable **before any network use**. Transport is injectable
  (`opener=`), which is how the tests exercise it offline.

### `orchestrator/agent.py` (new)
- `ModelWorker(client)`: the worker. Payload contract `{"prompt": str}`;
  model reply contract: JSON object with an `"answer"` key (markdown code
  fences stripped); result contract `{"answer", "model", "prompt_chars",
  "output_chars"[, "confidence"]}` - JSON-storable verbatim.
- `RESULT_ACCEPTANCE`: ready-made schema acceptance matching the result
  contract, for `submit(..., acceptance=agent.RESULT_ACCEPTANCE)`.
- Adapters: `__call__` for ThreadRunner, `process_fn` for the workerlib
  spec/result protocol. `python -m orchestrator.agent <spec.json>` is the
  ProcessRunner entry point; with no key it writes `{"ok": false,
  "kind": "permanent"}` to the result file - a clean failure, not a crash.
- The worker never judges correctness; that stays with the external verifier.

### `tests/test_agent_model.py` (new, 37 tests, all offline)
- Reply parsing contract (7 tests).
- Mock client behaviour (4).
- ModelWorker units: result shape, invalid payload -> invalid_input, kind
  propagation, timeout budget passed through (6).
- Gemini client via fake transport: missing key fails cleanly with no network,
  success extraction, env key, 5xx/429 retryable, 401/400 permanent, garbage
  body / no candidates malformed, timeout and unreachable classified (12).
- End to end through the real Orchestrator + ThreadRunner + VerificationEngine
  (7): verified success; schema mismatch fails honestly; a recomputing
  callable verifier rejects a wrong answer and accepts the right one; model
  error retries then fails (attempts 2/2, retry_scheduled + failed_terminal);
  timeout reported as timeout; malformed output reported as malformed_output;
  missing API key fails permanently after exactly one attempt.
- Process entry point: `python -m orchestrator.agent` without a key exits 1
  with a structured permanent error in the result file (1).

## Test counts

- Before: **309** tests (`python3 -m unittest discover tests`), all passing.
- After: **346** tests (309 + 37 new), all passing; full suite run twice plus
  the new file 3x standalone, no flakes.

Run: `python3 -m unittest discover tests` from the repo root.

## Least sure about

The Gemini reply contract. I chose `gemini-2.0-flash` as the default model and
`responseMimeType: application/json` plus client-side fence-stripping to get
parseable JSON, but none of that has touched the real API: every test runs
through a fake transport. First live run may surface quota limits, model-name
changes, safety blocks with no candidates (handled as malformed_output), or
replies that ignore the JSON instruction (handled as malformed_output). The
failure paths are all classified, so a surprise there degrades to an honest
failure, not a false success - but "works against the real API" is unverified
until a key exists.

## Not done (out of stage-1 scope)

- No live API call has ever been made (no key; tests are offline by design).
- No retry/backoff specific to 429 rate limits beyond the generic retryable
  classification.
- No streaming, no multi-turn messages, no token accounting.
- The worker is a single model call; there is no planner/tool-use loop yet.
