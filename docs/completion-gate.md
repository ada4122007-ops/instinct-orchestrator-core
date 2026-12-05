# Completion gate

Nothing is recorded `completed` unless it was really verified. Found 2026-12-03: a task with no
`expected_answer` completed on a shape check alone (a 120-word ad with 112 words passed).

Scheduled runs turn the gate on (`"gate": {"enabled": true}` in the config built by
`actions_run.build_config`). The code is `orchestrator/gate.py`; tests are `tests/test_gate.py`.

## Task file fields (all optional, checked by code, no model involved)

| field | meaning |
|---|---|
| `word_count` | int (exact) or `{"min": n, "max": m}`. A word is what spaces separate; headings count. |
| `required_sections` | headings, each alone on its own line, in this order |
| `forbidden_phrases` | none may appear (Arabic diacritics and alef/yaa/taa-marbuta variants folded) |
| `expected_answer` | compared by value |
| `must_contain` | each text must appear |
| `python_function` | name, or `{"name", "args"}`: the answer must parse as Python and define it. Parsed, never run. |

Any failed check fails the task with a plain reason, and the reviewer is not called.

## Reviewer

After the code checks pass, a second model call reads the original task and the answer and
returns `{"verdict": "pass"|"fail", "reason": "..."}`. It prefers a different model than the
writer, cheapest first (the chain order). Only an explicit `pass` passes. A provider error,
timeout, empty or unreadable reply, or an exhausted budget (`max_reviewer_calls`,
`max_reviewer_chars`, per run) is "not verified" and fails.

## Retry

A failed gate retries up to twice, with the reasons added to the prompt (3 rounds in all, set 2026-12-05 to match the owner's max-3-rounds rule; before that it was 2). A third failure is final. Rollback: set `MAX_GATE_FAILURES = 2` in `orchestrator/gate.py`.

## Result file

Every `results/<id>.json` has `verified` (bool), `verifier`, `reason`, `checks` (the code check
results) and `reviewer` (verdict, model, seconds, chars). A task that fails before any
verification says so. Tasks may not name `accept` or `schema` as their verifier when the gate is on.
