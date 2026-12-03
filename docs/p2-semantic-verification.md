# Per-type semantic verification

A structural check answers "is this the right shape". A semantic check answers "is
this the right value". Until now every verifier in the engine was structural or
external: schema, an operator command, a reviewer's verdict. An answer could be
well-formed, plausibly worded and wrong, and still reach `completed`.

This adds one verifier, `semantic`, whose kind is part of the task type. It is
deterministic, standard library only, and makes no model calls: it recomputes or
re-derives the value from the task payload and the reference facts the acceptance
criteria carry, so it costs nothing and gives the same answer twice.

## Kinds

| kind | what it checks | catches |
|---|---|---|
| `arithmetic` | every arithmetic expression in the payload (or an `expression` the acceptance names) is recomputed; the answer must state one of those results, and any equation the answer states must be true | an arithmetic error |
| `reference` | for each reference fact `{"Berlin Wall fell": "1989"}`, a value the answer gives for that name must be the reference value | a historical or factual error |
| `claims` | every number the answer asserts must be supported: either it is in the payload (extracted) or it is the result of an operation on numbers that are (computed) | an unsupported claim |
| `none` | nothing is checked, and the record says so | a task type that does not need a deep check pretending it had one |

Values are compared as values, never as text: `391`, `391.0`, `1,000` against
`1000`, and Arabic-Indic digits (`٣٩١`) all agree with the same number.

## Using it

```json
{"acceptance": {"verifier": "semantic", "kind": "arithmetic"}}
{"acceptance": {"verifier": "semantic", "kind": "arithmetic", "expression": "20% of 250"}}
{"acceptance": {"verifier": "semantic", "kind": "reference", "facts": {"Berlin Wall fell": "1989"}}}
```

The kind and the facts come from the spec the same way `required` keys do. That is
safe here because the verifier executes nothing and reads nothing outside its
context, unlike `command`, whose argv a spec may not name.

An unknown kind is refused. It fails the verification; it never passes as if
something had checked the answer.

## The prose check (opt-in, model-backed)

Numbers and dates are checkable without a model. A wrong word, a misattributed
quote and a false claim with no number in it are not, so there is a second,
separate check for them: `{"acceptance": {"verifier": "prose"}}`.

It is opt-in twice over, because it spends model quota:

1. the operator has to give the engine a client (`--verifier-prose-model
   gemini-3.1-flash-lite`, a free-tier model);
2. the spec has to name `prose` in its acceptance.

A run that does neither calls no model at all, which is the normal case.

The rule it enforces is the one that matters: **only an explicit, readable
`pass` passes.** A provider error, a quota refusal (429), a timeout, an empty
reply, or a reply that is not the agreed JSON all produce a failed verification
whose reason says the check did not run. There is no path from "we could not
check" to "it passed", and a task whose prose check could not run stays
unverified rather than completing.

Prompt-injection note: the answer and the payload are untrusted text handed to a
model whose only output is a verdict. The verdict is parsed, not executed, and a
verdict the parser cannot read is a failure, so the worst a hostile answer can do
is fail its own check.

Live evidence against the free-tier model (three calls, no paid key): a correct
answer returned `pass`; a quote attributed to Churchill that Kennedy said
returned `fail` with the correction in the defect; a wrong model name returned
HTTP 404 and was recorded as "did not run", not as a pass.

## Reference facts are the spec author's responsibility

The verifier measures the answer against the facts the acceptance criteria carry.
It cannot tell a correct fact from an incorrect one: if the spec says 1989 and the
real year is 1987, the verifier enforces 1989 and fails the right answer. The
facts are therefore an assertion by whoever wrote the spec, and they belong there
only from a source that author can defend: an operator, a checked document, a
recorded decision. Never from the worker's own output and never from a model's
answer, or the check becomes a check of the model against itself.

This is a deliberate limit, not an oversight. A verifier that invented facts would
be a second, silent source of truth.

## Limits, stated plainly

- Arithmetic follows real precedence, parentheses included: `2 + 3 * 4` is 14 and
  `(2 + 3) * 4` is 20. A false equation in the answer fails even when the total
  beside it is right.
- `claims` proves a number is *derivable* from the payload, not that it is the
  intended derivation: with 12 and 3 in the payload, 15, 9, 36 and 4 are all
  accepted because each is the result of an operation on them. Use `arithmetic`
  with an `expression` when the operation itself must be the stated one.
- Only numbers and dates are checked. A wrong word, a misattributed quote or a
  plausible-sounding falsehood with no number in it is not caught here.

## What is proven

`tests/test_p2_prose_verification.py`, 12 tests: off by default, no model call for
a spec that did not ask, a readable pass, a readable fail with its defect, a pass
inside chatter, and the five ways a check cannot run (no client, provider error,
quota refusal, empty reply, empty answer) each failing rather than passing, plus
the end-to-end property that neither a rejection nor a broken provider completes a
task. Eleven of the twelve fail on 1e4b037.

`tests/test_p2_semantic_verification.py`, 18 tests: the five cases the review asked
for (correct answer, arithmetic error, historical error, unsupported claim, no deep
check needed), values-not-spellings, Arabic-Indic digits, an expression from the
acceptance criteria, an unknown kind refused, an unreadable answer failing rather
than raising, precedence and parentheses, a false equation beside a right total,
extracted versus computed numbers, and the end-to-end property that a wrong answer
never reaches `completed` while the right one does through the same path.

Ten of them fail on 716606b, where the verifier does not exist; three more (the
precedence pair and the computed-number case) fail on 1e4b037, the first version.
