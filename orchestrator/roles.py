"""Named roles for the multi-agent pipeline.

A role is three things: an instruction (how its prompt is built), an output
contract (what the model is told to return), and an independent verifier (a pure
function that checks the model's output without trusting it).

Every role speaks the existing worker contract, a JSON object {"answer": <value>},
so ModelWorker, the orchestrator and its verification engine are reused unchanged.
The role-specific shape lives inside "answer":

    planner   {"answer": {"steps": [{"id": "s1", "task": "..."}, ...]}}
    worker    {"answer": "<text for this one step>"}
    reviewer  {"answer": {"verdict": "accept" | "reject", "reasons": ["..."]}}

Verifiers are registered in the orchestrator's VerificationEngine under the names
"role:planner", "role:worker" and "role:reviewer" and receive the worker result as
untrusted input.
"""
import collections
import json
import re

MAX_STEP_TASK_CHARS = 2000
MAX_STEP_OUTPUT_CHARS = 20000
HARD_MAX_STEPS = 8
_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,32}$")


def _answer(ctx):
    r = ctx.result
    if not isinstance(r, dict) or "answer" not in r:
        return None, ["result has no 'answer'"]
    return r["answer"], []


def verify_planner(ctx):
    ans, errs = _answer(ctx)
    if errs:
        return False, errs
    max_steps = min(int((ctx.payload or {}).get("max_steps") or HARD_MAX_STEPS), HARD_MAX_STEPS)
    if not isinstance(ans, dict) or not isinstance(ans.get("steps"), list):
        return False, ["plan must be an object with a 'steps' list"]
    steps = ans["steps"]
    reasons = []
    if not steps:
        reasons.append("plan has no steps")
    if len(steps) > max_steps:
        reasons.append("plan has %d steps, the limit is %d" % (len(steps), max_steps))
    seen = set()
    for i, s in enumerate(steps):
        if not isinstance(s, dict):
            reasons.append("step %d is not an object" % (i + 1))
            continue
        sid, task = s.get("id"), s.get("task")
        if not isinstance(sid, str) or not _ID_RE.match(sid):
            reasons.append("step %d has an invalid id" % (i + 1))
        elif sid in seen:
            reasons.append("duplicate step id %r" % sid)
        else:
            seen.add(sid)
        if not isinstance(task, str) or not task.strip():
            reasons.append("step %d has an empty task" % (i + 1))
        elif len(task) > MAX_STEP_TASK_CHARS:
            reasons.append("step %d task is longer than %d characters" % (i + 1, MAX_STEP_TASK_CHARS))
    return (not reasons), reasons or ["plan is well formed"]


def verify_worker(ctx):
    ans, errs = _answer(ctx)
    if errs:
        return False, errs
    if isinstance(ans, (int, float)) and not isinstance(ans, bool):
        ans = str(ans)
    if not isinstance(ans, str) or not ans.strip():
        return False, ["step answer must be a non-empty string or number"]
    if len(ans) > MAX_STEP_OUTPUT_CHARS:
        return False, ["step answer is longer than %d characters" % MAX_STEP_OUTPUT_CHARS]
    return True, ["step answer present"]


def verify_reviewer(ctx):
    """Deliberately lenient. A review is advice, so a malformed one must never fail the
    pipeline; interpret_review() turns anything unusable into an accept."""
    ans, errs = _answer(ctx)
    if errs:
        return False, errs
    return True, ["review received (interpreted by interpret_review)"]


REVIEW_DEFECT_CODES = ("wrong_result", "incomplete", "off_topic", "contradicts_request", "unsupported_claim")
_ACCEPT_RE = re.compile(
    r"\b(?:would|will|can|could|should|do|does|am\s+going\s+to|i'?ll|i\s+now)\s+(?:now\s+|therefore\s+|just\s+)?accept\b"
    r"|\bi\s+accept\b|\bis\s+(?:actually\s+|in\s+fact\s+)?correct\b|\bare\s+(?:all\s+)?correct\b"
    r"|\bno\s+(?:actual\s+|real\s+|further\s+)?(?:defects?|issues?|problems?|errors?)\b|\bon\s+reflection\b|\bon\s+second\s+thought\b",
    re.I)
_FORMAT_RE = re.compile(r"\b(json|format(?:ting|ted)?|raw\s+(?:integer|number|text|string)|markdown|bullet(?:s|ed)?|"
                        r"code\s*block|code\s*fence|whitespace|newline|capitali[sz]ation|wrapped|plain\s+text|"
                        r"style|layout|punctuation)\b", re.I)


def _norm(t):
    return re.sub(r"\s+", " ", str(t)).strip().casefold()


def normalize_answer(text):
    """Formatting normalisation, applied instead of letting a style objection fail a run."""
    t = str(text).replace("\r\n", "\n").strip()
    m = re.match(r"^```[A-Za-z0-9_-]*\n(.*)\n```$", t, re.S)
    if m:
        t = m.group(1).strip()
    t = "\n".join(line.rstrip() for line in t.split("\n"))
    return re.sub(r"\n{3,}", "\n\n", t)


def interpret_review(ans, final):
    """Reviewer output (untrusted) -> {"verdict", "defects", "note"}.

    A rejection counts only when it carries at least one defect that (1) has a code from
    REVIEW_DEFECT_CODES, (2) quotes text that really appears in the final answer, (3) gives a
    reason, (4) is not a formatting complaint, and (5) the message does not contradict itself by
    also saying it accepts. Anything unparseable, contradictory or unsupported is an accept.
    """
    if not isinstance(ans, dict):
        return {"verdict": "accept", "defects": [], "note": "review was not a structured verdict; treated as accept"}
    if ans.get("verdict") != "reject":
        return {"verdict": "accept", "defects": [], "note": ""}
    raw = ans.get("defects")
    raw = raw if isinstance(raw, list) else []
    texts = []
    for k, v in ans.items():
        if k != "verdict":
            texts.append(json.dumps(v) if not isinstance(v, str) else v)
    if _ACCEPT_RE.search(" ".join(texts)):
        return {"verdict": "accept", "defects": [],
                "note": "rejection contradicted itself (it also said it accepts); treated as accept"}
    nf = _norm(final)
    kept, dropped = [], []
    for d in raw:
        if not isinstance(d, dict):
            dropped.append("not an object")
            continue
        code, quote, reason = d.get("code"), d.get("quote"), d.get("reason")
        if code not in REVIEW_DEFECT_CODES:
            dropped.append("unknown defect code %r" % (code,))
        elif not isinstance(quote, str) or not _norm(quote) or _norm(quote) not in nf:
            dropped.append("quote is not in the answer")
        elif not isinstance(reason, str) or not reason.strip():
            dropped.append("no reason")
        elif _FORMAT_RE.search(reason):
            dropped.append("formatting-only objection")
        else:
            kept.append({"code": code, "quote": quote.strip()[:300], "reason": reason.strip()[:500]})
    if not kept:
        return {"verdict": "accept", "defects": [],
                "note": "rejection had no specific checkable defect (%s); treated as accept"
                        % ("; ".join(dropped) or "no defects given")}
    return {"verdict": "reject", "defects": kept, "note": ""}


class Role:
    def __init__(self, name, instruction, contract, verify):
        self.name = name
        self.instruction = instruction
        self.contract = contract
        self.verify = verify
        self.verifier_name = "role:" + name

    def prompt(self, body):
        return "ROLE: %s\n%s\n\n%s\n\n%s" % (self.name, self.instruction, self.contract, body)


PLANNER = Role(
    "planner",
    "You are the planner. Break the request into a short ordered list of steps. Each step must be "
    "something one writer can do on its own. The LAST step must produce the final answer to the "
    "whole request, using the results of the earlier steps. Use as few steps as the request needs.",
    'Reply as a JSON object {"answer": {"steps": [{"id": "s1", "task": "..."}, ...]}} and nothing else.',
    verify_planner)

WORKER = Role(
    "worker",
    "You are the worker. Do ONLY the step you are given, using the earlier results as input. "
    "Do not repeat the other steps. Be concrete and complete.",
    'Reply as a JSON object {"answer": "<your result for this step as a string>"} and nothing else.',
    verify_worker)

REVIEWER_EXAMPLES = (
    "EXAMPLE, correct answer (the request asked for 6 times 7 and the final answer is 42):\n"
    '{"verdict": "accept", "defects": []}\n\n'
    "EXAMPLE, wrong answer (the request asked for 6 times 7 and the final answer is 48):\n"
    '{"verdict": "reject", "defects": [{"code": "wrong_result", "quote": "48", '
    '"reason": "6 times 7 is 42, not 48"}]}')

REVIEWER = Role(
    "reviewer",
    "You are the reviewer. Check whether the FINAL ANSWER is correct and complete for the ORIGINAL "
    "REQUEST. Do the arithmetic or the fact check yourself. Default to accept. Reject ONLY for a "
    "concrete, checkable defect: wrong result, missing part, off-topic, contradicts the request, or an "
    "unsupported claim. For each defect copy the exact offending text from the FINAL ANSWER as the quote. "
    "Do NOT reject for formatting, style, wording, JSON-versus-plain-text, or anything you cannot quote. "
    "Decide once; do not change your mind inside the reply.",
    "Reply with ONE JSON object and nothing else (no prose, no code fence). Shape: "
    '{"verdict": "accept" or "reject", "defects": [{"code": "wrong_result|incomplete|off_topic|'
    'contradicts_request|unsupported_claim", "quote": "<exact text from the FINAL ANSWER>", "reason": "<what '
    'is wrong and what it should be>"}]}. Use an empty defects list when you accept.\n\n' + REVIEWER_EXAMPLES,
    verify_reviewer)

REVIEWER_REPAIR = Role(
    "reviewer",
    "Your previous review reply could not be used because it was not a valid verdict object. Review "
    "again and reply in the required shape. Same rules as before: default to accept, reject only with a "
    "quoted, checkable defect, never for formatting.",
    REVIEWER.contract,
    verify_reviewer)

REVIEW_PATHS = collections.Counter()   # process-wide: first, repair, unstructured


ROLES = {r.name: r for r in (PLANNER, WORKER, REVIEWER)}


def register_all(engine):
    """Register every role verifier on a VerificationEngine."""
    for r in ROLES.values():
        engine.register_callable(r.verifier_name, r.verify)
