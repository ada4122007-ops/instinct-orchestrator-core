"""The completion gate: nothing is `completed` unless it was really checked.

Two independent layers, in this order:

1. Deterministic checks, computed by code from fields in the task file:
   ``word_count``, ``required_sections``, ``forbidden_phrases``, ``expected_answer``
   (and two cheap code-shape checks, ``python_function`` and ``must_contain``). Any of them
   failing fails the task with a plain reason, whatever a model thinks. The reviewer is then
   not even called: a model's opinion can never outvote a failed check, and it costs nothing.
2. An independent reviewer: a second model call that reads the ORIGINAL task and the answer
   and returns pass or fail with one short reason. Only an explicit, readable ``pass`` passes.
   A provider error, a timeout, an exhausted call or character budget, an empty or unreadable
   reply are all "not verified", which fails. There is no path from "we could not check" to
   "it passed".

A failed gate gives the model two more tries with the reasons as feedback (``max_verification_failures``
is 3, so 3 rounds in all). A third failure is final: the
task is recorded ``failed`` with ``verified: false``.

Standard library only. The code under review is never executed.
"""
import ast
import json
import re
import threading
import time
import unicodedata

from . import models
from .agent import ModelWorker
from .modelclient import FallbackChain

GATE_NAME = "gate"
# Verifiers that only look at the shape of a result. A completed task that passed nothing
# stronger than these is not a verified task.
WEAK_VERIFIERS = frozenset({"accept", "schema"})
# max_verification_failures for a gated task: each of the first two failures retries with feedback,
# the third is terminal (3 rounds in all, as the owner specified).
MAX_GATE_FAILURES = 3

CHECK_FIELDS = ("word_count", "required_sections", "forbidden_phrases", "expected_answer",
                "python_function", "must_contain", "translation_qa")


# ---------------------------------------------------------------- answer matching
def _as_number(value):
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value.strip())
        except ValueError:
            return None
    return None


def answers_match(got, exp):
    """Does the worker's answer match the expected one, allowing for the shape it came in?

    Compared by value: numbers numerically, text stripped and case-insensitive, never across
    types that mean different things (True is not 1, None matches nothing).
    """
    if got is None or exp is None:
        return False
    if isinstance(got, bool) or isinstance(exp, bool):
        return isinstance(got, bool) and isinstance(exp, bool) and got == exp
    a, b = _as_number(got), _as_number(exp)
    if a is not None and b is not None:
        return a == b
    if isinstance(got, str) and isinstance(exp, str):
        return got.strip().lower() == exp.strip().lower()
    return False


# ---------------------------------------------------------------- spec parsing
def parse_checks(doc):
    """The deterministic checks a task file asks for, validated. Raises ValueError.

    Returns a dict holding only the fields that were given (empty when none were).
    """
    checks = {}
    if "word_count" in doc:
        wc = doc["word_count"]
        if isinstance(wc, bool):
            raise ValueError("word_count must be an int or an object with exact/min/max")
        if isinstance(wc, int):
            wc = {"exact": wc}
        if not isinstance(wc, dict) or not wc or set(wc) - {"exact", "min", "max"}:
            raise ValueError("word_count must be an int or an object with exact/min/max")
        for k, v in wc.items():
            if isinstance(v, bool) or not isinstance(v, int) or v < 0:
                raise ValueError("word_count.%s must be an int >= 0" % k)
        if "exact" in wc and ("min" in wc or "max" in wc):
            raise ValueError("word_count: give exact, or min/max, not both")
        if "min" in wc and "max" in wc and wc["min"] > wc["max"]:
            raise ValueError("word_count.min is larger than word_count.max")
        checks["word_count"] = dict(wc)
    for key in ("required_sections", "forbidden_phrases", "must_contain"):
        if key in doc:
            v = doc[key]
            if not isinstance(v, list) or not v or not all(isinstance(x, str) and x.strip() for x in v):
                raise ValueError("%s must be a non-empty list of non-empty strings" % key)
            checks[key] = [x.strip() for x in v]
    if "expected_answer" in doc:
        checks["expected_answer"] = doc["expected_answer"]
    if "translation_qa" in doc:
        from . import translation_qa as _tqa
        checks["translation_qa"] = _tqa.parse_spec(doc["translation_qa"])
    if "python_function" in doc:
        pf = doc["python_function"]
        if isinstance(pf, str):
            pf = {"name": pf}
        if not isinstance(pf, dict) or set(pf) - {"name", "args"} \
                or not isinstance(pf.get("name"), str) or not pf["name"].isidentifier():
            raise ValueError("python_function must be a function name or {name, args}")
        if "args" in pf and (isinstance(pf["args"], bool) or not isinstance(pf["args"], int) or pf["args"] < 0):
            raise ValueError("python_function.args must be an int >= 0")
        checks["python_function"] = dict(pf)
    return checks


# ---------------------------------------------------------------- deterministic checks
_TASHKEEL = re.compile("[\u0610-\u061a\u064b-\u065f\u0670\u06d6-\u06ed\u0640]")
_ALEF = str.maketrans({"أ": "ا", "إ": "ا", "آ": "ا", "ى": "ي", "ة": "ه"})


def norm(text):
    """Comparison form: Arabic diacritics and tatweel dropped, alef/yaa/taa-marbuta variants
    folded, case folded. Used only for matching phrases and headings, never for counting."""
    t = unicodedata.normalize("NFKC", str(text or ""))
    t = _TASHKEEL.sub("", t).translate(_ALEF)
    return t.casefold()


def answer_text(result):
    """The text the checks read: result["answer"] when it is text, else the answer as JSON."""
    if isinstance(result, dict):
        a = result.get("answer")
        if isinstance(a, str):
            return a
        if a is None:
            return ""
        return json.dumps(a, ensure_ascii=False, sort_keys=True, default=str)
    return "" if result is None else str(result)


def count_words(text):
    """A word is what spaces separate. Headings count, as a person counting would."""
    return len(str(text or "").split())


_HEADING_STRIP = " \t#*_:-–—.،:«»\"'()[]"


def _heading_lines(text):
    return [norm(line.strip().strip(_HEADING_STRIP)) for line in str(text or "").splitlines()]


def _c(name, passed, detail):
    return {"check": name, "passed": bool(passed), "detail": detail}


def run_checks(checks, result):
    """List of {check, passed, detail}, one per requested check. Pure and deterministic."""
    out = []
    text = answer_text(result)
    if "word_count" in checks:
        wc = checks["word_count"]
        n = count_words(text)
        if "exact" in wc:
            ok, want = n == wc["exact"], "exactly %d" % wc["exact"]
        else:
            lo, hi = wc.get("min"), wc.get("max")
            ok = (lo is None or n >= lo) and (hi is None or n <= hi)
            want = "between %s and %s" % (lo if lo is not None else "0", hi if hi is not None else "any")
        out.append(_c("word_count", ok, "the answer has %d words, required %s" % (n, want)))
    if "required_sections" in checks:
        lines = _heading_lines(text)
        pos, missing, misordered = 0, [], []
        for sec in checks["required_sections"]:
            target = norm(sec.strip(_HEADING_STRIP))
            idx = next((i for i in range(len(lines)) if lines[i] == target), None)
            if idx is None:
                missing.append(sec)
                continue
            later = next((i for i in range(pos, len(lines)) if lines[i] == target), None)
            if later is None:
                misordered.append(sec)
            else:
                pos = later + 1
        if missing:
            out.append(_c("required_sections", False,
                          "missing section heading(s) on their own line: %s" % ", ".join(missing)))
        elif misordered:
            out.append(_c("required_sections", False,
                          "section(s) out of the required order: %s" % ", ".join(misordered)))
        else:
            out.append(_c("required_sections", True,
                          "all %d section headings present in order" % len(checks["required_sections"])))
    if "forbidden_phrases" in checks:
        body = norm(text)
        found = [p for p in checks["forbidden_phrases"] if norm(p) in body]
        out.append(_c("forbidden_phrases", not found,
                      "forbidden phrase(s) present: %s" % ", ".join(found) if found
                      else "none of %d forbidden phrases appear" % len(checks["forbidden_phrases"])))
    if "must_contain" in checks:
        body = norm(text)
        missing = [p for p in checks["must_contain"] if norm(p) not in body]
        out.append(_c("must_contain", not missing,
                      "required text missing: %s" % ", ".join(missing) if missing
                      else "all required text present"))
    if "expected_answer" in checks:
        got = result.get("answer") if isinstance(result, dict) else None
        ok = answers_match(got, checks["expected_answer"])
        out.append(_c("expected_answer", ok,
                      "the answer matches the expected answer" if ok
                      else "answer %r != expected %r" % (got, checks["expected_answer"])))
    if "python_function" in checks:
        out.append(_python_function_check(text, checks["python_function"]))
    if "translation_qa" in checks:
        from . import translation_qa as _tqa
        res = _tqa.run(checks["translation_qa"], text)
        entry = _c("translation_qa", res["passed"], res["detail"])
        entry["report"] = res["report"]
        out.append(entry)
    return out


def _python_function_check(text, spec):
    """The answer must be valid Python that defines the named function. Parsed, never run."""
    code = text.strip()
    if code.startswith("```"):
        code = code.split("\n", 1)[1] if "\n" in code else ""
        if code.rstrip().endswith("```"):
            code = code.rstrip()[:-3]
    try:
        tree = ast.parse(code)
    except (SyntaxError, ValueError) as e:
        return _c("python_function", False, "the answer is not valid Python: %s" % (str(e)[:120],))
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name == spec["name"]:
            a = node.args
            n = len(a.posonlyargs) + len(a.args)
            if "args" in spec and n != spec["args"]:
                return _c("python_function", False, "%s takes %d argument(s), required %d"
                          % (spec["name"], n, spec["args"]))
            return _c("python_function", True, "valid Python defining %s" % spec["name"])
    return _c("python_function", False, "no top-level function named %s" % spec["name"])


# ---------------------------------------------------------------- the reviewer
REVIEW_PROMPT = """You are an independent reviewer. Another model answered the task below.
Judge whether the answer does what the ORIGINAL TASK asked.

ORIGINAL TASK:
%s

ANSWER:
%s

CHECKED BY CODE (already verified exactly, do not re-judge these, and do not count words):
%s

Fail the answer if it ignores an instruction in the task, contradicts the task, accepts a false
premise as true, states something false, invents facts, or answers a different question. Pass it
only if it fully does what was asked. A correct answer that points out a conflict or a false
premise in the task is a good answer. Do not fail for style.

Reply with ONE JSON object and nothing else:
{"verdict": "pass" or "fail", "reason": "<one short, specific sentence>"}
"""


def _strip_fence(text):
    t = (text or "").strip()
    if t.startswith("```"):
        t = t.split("\n", 1)[1] if "\n" in t else t
        if t.rstrip().endswith("```"):
            t = t.rstrip()[:-3]
    return t.strip()


def parse_review(reply):
    """(verdict, reason) with verdict 'pass', 'fail' or None when unreadable."""
    raw = reply if isinstance(reply, str) else json.dumps(reply, default=str)
    cleaned = _strip_fence(raw)
    doc = None
    try:
        doc = json.loads(cleaned)
    except ValueError:
        s, e = cleaned.find("{"), cleaned.rfind("}")
        if s != -1 and e > s:
            try:
                doc = json.loads(cleaned[s:e + 1])
            except ValueError:
                doc = None
    if isinstance(doc, dict) and isinstance(doc.get("answer"), dict):
        doc = doc["answer"]
    if not isinstance(doc, dict):
        return None, "the reviewer's reply was not a JSON verdict"
    verdict = str(doc.get("verdict") or "").strip().lower()
    reason = " ".join(str(doc.get("reason") or "").split())[:300]
    if verdict == "pass":
        return "pass", reason or "the reviewer found no defect"
    if verdict == "fail":
        return "fail", reason or "the reviewer rejected the answer without a reason"
    return None, "the reviewer's verdict was not pass or fail"


class Reviewer:
    """One bounded model call per review, with a call and a size budget for the whole run.

    The reviewer prefers a model other than the one that wrote the answer, and the cheapest
    one the keys allow (the chain is ordered cheapest first). It never raises for a model
    problem: it reports `ran: False` with the reason instead.
    """

    def __init__(self, client, *, timeout=25.0, max_calls=40, max_chars=400000, prompt_chars=6000):
        self.client = client
        self.timeout = float(timeout)
        self.max_calls = int(max_calls)
        self.max_chars = int(max_chars)
        self.prompt_chars = int(prompt_chars)
        self.calls = 0
        self.chars = 0
        self.seconds = 0.0
        self._lock = threading.Lock()

    def usage(self):
        with self._lock:
            return {"calls": self.calls, "chars": self.chars, "seconds": round(self.seconds, 3)}

    def _client_for(self, avoid_model):
        entries = getattr(self.client, "entries", None)
        if not entries or not avoid_model:
            return self.client
        other = [e for e in entries if e["model"] != avoid_model]
        same = [e for e in entries if e["model"] == avoid_model]
        if not other:
            return self.client
        chain = FallbackChain(other + same)
        chain._clients = self.client._clients      # share built clients (and their keys)
        return chain

    def review(self, task_prompt, answer, checked, avoid_model=None):
        """dict: ran, verdict, reason, model, provider, seconds, chars."""
        base = {"ran": False, "verdict": None, "reason": "", "model": None, "provider": None,
                "seconds": 0.0, "chars": 0}
        if self.client is None:
            base["reason"] = "no model client is configured for the reviewer"
            return base
        prompt = REVIEW_PROMPT % ((task_prompt or "")[:self.prompt_chars],
                                  (answer or "")[:self.prompt_chars],
                                  "\n".join("- %s: %s" % (c["check"], c["detail"]) for c in checked)
                                  or "- (nothing: no code checks were defined for this task)")
        with self._lock:
            if self.calls >= self.max_calls or self.chars + len(prompt) > self.max_chars:
                base["reason"] = ("the reviewer budget for this run is used up (%d calls, %d chars)"
                                  % (self.calls, self.chars))
                return base
            self.calls += 1
            self.chars += len(prompt)
        started = time.monotonic()
        try:
            chosen = self._client_for(avoid_model)
            text = chosen.generate(prompt, timeout=self.timeout)
        except BaseException as e:  # noqa: BLE001 - a check that cannot run is never a pass
            base["seconds"] = round(time.monotonic() - started, 3)
            base["reason"] = "the reviewer did not run: %s" % (str(e)[:200] or type(e).__name__)
            self._account(base)
            return base
        base["seconds"] = round(time.monotonic() - started, 3)
        base["chars"] = len(text) if isinstance(text, str) else 0
        last = getattr(chosen, "last_call", None)
        info = (last() if callable(last) else None) or {}
        base["model"], base["provider"] = info.get("model"), info.get("provider")
        verdict, reason = parse_review(text)
        base.update(ran=True, verdict=verdict, reason=reason)
        self._account(base)
        return base

    def _account(self, rec):
        with self._lock:
            self.seconds += rec["seconds"]
            self.chars += rec["chars"]


def evaluate(task_prompt, checks, result, reviewer):
    """The whole gate for one answer. Returns (VerificationResult-like dict)."""
    answer = answer_text(result)
    det = run_checks(checks or {}, result)
    failed = [c for c in det if not c["passed"]]
    rev = {"ran": False, "verdict": None, "reason": "", "model": None, "provider": None,
           "seconds": 0.0, "chars": 0}
    if not answer.strip():
        failed = failed + [_c("answer_present", False, "the result has no answer text")]
        det = det + failed[-1:]
    if failed:
        rev["reason"] = "not called: a deterministic check already failed"
        reason = "; ".join(c["detail"] for c in failed)
        return {"verified": False, "reason": reason, "deterministic": det, "reviewer": rev}
    avoid = result.get("model_used") if isinstance(result, dict) else None
    if reviewer is None:
        rev["reason"] = "no reviewer is configured, so the answer cannot be verified"
        return {"verified": False, "reason": rev["reason"], "deterministic": det, "reviewer": rev}
    rev = reviewer.review(task_prompt, answer, det, avoid_model=avoid)
    if not rev["ran"]:
        return {"verified": False, "reason": rev["reason"], "deterministic": det, "reviewer": rev}
    if rev["verdict"] != "pass":
        why = rev["reason"] if rev["verdict"] == "fail" else "not verified: " + rev["reason"]
        return {"verified": False, "reason": "reviewer: " + why, "deterministic": det, "reviewer": rev}
    return {"verified": True,
            "reason": "reviewer: " + rev["reason"] + ("; code checks passed: "
                      + ", ".join(c["check"] for c in det) if det else ""),
            "deterministic": det, "reviewer": rev}


def make_gate_verifier(reviewer, feedback):
    """The verifier the engine runs after every model answer. `feedback` is the dict the
    worker reads, so a failed first try is retried with the reasons."""

    def verify(ctx):
        payload = ctx.payload if isinstance(ctx.payload, dict) else {}
        out = evaluate(payload.get("prompt", ""), payload.get("checks") or {}, ctx.result, reviewer)
        tid = ctx.task_id
        if out["verified"]:
            feedback.pop(tid, None)
        else:
            feedback[tid] = out["reason"]
        evidence = {"verified": out["verified"], "verifier": GATE_NAME, "reason": out["reason"],
                    "deterministic": out["deterministic"], "reviewer": out["reviewer"]}
        return models.VerificationResult(out["verified"], [out["reason"]], evidence,
                                         verifier=GATE_NAME)

    return verify


FEEDBACK_PREFIX = ("Your previous answer to this task was rejected by review: %s\n"
                   "Answer the task again and fix exactly that. Follow every instruction in the "
                   "task literally.\n\nTASK:\n")


class FeedbackWorker(ModelWorker):
    """ModelWorker that, after a failed review, repeats the task with the reasons attached."""

    def __init__(self, client, feedback, **kw):
        super().__init__(client, **kw)
        self.feedback = feedback

    def __call__(self, task):
        payload = task.payload
        why = self.feedback.get(task.task_id)
        if why and isinstance(payload, dict) and isinstance(payload.get("prompt"), str):
            payload = dict(payload)
            payload["prompt"] = (FEEDBACK_PREFIX % why) + payload["prompt"]
        return self.run(payload, timeout=task.remaining(), progress=task.progress)


# ---------------------------------------------------------------- result records
def verification_record(verifications):
    """verified / verifier / reason / checks for a results file, from the stored verification
    rows of one task (the last one decides). With no row, nothing was verified."""
    if not verifications:
        return {"verified": False, "verifier": None,
                "reason": "no verification was recorded", "checks": []}
    last = verifications[-1]
    try:
        ev = json.loads(last.get("evidence") or "{}")
    except ValueError:
        ev = {}
    try:
        reasons = json.loads(last.get("reasons") or "[]")
    except ValueError:
        reasons = []
    passed = bool(last.get("passed"))
    verifier = last.get("verifier")
    verified = passed and verifier not in WEAK_VERIFIERS
    reason = ev.get("reason") or "; ".join(str(r) for r in reasons) or (
        "passed" if passed else "failed")
    if passed and not verified:
        reason = "only a shape check ran (%s), which is not verification" % verifier
    rec = {"verified": verified, "verifier": verifier, "reason": reason,
           "checks": ev.get("deterministic") or []}
    if "reviewer" in ev:
        rec["reviewer"] = ev["reviewer"]
    return rec
