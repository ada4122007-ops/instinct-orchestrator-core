"""Independent verification layer.

A worker's claim of success is not evidence of success. Every successful execution
goes through a verifier that runs *outside* the worker:

* ``accept``    - the default: a result must be present and JSON-serialisable.
* ``schema``    - structural acceptance criteria (required keys and value types).
* ``callable``  - an operator-registered Python function (trusted code, not the worker).
* ``command``   - a separate OS process; exit status 0 means pass. This is the
                  strongest option and the one to use when a task's correctness can
                  be recomputed from its payload.
* ``semantic``  - the answer's meaning is checked against its task type: arithmetic
                  recomputed, reference facts matched by value, unsupported numbers
                  refused. See orchestrator/semantics.py.
* ``prose``     - an opt-in model check for what no deterministic rule sees: a wrong
                  word, a misattributed quote, a false claim with no number. Only a
                  readable "pass" passes; anything else is not verified.

Verifiers receive the worker's result as *untrusted input* and are expected to
recompute or re-derive the property they check. Worker-supplied "evidence" is
recorded for the audit trail but never treated as proof.

A verifier must not raise; the engine converts any exception or timeout into a
failed verification with a reason, so a broken verifier can never turn into a
false success.
"""
import json
import os
import shutil
import subprocess
import tempfile
import threading
import time

from . import models, semantics

_TAIL = 4000


def _tail(text, n=_TAIL):
    if not isinstance(text, str):
        text = str(text)
    return text if len(text) <= n else "..." + text[-n:]


class VerificationContext:
    __slots__ = ("spec", "payload", "result", "evidence", "workdir", "attempt",
                 "worker_id", "task_id", "assignment_id", "clock", "timeout", "digest",
                 "cancel")

    def __init__(self, spec, payload, result, evidence=None, workdir=None, attempt=1,
                 worker_id=None, task_id=None, assignment_id=None, clock=time.time,
                 timeout=10.0, digest=None):
        self.spec = spec
        self.payload = payload
        self.result = result
        self.evidence = evidence or {}
        self.workdir = workdir
        self.attempt = attempt
        self.worker_id = worker_id
        self.task_id = task_id
        self.assignment_id = assignment_id
        self.clock = clock
        self.timeout = timeout
        self.digest = digest
        self.cancel = None  # set by the engine: an Event that fires when the
                            # engine stops waiting, so a cooperative verifier can bail


class Verifier:
    name = "base"
    # A stoppable verifier can be interrupted when it overruns (e.g. a separate
    # process that can be killed), so the engine runs it inline instead of in a
    # helper thread that could linger after the timeout.
    stoppable = False

    def verify(self, ctx):
        raise NotImplementedError


class AcceptVerifier(Verifier):
    name = "accept"

    def verify(self, ctx):
        if ctx.result is None:
            return models.VerificationResult(False, ["no result produced"], verifier=self.name)
        try:
            json.dumps(ctx.result, sort_keys=True, allow_nan=False)
        except (TypeError, ValueError) as e:
            # A result that cannot be stored or serialised as JSON must never be
            # accepted: the completion record and the audit trail could not hold it.
            return models.VerificationResult(
                False, ["result is not JSON-serialisable: %s" % (e,)], verifier=self.name)
        return models.VerificationResult(True, ["result present"], verifier=self.name)


class SchemaVerifier(Verifier):
    """acceptance = {"verifier": "schema", "required": ["sum"], "types": {"sum": "number"}}"""

    name = "schema"
    _TYPES = {
        "number": (int, float), "int": (int,), "str": (str,), "bool": (bool,),
        "list": (list,), "dict": (dict,), "null": (type(None),),
    }

    def __init__(self, required=(), types=None):
        self.required = list(required)
        self.types = dict(types or {})

    def verify(self, ctx):
        reasons = []
        r = ctx.result
        if not isinstance(r, dict):
            return models.VerificationResult(
                False, ["result is %s, expected an object" % type(r).__name__], verifier=self.name)
        for key in self.required:
            if key not in r:
                reasons.append("missing required key %r" % (key,))
        for key, tname in self.types.items():
            if key not in r:
                continue
            allowed = self._TYPES.get(tname)
            if allowed is None:
                # Say what is accepted: a spec author who writes "string" otherwise
                # cannot tell from the error that the name it wants is "str".
                reasons.append("unknown expected type %r for %r; accepted types: %s"
                               % (tname, key, ", ".join(sorted(self._TYPES))))
                continue
            v = r[key]
            if isinstance(v, bool) and tname in ("number", "int"):
                reasons.append("%r is bool, expected %s" % (key, tname))
                continue
            if not isinstance(v, allowed):
                reasons.append("%r is %s, expected %s" % (key, type(v).__name__, tname))
        return models.VerificationResult(not reasons, reasons or ["schema satisfied"],
                                         verifier=self.name)


class CallableVerifier(Verifier):
    """Wraps an operator-supplied function: fn(ctx) -> bool | (bool, [reasons]) | VerificationResult."""

    name = "callable"

    def __init__(self, fn, name="callable"):
        if not callable(fn):
            raise TypeError("verifier function must be callable")
        self.fn = fn
        self.name = name

    def verify(self, ctx):
        out = self.fn(ctx)
        if isinstance(out, models.VerificationResult):
            out.verifier = out.verifier or self.name
            return out
        if isinstance(out, tuple) and len(out) == 2:
            return models.VerificationResult(bool(out[0]), list(out[1]), verifier=self.name)
        return models.VerificationResult(bool(out), [] if out else ["verifier returned false"],
                                         verifier=self.name)


# A verification command is a program, not a shell: it gets the interpreter
# basics and nothing else. It must not inherit the operator's secrets, cloud
# credentials or HOME just because the orchestrator happens to hold them.
VERIFIER_ENV_ALLOW = ("PATH", "LANG", "LC_ALL", "TZ", "TMPDIR", "PYTHONPATH",
                      "PYTHONHASHSEED")


class CommandVerifier(Verifier):
    """Runs an independent program. Exit code 0 = pass.

    argv is appended with the path of a JSON input file:
        {"task_id","attempt","worker_id","payload","result","digest"}
    The program's own output (stdout/stderr tail, exit code) becomes evidence.
    """

    name = "command"
    stoppable = True  # a timed-out subprocess is killed, nothing lingers

    def __init__(self, argv, timeout=30.0, cwd=None, env=None):
        if not argv or isinstance(argv, str):
            raise ValueError("argv must be a non-empty list")
        self.argv = [str(a) for a in argv]
        self.timeout = float(timeout)
        self.cwd = cwd
        self.env = env

    def verify(self, ctx):
        d = ctx.workdir or tempfile.mkdtemp(prefix="orch-verify-")
        inp = os.path.join(d, "verify-input-%s.json" % (ctx.attempt,))
        with open(inp, "w") as f:
            json.dump({"task_id": ctx.task_id, "attempt": ctx.attempt,
                       "worker_id": ctx.worker_id, "payload": ctx.payload,
                       "result": ctx.result, "digest": ctx.digest}, f, sort_keys=True, default=str)
        if self.env is None:
            env = {k: os.environ[k] for k in VERIFIER_ENV_ALLOW if k in os.environ}
        else:
            env = dict(self.env)
        env["ORCH_VERIFY_INPUT"] = inp
        started = time.time()
        try:
            p = subprocess.run(self.argv + [inp], cwd=self.cwd or d, env=env,
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                               timeout=self.timeout)
        except subprocess.TimeoutExpired as e:
            return models.VerificationResult(
                False, ["verification command timed out after %ss" % self.timeout],
                evidence={"timeout": self.timeout, "argv": self.argv,
                          "stdout": _tail((e.stdout or b"").decode("utf-8", "replace") if isinstance(e.stdout, bytes) else e.stdout),
                          "stderr": _tail((e.stderr or b"").decode("utf-8", "replace") if isinstance(e.stderr, bytes) else e.stderr)},
                verifier=self.name)
        except OSError as e:
            return models.VerificationResult(
                False, ["verification command could not run: %r" % (e,)],
                evidence={"argv": self.argv}, verifier=self.name)
        out = p.stdout.decode("utf-8", "replace")
        err = p.stderr.decode("utf-8", "replace")
        ev = {"argv": self.argv, "exit_code": p.returncode, "stdout": _tail(out),
              "stderr": _tail(err), "duration": round(time.time() - started, 4)}
        if p.returncode == 0:
            return models.VerificationResult(True, ["verification command passed"], ev, self.name)
        return models.VerificationResult(
            False, ["verification command exited %d" % p.returncode], ev, self.name)


class SemanticVerifier(Verifier):
    """Checks what the answer means, per task type.

    acceptance = {"verifier": "semantic", "kind": "arithmetic" | "reference" | "claims" | "none",
                  "expression": "17*23",          # optional: the expression to recompute
                  "facts": {"Berlin Wall fell": "1989"}}   # for reference and claims

    The value is checked, not the spelling: "391", "391.0" and "1,000" against
    "1000" all agree, and a value that does not follow from the task does not.
    The kind is part of the task type, so a task that needs no deep check says so
    ("none") instead of passing as if something had checked it.
    """

    name = "semantic"

    def __init__(self, kind="arithmetic", facts=None, expression=None, tolerance=1e-9):
        k = str(kind or "").strip().lower()
        if k not in semantics.KINDS:
            raise ValueError("unknown semantic kind %r (accepted: %s)"
                             % (kind, ", ".join(semantics.KINDS)))
        if facts is not None and not isinstance(facts, dict):
            raise ValueError("semantic facts must be a dict of name -> value")
        self.kind = k
        self.facts = dict(facts or {})
        self.expression = expression
        self.tolerance = float(tolerance)

    def verify(self, ctx):
        text = _answer_text(ctx.result)
        if self.kind == "none":
            return models.VerificationResult(
                True, ["task type %r needs no semantic check" % (self.kind,)],
                {"kind": self.kind}, verifier=self.name)
        if self.kind == "arithmetic":
            passed, reasons = semantics.check_arithmetic(
                ctx.payload, text, self.expression, self.tolerance)
        elif self.kind == "reference":
            passed, reasons = semantics.check_reference(text, self.facts, tolerance=self.tolerance)
        else:  # claims
            passed, reasons = semantics.check_claims(text, ctx.payload, self.facts, self.tolerance)
        return models.VerificationResult(passed, reasons,
                                         {"kind": self.kind, "expression": self.expression,
                                          "facts": sorted(self.facts) if self.facts else []},
                                         verifier=self.name)


def _answer_text(result):
    """The prose a semantic verifier reads: the answer field when there is one, else
    the result itself as text. A result with no answer field is not an answer."""
    if isinstance(result, dict):
        for key in ("answer", "result", "text", "output"):
            if key in result:
                return result[key] if isinstance(result[key], str) else json.dumps(result[key], default=str)
        return json.dumps(result, default=str, sort_keys=True)
    if result is None:
        return ""
    return result if isinstance(result, str) else str(result)


PROSE_PROMPT = """You are checking one answer against the task it answers.

TASK PAYLOAD:
%s

ANSWER:
%s

Decide whether the answer asserts anything false, anything attributed to the wrong
source, or anything the payload does not support. Judge meaning, not style. A
number that is wrong counts; a wording you would have written differently does not.

Reply with one JSON object and nothing else:
{"verdict": "pass", "defects": []}
or
{"verdict": "fail", "defects": ["<what is wrong, in one line>", ...]}
"""


class ProseVerifier(Verifier):
    """A model-backed check for what a deterministic check cannot see: a wrong word,
    a misattributed quote, a false claim with no number in it.

    Opt-in twice over: the engine registers it only when the operator supplies a
    client, and it runs only for a spec whose acceptance names it. A normal run
    spends no model quota.

    The rule that matters: only an explicit, readable "pass" passes. A provider
    error, a quota refusal, a timeout, an empty reply or a reply that is not the
    agreed JSON all produce a failed verification that says it did not run. There
    is no path from "we could not check" to "it passed".
    """

    name = "prose"
    stoppable = False

    def __init__(self, client, max_chars=4000, timeout=None):
        self.client = client
        self.max_chars = int(max_chars)
        self.timeout = timeout

    def verify(self, ctx):
        payload = str(ctx.payload if ctx.payload is not None else "")[:self.max_chars]
        answer = _answer_text(ctx.result)[:self.max_chars]
        if not answer.strip():
            return models.VerificationResult(
                False, ["the prose check had no answer to read"],
                {"kind": "prose"}, verifier=self.name)
        prompt = PROSE_PROMPT % (payload, answer)
        started = time.time()
        try:
            reply = self.client.generate(prompt, timeout=self.timeout)
        except BaseException as e:  # a provider failure is never a pass
            return models.VerificationResult(
                False, ["the prose check did not run: %s" % (str(e)[:200] or type(e).__name__,)],
                {"kind": "prose", "error": repr(e)[:400],
                 "duration": round(time.time() - started, 4)}, verifier=self.name)
        verdict, defects, raw = _parse_prose_verdict(reply)
        ev = {"kind": "prose", "verdict": verdict, "reply": (raw or "")[:400],
              "duration": round(time.time() - started, 4)}
        if verdict == "pass":
            return models.VerificationResult(True, ["the prose check found nothing false"], ev,
                                             verifier=self.name)
        if verdict == "fail":
            return models.VerificationResult(False, defects or ["the prose check rejected the answer"],
                                             ev, verifier=self.name)
        return models.VerificationResult(
            False, ["the prose check's reply could not be read as a verdict, so the answer "
                    "is not verified"], ev, verifier=self.name)


def _parse_prose_verdict(reply):
    """(verdict, defects, raw). verdict is 'pass', 'fail' or None when unreadable."""
    raw = reply if isinstance(reply, str) else json.dumps(reply, default=str)
    if not isinstance(raw, str) or not raw.strip():
        return None, [], ""
    doc = None
    start, end = raw.find("{"), raw.rfind("}")
    if start != -1 and end > start:
        try:
            doc = json.loads(raw[start:end + 1])
        except ValueError:
            doc = None
    if not isinstance(doc, dict):
        return None, [], raw
    verdict = str(doc.get("verdict") or "").strip().lower()
    defects = doc.get("defects")
    if not isinstance(defects, list):
        defects = []
    defects = [str(d) for d in defects if str(d).strip()]
    if verdict in ("pass", "accept", "accepted", "ok"):
        return "pass", [], raw
    if verdict in ("fail", "reject", "rejected", "failed"):
        return "fail", defects or ["the prose check rejected the answer"], raw
    return None, [], raw


class VerificationEngine:
    def __init__(self, default="accept", timeout=30.0, max_lingering=16,
                 allow_spec_command=False, prose_client=None):
        # A task spec is untrusted input: it arrives through the queue, the API and
        # anything else that can submit work. Letting it name a program to run turned
        # every submission into code execution with the orchestrator's privileges, so
        # a command verifier must be registered here by the operator and referred to
        # by name. allow_spec_command restores the old inline form for an operator who
        # has decided that every submitter of this database is trusted.
        self.allow_spec_command = bool(allow_spec_command)
        self.timeout = float(timeout)
        self.max_lingering = int(max_lingering)
        self._verifiers = {}
        self._lingering = set()  # verifier threads that outlived their timeout
        self.register(AcceptVerifier())
        # The model-backed prose check is off unless the operator supplies a client.
        # A spec that asks for it without one fails the verification: it never
        # quietly passes because the check could not run.
        self.prose_client = prose_client
        if prose_client is not None:
            self.register(ProseVerifier(prose_client))
        self.default = default
        if default not in self._verifiers:
            raise ValueError("unknown default verifier %r" % (default,))

    def register(self, verifier):
        self._verifiers[verifier.name] = verifier
        return verifier

    def register_callable(self, name, fn):
        return self.register(CallableVerifier(fn, name=name))

    def get(self, name):
        v = self._verifiers.get(name)
        if v is None:
            raise ValueError("unknown verifier %r (registered: %s)"
                             % (name, sorted(self._verifiers)))
        return v

    def verifier_for(self, spec):
        acc = spec.acceptance
        if acc is None:
            return self.get(self.default)
        if not isinstance(acc, dict):
            raise ValueError("acceptance must be a dict")
        if "verifier" in acc:
            name = acc["verifier"]
            if name == "schema":
                return SchemaVerifier(acc.get("required", ()), acc.get("types"))
            if name == "command":
                # Naming the registered verifier is the trusted path; supplying argv in
                # the spec is the untrusted one.
                argv = acc.get("argv")
                if not argv:
                    return self.get("command")
                if not self.allow_spec_command:
                    raise ValueError(
                        "acceptance.verifier='command' with inline argv is refused: a task spec "
                        "may not name the program that verifies it. Register the command "
                        "verifier on the engine (or pass --verifier-command) and refer to it by "
                        "name, or start the orchestrator with allow_spec_command_verifier=True.")
                return CommandVerifier(argv, acc.get("timeout", self.timeout),
                                       acc.get("cwd"))
            if name == "callable":
                return self.get(acc.get("name"))
            if name == "semantic":
                # Deterministic and side-effect free, so a spec may choose its kind and
                # its reference facts the same way it chooses required keys.
                return SemanticVerifier(acc.get("kind", "arithmetic"), acc.get("facts"),
                                        acc.get("expression"), acc.get("tolerance", 1e-9))
            return self.get(name)
        if "name" in acc and "required" not in acc and "types" not in acc:
            return self.get(acc["name"])
        return SchemaVerifier(acc.get("required", ()), acc.get("types"))

    def verify(self, ctx):
        """Never raises: any verifier failure becomes a failed verification.

        Stoppable verifiers (command) run inline: their own timeout kills the
        child process, so nothing keeps running in the background. Untrusted
        in-process verifiers run in a helper thread with a timeout; a thread
        that ignores its timeout cannot be killed in Python, so the engine
        bounds their accumulation: once max_lingering timed-out threads are
        still alive, new verifications are refused instead of spawning more.
        """
        started = time.time()
        try:
            verifier = self.verifier_for(ctx.spec)
        except Exception as e:
            return models.VerificationResult(False, ["verifier unavailable: %r" % (e,)],
                                             {"error": repr(e)}, verifier="none")
        vname = getattr(verifier, "name", "?")
        if getattr(verifier, "stoppable", False):
            try:
                res = verifier.verify(ctx)
            except BaseException as e:  # a broken verifier must not fake success
                return models.VerificationResult(
                    False, ["verifier raised %r" % (e,)], {"error": repr(e)}, verifier=vname)
            return self._finish(res, started, vname)

        self._lingering = {t for t in self._lingering if t.is_alive()}
        if len(self._lingering) >= self.max_lingering:
            return models.VerificationResult(
                False, ["verification refused: %d verifier threads still running past "
                        "their timeout" % len(self._lingering)],
                {"lingering": len(self._lingering), "max_lingering": self.max_lingering},
                verifier=vname)
        box = {}
        cancel = threading.Event()
        ctx.cancel = cancel

        def run():
            try:
                box["result"] = verifier.verify(ctx)
            except BaseException as e:  # a broken verifier must not fake success
                box["error"] = e

        t = threading.Thread(target=run, name="verify-%s" % ctx.task_id, daemon=True)
        t.start()
        t.join(self.timeout)
        if t.is_alive():
            cancel.set()  # cooperative verifiers can notice and stop
            self._lingering.add(t)
            return models.VerificationResult(
                False, ["verifier timed out after %ss" % self.timeout],
                {"timeout": self.timeout, "verifier": vname},
                verifier=vname)
        if "error" in box:
            return models.VerificationResult(
                False, ["verifier raised %r" % (box["error"],)],
                {"error": repr(box["error"])}, verifier=vname)
        return self._finish(box.get("result"), started, vname)

    def _finish(self, res, started, vname):
        if not isinstance(res, models.VerificationResult):
            return models.VerificationResult(
                False, ["verifier returned %r" % (res,)], {}, verifier=vname)
        res.evidence = dict(res.evidence or {})
        res.evidence.setdefault("duration", round(time.time() - started, 4))
        return res


def scratch_dir(prefix="orch-verify-"):
    d = tempfile.mkdtemp(prefix=prefix)
    return d
