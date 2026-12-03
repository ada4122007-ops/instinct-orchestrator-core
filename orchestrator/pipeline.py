"""Multi-agent pipeline: planner -> worker steps -> assemble -> reviewer.

    result = Pipeline(client).run("Explain X and give two examples")

Every role call is a task in a real Orchestrator (ThreadRunner + ModelWorker) and
passes through the existing verification engine using the role verifiers in
roles.py, so a role's output is only used if an independent check accepted it.

Bounds (all enforced, all reported honestly):
    max_steps      plan longer than this is rejected by the planner verifier
    max_seconds    total wall-clock; exceeding it fails with failure_kind limit_exceeded
    max_calls      total model calls INCLUDING retries; exceeding it likewise
    max_attempts   attempts per role call (orchestrator retry policy)
A failed step fails the pipeline with that step's failure kind. The reviewer may
reject once: the LAST step is re-run with the reviewer's reasons and the result is
reviewed again. A second rejection fails the pipeline with kind review_rejected.

Assembling is deterministic, not another model call: the planner is told the last
step produces the final answer, so the final answer is that step's output; every
step's output and verification is kept in the result for the audit trail.

run() never raises for model/step problems; it returns a dict:
    {"status": "completed"|"failed", "mode": "pipeline", "answer": str|None,
     "plan": [...], "steps": [...], "planner": {...}, "reviews": [...],
     "model_calls": int, "seconds": float,
     "failure_kind": str|None, "failed_stage": str|None, "error": str|None}
"""
import json
import os
import shutil
import tempfile
import threading
import time

from .agent import ModelWorker
from .modelclient import ModelError, ModelTimeout, model_label
from .orchestrator import Orchestrator
from .policy import RetryPolicy
from .roles import (ROLES, PLANNER, WORKER, REVIEWER, REVIEWER_REPAIR, REVIEW_PATHS, HARD_MAX_STEPS,
                    register_all, interpret_review,
                    normalize_answer)
from .verification import VerificationEngine
from .workers import ThreadRunner

MAX_CONTEXT_CHARS = 3000


class LimitExceeded(Exception):
    def __init__(self, what, detail):
        super().__init__(detail)
        self.what = what


class Budget:
    """Shared by every client in one pipeline run: total call count, call cap, deadline."""

    def __init__(self, max_calls, deadline, clock):
        self.max_calls = max_calls
        self.deadline = deadline
        self.clock = clock
        self.calls = 0
        self.cap_hit = None
        self.lock = threading.Lock()


class CountingClient:
    """Wraps a ModelClient: counts every call against the shared Budget."""

    def __init__(self, inner, budget):
        self.inner = inner
        self.name = inner.name
        self.model = getattr(inner, "model", None)
        self.budget = budget

    def last_call(self):
        f = getattr(self.inner, "last_call", None)
        return f() if callable(f) else None

    def generate(self, prompt, *, timeout=None):
        b = self.budget
        with b.lock:
            if b.calls >= b.max_calls:
                b.cap_hit = "model_calls"
                raise ModelError("model call cap of %d reached" % b.max_calls, kind="permanent")
            remaining = b.deadline - b.clock()
            if remaining <= 0:
                b.cap_hit = "time"
                raise ModelError("pipeline time limit reached", kind="permanent")
            b.calls += 1
        budget = remaining if timeout is None else min(timeout, remaining)
        return self.inner.generate(prompt, timeout=max(0.1, budget))


def _clip(text, n=MAX_CONTEXT_CHARS):
    text = str(text)
    return text if len(text) <= n else text[:n] + " ...[clipped]"


class Pipeline:
    def __init__(self, client, *, reviewer_client=None, max_steps=5, max_seconds=300.0, max_calls=16, step_timeout=60.0,
                 max_attempts=2, retry_base=0.5, clock=time.monotonic):
        if not 1 <= int(max_steps) <= HARD_MAX_STEPS:
            raise ValueError("max_steps must be between 1 and %d" % HARD_MAX_STEPS)
        if max_seconds <= 0 or max_calls < 1 or step_timeout <= 0 or max_attempts < 1:
            raise ValueError("limits must be positive")
        self.client = client
        self.reviewer_client = reviewer_client
        self.max_steps = int(max_steps)
        self.max_seconds = float(max_seconds)
        self.max_calls = int(max_calls)
        self.step_timeout = float(step_timeout)
        self.max_attempts = int(max_attempts)
        self.retry_base = float(retry_base)
        self.clock = clock

    # ------------------------------------------------------------------
    def run(self, request):
        started = self.clock()
        self.deadline = started + self.max_seconds
        self.budget = Budget(self.max_calls, self.deadline, self.clock)
        self.counting = self.budget
        self.out = {"status": "failed", "mode": "pipeline", "answer": None, "plan": [], "steps": [],
                    "planner": None, "reviews": [], "models_used": [], "fallbacks": [], "model_calls": 0, "seconds": 0.0,
                    "failure_kind": None, "failed_stage": None, "error": None,
                    # "completed" means an answer exists. "verified" means something
                    # checked it: only a reviewer verdict that parsed is a verification.
                    "verified": False}
        if not isinstance(request, str) or not request.strip():
            self._fail("request", "invalid_input", "request must be a non-empty string")
            return self._finish(started)
        tmp = tempfile.mkdtemp(prefix="orch-pipe-")
        self.orch = None
        try:
            self._open(tmp)
            self._execute(request)
        except LimitExceeded as e:
            self._fail(self.out["failed_stage"] or "pipeline", "limit_exceeded", "%s: %s" % (e.what, e))
        finally:
            if self.orch is not None:
                try:
                    self.orch.close(graceful=False)
                except Exception:
                    pass
            shutil.rmtree(tmp, ignore_errors=True)
        return self._finish(started)

    def _finish(self, started):
        self.out["model_calls"] = self.budget.calls
        self.out["seconds"] = round(self.clock() - started, 2)
        return self.out

    def _fail(self, stage, kind, error):
        self.out["status"] = "failed"
        self.out["failed_stage"] = stage
        self.out["failure_kind"] = kind
        self.out["error"] = str(error)[:1000]

    def _open(self, tmp):
        engine = VerificationEngine(timeout=10.0)
        register_all(engine)
        self.orch = Orchestrator(
            os.path.join(tmp, "state.db"), lease_seconds=max(30.0, self.step_timeout + 10.0),
            max_inflight=1, aging_interval=0, workdir=os.path.join(tmp, "work"),
            poll_interval=0.01, retry_policy=RetryPolicy(base=self.retry_base, factor=2.0, max_delay=5.0),
            verification=engine)
        self.orch.start()
        self.orch.register_worker("agent-0", capabilities=["llm"], max_concurrency=1,
                                  runner=ThreadRunner(ModelWorker(CountingClient(self.client, self.budget))))
        if self.reviewer_client is not None:
            self.orch.register_worker("agent-review", capabilities=["review"], max_concurrency=1,
                                      runner=ThreadRunner(ModelWorker(
                                          CountingClient(self.reviewer_client, self.budget))))

    # ------------------------------------------------------------------
    def _call(self, task_id, role, body, extra=None):
        """One role call through the orchestrator. Returns a dict with status completed/failed."""
        remaining = self.deadline - self.clock()
        if remaining <= 0:
            raise LimitExceeded("time", "the %.0fs pipeline time limit was reached" % self.max_seconds)
        payload = {"prompt": role.prompt(body), "role": role.name}
        payload.update(extra or {})
        t0 = self.clock()
        needs = ["review"] if (role.name == "reviewer" and self.reviewer_client is not None) else ["llm"]
        self.orch.submit(payload, task_id=task_id, requires=needs,
                         acceptance={"verifier": "callable", "name": role.verifier_name},
                         attempt_timeout=min(self.step_timeout, remaining),
                         max_attempts=self.max_attempts)
        while True:
            self.orch.tick()
            row = self.orch.core.get(task_id)
            if row["status"] in ("completed", "failed"):
                break
            if self.clock() >= self.deadline:
                raise LimitExceeded("time", "the %.0fs pipeline time limit was reached" % self.max_seconds)
            time.sleep(0.01)
        res = {"task_id": task_id, "role": role.name, "attempts": row["attempts"],
               "seconds": round(self.clock() - t0, 2)}
        if row["status"] == "completed":
            r = json.loads(row["result"])
            v = r.get("verification") or {}
            outv = (r.get("output") or {}).get("answer")
            if isinstance(outv, (int, float)) and not isinstance(outv, bool):
                outv = str(outv)
            if role.name != "reviewer" and isinstance(outv, str):
                outv = normalize_answer(outv)
            full = r.get("output") or {}
            res.update(model_used=full.get("model_used"), provider_used=full.get("provider_used"), fallbacks=full.get("fallbacks"),
                       parsed=full.get("parsed"), raw_text=full.get("raw_text"))
            mu = full.get("model_used")
            if mu:
                mu = model_label(full.get("provider_used"), mu)
            if mu and mu not in self.out["models_used"]:
                self.out["models_used"].append(mu)
            for fb in full.get("fallbacks") or []:
                self.out["fallbacks"].append(dict(fb, stage=task_id))
            res.update(status="completed", output=outv,
                       verification={"verifier": v.get("verifier"), "passed": bool(v.get("passed")),
                                     "reasons": v.get("reasons")})
        else:
            meta = self.orch.store.get_task(task_id) or {}
            kind = meta.get("last_failure_kind") or "retryable"
            if self.budget.cap_hit:
                raise LimitExceeded(self.budget.cap_hit, "the %s cap stopped %s"
                                    % ("model call" if self.budget.cap_hit == "model_calls" else "time",
                                       task_id))
            res.update(status="failed", failure_kind=kind, error=row["error"],
                       verification={"verifier": role.verifier_name, "passed": False,
                                     "reasons": [row["error"]]})
        return res

    def _step_body(self, request, plan, done, step, feedback=None):
        lines = ["ORIGINAL REQUEST:\n" + _clip(request, 6000), "", "PLAN:"]
        lines += ["%d. [%s] %s" % (i + 1, s["id"], s["task"]) for i, s in enumerate(plan)]
        if done:
            lines += ["", "RESULTS SO FAR:"]
            lines += ["[%s] %s" % (d["id"], _clip(d["output"])) for d in done]
        lines += ["", "YOUR STEP [%s]:\n%s" % (step["id"], step["task"])]
        if step is plan[-1]:
            lines.append("This is the last step: write the final answer to the original request.")
        if feedback:
            lines += ["", "A reviewer rejected your previous attempt for these reasons. Fix them:"]
            lines += ["- " + _clip(r, 500) for r in feedback]
        return "\n".join(lines)

    def _execute(self, request):
        out = self.out
        # 1. planner
        body = "ORIGINAL REQUEST:\n%s\n\nUse at most %d steps." % (_clip(request, 6000), self.max_steps)
        p = self._call("planner", PLANNER, body, {"max_steps": self.max_steps})
        out["planner"] = {k: p[k] for k in ("status", "attempts", "seconds", "verification")}
        out["planner"]["model_used"] = p.get("model_used")
        if p["status"] != "completed":
            return self._fail("planner", p["failure_kind"], p["error"])
        plan = [{"id": s["id"], "task": s["task"].strip()} for s in p["output"]["steps"]]
        out["plan"] = plan
        # 2. steps, in order
        done = []
        for i, step in enumerate(plan):
            # The body carries the model's JSON contract; step_task carries the step
            # itself, so a worker that is a CLI agent (which cannot answer in that
            # contract) still knows what it was asked to do.
            r = self._call("step-%d" % (i + 1), WORKER, self._step_body(request, plan, done, step),
                           {"step_task": step["task"], "step_id": step["id"], "step_index": i})
            rec = {"id": step["id"], "task": step["task"], "status": r["status"],
                   "attempts": r["attempts"], "seconds": r["seconds"], "verification": r["verification"],
                   "model_used": r.get("model_used")}
            out["steps"].append(rec)
            if r["status"] != "completed":
                return self._fail("step:" + step["id"], r["failure_kind"], r["error"])
            rec["output"] = r["output"]
            done.append({"id": step["id"], "output": r["output"]})
        # 3. assemble: the last step is the final answer
        final = done[-1]["output"]
        # 4. reviewer: a rejection counts only with a specific, checkable defect; one retry
        for round_no in (1, 2):
            rv, path = self._review(round_no, request, plan, done, final)
            if rv["status"] != "completed":
                return self._fail("reviewer", rv["failure_kind"], rv["error"])
            if path == "unstructured":
                # An unparsable verdict used to count as accept, which made "verified"
                # mean "a reviewer was asked". Nothing was checked, so the answer is not
                # verified and must not be published: fail instead of closing the issue.
                review = {"round": round_no, "verdict": "unverified", "defects": [],
                          "reasons": ["reviewer did not return a structured verdict even after "
                                      "one repair call; nothing was checked"],
                          "note": "unverified: an unparsable reviewer verdict no longer "
                                  "counts as accept",
                          "parse_path": path, "verification": rv["verification"],
                          "model_used": (model_label(rv.get("provider_used"), rv.get("model_used"))
                                         if rv.get("model_used") else None),
                          "raw_reply": (rv.get("raw_text") or "")[:600]}
                out["reviews"].append(review)
                if review["model_used"] and review["model_used"] not in out["models_used"]:
                    out["models_used"].append(review["model_used"])
                return self._fail("reviewer", "review_unverified",
                                  "reviewer did not return a structured verdict even after one "
                                  "repair call; the answer is not verified and was not published")
            else:
                verdict = interpret_review(rv["output"], final)
            review = {"round": round_no, "verdict": verdict["verdict"], "defects": verdict["defects"],
                      "reasons": ["%s: %s (quote: %s)" % (d["code"], d["reason"], d["quote"])
                                  for d in verdict["defects"]],
                      "note": verdict["note"], "parse_path": path, "verification": rv["verification"],
                      "model_used": (model_label(rv.get("provider_used"), rv.get("model_used"))
                                     if rv.get("model_used") else None),
                      "raw_reply": (rv.get("raw_text") or "")[:600]}
            out["reviews"].append(review)
            if review["model_used"] and review["model_used"] not in out["models_used"]:
                out["models_used"].append(review["model_used"])
            if verdict["verdict"] == "accept":
                out["status"] = "completed"
                out["verified"] = True
                out["answer"] = final
                out["failure_kind"] = out["failed_stage"] = out["error"] = None
                return
            if round_no == 2:
                return self._fail("reviewer", "review_rejected",
                                  "reviewer rejected the result twice: " + "; ".join(review["reasons"]))
            last = plan[-1]
            r = self._call("step-%d-retry" % len(plan), WORKER,
                           self._step_body(request, plan, done[:-1], last, feedback=review["reasons"]))
            rec = {"id": last["id"] + " (retry after review)", "task": last["task"],
                   "status": r["status"], "attempts": r["attempts"], "seconds": r["seconds"],
                   "verification": r["verification"]}
            out["steps"].append(rec)
            if r["status"] != "completed":
                return self._fail("step:" + last["id"] + ":retry", r["failure_kind"], r["error"])
            rec["output"] = r["output"]
            done[-1] = {"id": last["id"], "output": r["output"]}
            final = r["output"]

    def _review(self, round_no, request, plan, done, final):
        """One review: first call, and at most ONE repair call if the verdict was not structured.
        Returns (call_result, path) with path first | repair | unstructured."""
        body = self._review_body(request, plan, done, final)
        rv = self._call("review-%d" % round_no, REVIEWER, body, {"lenient_reply": True})
        if rv["status"] != "completed":
            return rv, None
        if rv.get("parsed"):
            REVIEW_PATHS["first"] += 1
            return rv, "first"
        bad = rv.get("raw_text") or ""
        fix = ("YOUR PREVIOUS REPLY (not usable):\n" + _clip(bad, 1500) + "\n\nNow do the review again. "
               "Required reply shape and examples are above.\n\n" + body)
        rv2 = self._call("review-%d-repair" % round_no, REVIEWER_REPAIR, fix, {"lenient_reply": True})
        if rv2["status"] != "completed":
            return rv2, None
        if rv2.get("parsed"):
            REVIEW_PATHS["repair"] += 1
            return rv2, "repair"
        REVIEW_PATHS["unstructured"] += 1
        rv2["raw_text"] = (rv2.get("raw_text") or "") or bad
        return rv2, "unstructured"

    def _review_body(self, request, plan, done, final):
        lines = ["ORIGINAL REQUEST:\n" + _clip(request, 6000), "", "STEPS TAKEN:"]
        lines += ["%d. [%s] %s" % (i + 1, s["id"], s["task"]) for i, s in enumerate(plan)]
        lines += ["", "FINAL ANSWER:\n" + _clip(final, 12000)]
        return "\n".join(lines)
