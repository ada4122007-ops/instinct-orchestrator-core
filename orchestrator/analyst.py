"""Opt-in analyst: a second, independent model read of an answer.

Off by default. When the service config enables it, a task can name the "analyst"
verifier; that verifier asks the model to check the answer against the request and
passes only when the call actually ran and the model said the answer holds.

Failure semantics, which are the whole point of this module: a disabled analyst, a
missing key or a refused credential is "did_not_run"; an exhausted quota, a
timeout, a malformed provider reply or an unparsable verdict is "not_verified".
Neither is ever reported as a pass.
"""
import json

from .modelclient import (MalformedModelOutput, ModelAPIError, ModelAuthError,
                          ModelTimeout)

STATUS_OK = "ok"
STATUS_NOT_VERIFIED = "not_verified"
STATUS_DID_NOT_RUN = "did_not_run"

VERDICTS = ("ok", "concerns")

INSTRUCTION = (
    "You are the analyst. You are given a request and the answer produced for it. "
    "Decide whether the answer addresses the request: it must not contradict the "
    "request, must not claim work that its own text shows was not done, and must not "
    "present an invented value as a result. You cannot run code or read files, so do "
    "NOT raise a concern merely because you cannot independently verify a value the "
    "answer reports; that is not a defect in the answer. Raise a concern only when you "
    "can point at a specific defect in the answer's own text, and never for style."
)

CONTRACT = ('Reply as a JSON object {"verdict": "ok" or "concerns", "concerns": ["..."], '
            '"summary": "..."} and nothing else.')


def _strip_fences(text):
    t = (text or "").strip()
    if t.startswith("```"):
        t = t.split("\n", 1)[1] if "\n" in t else t
        if t.endswith("```"):
            t = t[:-3]
        t = t.strip()
    return t


def parse_verdict(text):
    """Return (verdict, concerns, summary) or raise ValueError when it does not parse."""
    doc = json.loads(_strip_fences(text))
    if not isinstance(doc, dict):
        raise ValueError("analyst reply is not a JSON object")
    verdict = doc.get("verdict")
    if verdict not in VERDICTS:
        raise ValueError("analyst verdict %r is not one of %s" % (verdict, list(VERDICTS)))
    concerns = doc.get("concerns") or []
    if not isinstance(concerns, list) or not all(isinstance(c, str) for c in concerns):
        raise ValueError("analyst concerns must be a list of strings")
    summary = doc.get("summary")
    if summary is not None and not isinstance(summary, str):
        raise ValueError("analyst summary must be a string")
    return verdict, [c.strip() for c in concerns if c.strip()], (summary or "").strip()


class Analyst:
    """One bounded model call. Never raises for a model problem; reports it instead."""

    def __init__(self, client, *, enabled=False, timeout=45.0):
        self.client = client
        self.enabled = bool(enabled)
        self.timeout = float(timeout)

    def _result(self, status, *, verdict=None, concerns=None, summary="", reasons=None,
                model=None, provider=None):
        return {"status": status, "verdict": verdict, "concerns": concerns or [],
                "summary": summary, "reasons": reasons or [],
                "model": model, "provider": provider}

    def analyze(self, request, answer, context=None):
        if not self.enabled:
            return self._result(STATUS_DID_NOT_RUN,
                                reasons=["the analyst is opt-in and is not enabled"])
        if self.client is None:
            return self._result(STATUS_DID_NOT_RUN,
                                reasons=["no model client configured for the analyst"])
        body = ["REQUEST:\n%s" % (request or "")[:4000],
                "", "ANSWER:\n%s" % (answer or "")[:6000]]
        if context:
            body += ["", "CONTEXT:\n%s" % str(context)[:2000]]
        prompt = "\n".join([INSTRUCTION, "", CONTRACT, "", *body])
        try:
            text = self.client.generate(prompt, timeout=self.timeout)
        except ModelAuthError as e:
            return self._result(STATUS_DID_NOT_RUN,
                                reasons=["no usable credentials: %s" % str(e)[:200]])
        except ModelAPIError as e:
            status = getattr(e, "status", None)
            kind = "quota exhausted" if status == 429 else "provider error"
            return self._result(STATUS_NOT_VERIFIED,
                                reasons=["%s (status %s): %s" % (kind, status, str(e)[:200])])
        except ModelTimeout as e:
            return self._result(STATUS_NOT_VERIFIED, reasons=["analyst timed out: %s" % str(e)[:200]])
        except MalformedModelOutput as e:
            return self._result(STATUS_NOT_VERIFIED,
                                reasons=["provider returned malformed output: %s" % str(e)[:200]])
        except Exception as e:  # noqa: BLE001 - a check that cannot run is not a pass
            return self._result(STATUS_NOT_VERIFIED,
                                reasons=["analyst call failed: %s: %s" % (type(e).__name__, str(e)[:200])])
        try:
            verdict, concerns, summary = parse_verdict(text)
        except (ValueError, TypeError) as e:
            return self._result(STATUS_NOT_VERIFIED,
                                reasons=["analyst reply did not parse: %s" % str(e)[:200]])
        provider = getattr(self.client, "last_call", lambda: {})() or {}
        return self._result(STATUS_OK, verdict=verdict, concerns=concerns, summary=summary,
                            model=provider.get("model") or getattr(self.client, "model", None),
                            provider=provider.get("provider"))


def make_verifier(analyst, request_key="prompt", answer_key="answer"):
    """A verifier that passes only when the analyst ran and said the answer holds."""

    def verify(ctx):
        payload = ctx.payload if isinstance(ctx.payload, dict) else {}
        result = ctx.result if isinstance(ctx.result, dict) else {}
        request = payload.get(request_key) or payload.get("instruction") or ""
        answer = result.get(answer_key)
        if not isinstance(answer, str) or not answer.strip():
            answer = json.dumps(result, sort_keys=True, default=str)[:6000]
        out = analyst.analyze(request, answer, context={"task_id": ctx.task_id})
        if out["status"] != STATUS_OK:
            return False, ["analyst %s: %s" % (out["status"], "; ".join(out["reasons"]))]
        if out["verdict"] != "ok":
            reasons = out["concerns"] or ["analyst raised concerns without naming one"]
            return False, ["analyst concerns: " + "; ".join(reasons)]
        return True, []

    return verify
