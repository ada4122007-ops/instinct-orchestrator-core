"""Model-backed worker: payload in, one model call, a structured result out.

This is the bridge between the orchestrator and the model client layer. The
worker is deliberately dumb:

1. read the prompt from the task payload,
2. call the injected ModelClient,
3. parse the reply against a strict contract,
4. return a structured result that the existing verification module can check.

All failure honesty lives in the classification: a bad payload is
``invalid_input``, a model failure keeps the client's own kind, and a reply
that violates the contract is ``malformed_output``. The worker never converts
a failure into a success, and it never decides whether the answer is *right* -
that is the verifier's job, which runs outside the worker.

Payload contract:
    {"prompt": "<instructions for the model>", ...anything else...}

Model reply contract (what the model is asked to produce):
    a JSON object with an "answer" key, e.g. {"answer": "4"}
    Markdown code fences around the JSON are tolerated and stripped.

Result contract (what the orchestrator receives on success):
    {"answer": ..., "model": "<client name>", "prompt_chars": int,
     "output_chars": int, "confidence": ... (only when the model supplied one)}

Ready-made acceptance criteria for callers:
    acceptance=agent.RESULT_ACCEPTANCE
which is a schema verification requiring exactly the keys above.

Process mode: ``python -m orchestrator.agent <spec.json>`` runs the same worker
under the workerlib spec/result protocol, building a GeminiModelClient from the
environment. With no GEMINI_API_KEY the attempt fails cleanly and permanently,
never with a traceback-as-crash.
"""
import json
import time

from . import workerlib
from .modelclient import (GeminiModelClient, MalformedModelOutput, ModelError)

RESULT_ACCEPTANCE = {"verifier": "schema",
                     "required": ["answer", "model"],
                     "types": {"model": "str", "prompt_chars": "int",
                               "output_chars": "int"}}

_FENCE = "```"


def _strip_fence(text):
    """Remove one surrounding markdown code fence, if present."""
    t = text.strip()
    if not t.startswith(_FENCE):
        return t
    first_nl = t.find("\n")
    if first_nl == -1:
        return t
    body = t[first_nl + 1:]
    end = body.rfind(_FENCE)
    if end == -1:
        return t
    return body[:end].strip()


def parse_model_output(text):
    """Interpret the model's reply. Raises MalformedModelOutput on any violation.

    The reply must be a JSON object carrying an "answer" key; the answer's value
    may be any JSON value. A top-level array, scalar, or object without
    "answer" is malformed, not a guess-worthy success.
    """
    if not isinstance(text, str) or not text.strip():
        raise MalformedModelOutput("model returned no text")
    cleaned = _strip_fence(text)
    try:
        data = json.loads(cleaned)
    except ValueError as e:
        raise MalformedModelOutput(
            "model reply is not JSON: %s (reply starts %r)" % (e, cleaned[:80]))
    if not isinstance(data, dict):
        raise MalformedModelOutput(
            "model reply is a JSON %s, expected an object with an 'answer' key"
            % type(data).__name__)
    if "answer" not in data:
        raise MalformedModelOutput(
            "model reply has no 'answer' key (keys: %s)" % sorted(data)[:8])
    return data


def lenient_verdict(text):
    """Find a reviewer verdict in a model reply. Returns (answer_or_None, parsed).

    Accepts {"verdict": ...}, {"answer": {"verdict": ...}}, a double-encoded JSON string, a
    fenced block, or a verdict object embedded in prose. parsed is True only for a dict whose
    verdict is exactly accept or reject."""
    def ok(d):
        return isinstance(d, dict) and d.get("verdict") in ("accept", "reject")

    def dig(d):
        if ok(d):
            return d
        if isinstance(d, dict) and "answer" in d:
            a = d["answer"]
            if isinstance(a, str) and a.strip().startswith("{"):
                try:
                    a = json.loads(a)
                except ValueError:
                    return None
            return a if ok(a) else None
        return None
    if not isinstance(text, str):
        return None, False
    cleaned = _strip_fence(text)
    try:
        found = dig(json.loads(cleaned))
        if found is not None:
            return found, True
    except ValueError:
        pass
    dec = json.JSONDecoder()
    for i, ch in enumerate(cleaned):
        if ch == "{":
            try:
                obj, _ = dec.raw_decode(cleaned[i:])
            except ValueError:
                continue
            found = dig(obj)
            if found is not None:
                return found, True
    return None, False


def _wrong_shape(text):
    """True for a JSON reply that is not an object carrying an "answer" key.

    That is the shape a model actually produces when it ignores the contract: an object
    that answered under another key ({"result": 51}), or the bare value (81, [81]) where
    the object was asked for. Both are the right answer wrapped wrong, so both get one
    repair ask. A reply that is not JSON at all is not repairable: the model ignored the
    contract entirely, and asking again in the same conversation buys nothing.
    """
    try:
        doc = json.loads(_strip_fence(text))
    except (ValueError, TypeError):
        return False
    if isinstance(doc, dict):
        return "answer" not in doc
    return True


REPAIR_PROMPT = (
    "Your previous reply could not be read: %s\n\n"
    "Reply again with ONE JSON object and nothing else, of the shape {\"answer\": ...}, "
    "where the value is the answer you already gave.\n\nPREVIOUS REPLY:\n%s"
)


class ModelWorker:
    """A worker the orchestrator can run. Construct with any ModelClient."""

    def __init__(self, client, *, prompt_key="prompt"):
        if not isinstance(getattr(client, "name", None), str) or not callable(
                getattr(client, "generate", None)):
            raise TypeError("ModelWorker needs a ModelClient-like object")
        self.client = client
        self.prompt_key = prompt_key

    def run(self, payload, *, timeout=None, progress=None):
        """Core logic, transport-independent. Returns the structured result."""
        if not isinstance(payload, dict):
            raise ModelError("task payload must be an object with a %r key"
                             % self.prompt_key, kind="invalid_input")
        prompt = payload.get(self.prompt_key)
        if not isinstance(prompt, str) or not prompt.strip():
            raise ModelError("task payload needs a non-empty %r string"
                             % self.prompt_key, kind="invalid_input")
        if progress is not None:
            progress("calling model %s" % self.client.name)
        text = self.client.generate(prompt, timeout=timeout)
        repaired = False
        if payload.get("lenient_reply"):
            # reviewer mode: never raise on shape; hand back what was said so the caller can repair
            answer, parsed = lenient_verdict(text)
            data = {"answer": answer}
        else:
            try:
                data = parse_model_output(text)
            except MalformedModelOutput as first:
                # One repair call, and only for the case that is actually a shape problem: a
                # JSON object that answered the question under another key ({"result": 51}
                # instead of {"answer": 51}). A reply that is not JSON at all is a different
                # failure - the model ignored the contract, and asking again in the same
                # conversation buys nothing. The parser stays strict either way: nothing here
                # guesses an answer out of a stray key.
                if not _wrong_shape(text):
                    raise
                data, text = self._repair(prompt, text, timeout, first)
                repaired = True
        result = {
            "answer": data["answer"],
            "model": self.client.name,
            "prompt_chars": len(prompt),
            "output_chars": len(text),
        }
        if repaired:
            result["repaired"] = True
        if "confidence" in data:
            result["confidence"] = data["confidence"]
        if payload.get("lenient_reply"):
            result["parsed"] = parsed
            result["raw_text"] = text[:4000]
        last = getattr(self.client, "last_call", None)
        info = last() if callable(last) else None
        if info and info.get("model"):
            result["model_used"] = info["model"]
            if info.get("provider"):
                result["provider_used"] = info["provider"]
            if info.get("skipped"):
                result["fallbacks"] = info["skipped"]
        return result

    def _repair(self, prompt, bad_text, timeout, first):
        """Ask once more for the same answer in the required shape.

        Returns (data, text) for the repaired reply. If the second reply is unusable too,
        the ORIGINAL parse error is raised: it names what the model actually said, which is
        the useful thing to see. A model error during the repair call (quota, timeout,
        auth) is not swallowed - it is the real reason the task cannot continue.
        """
        try:
            text = self.client.generate(REPAIR_PROMPT % (first, (bad_text or "")[:1500]),
                                        timeout=timeout)
            return parse_model_output(text), text
        except MalformedModelOutput:
            raise first

    def __call__(self, task):
        """ThreadRunner adapter: `task` is a workers.WorkerTask."""
        return self.run(task.payload, timeout=task.remaining(), progress=task.progress)

    def process_fn(self, payload, spec):
        """workerlib adapter for ProcessRunner (spec/result file protocol)."""
        timeout = None
        deadline = spec.get("deadline")
        if isinstance(deadline, (int, float)):
            timeout = max(0.1, deadline - time.time())
        return self.run(payload, timeout=timeout)


def agent_main(argv=None):
    """ProcessRunner entry point: build the real client from the environment.

    With no API key in the environment, the attempt fails cleanly with a
    permanent ModelAuthError in the result file - the orchestrator records an
    honest permanent failure instead of a crash.
    """
    worker = ModelWorker(GeminiModelClient())
    return workerlib.main(worker.process_fn, argv)


if __name__ == "__main__":
    raise SystemExit(agent_main())
