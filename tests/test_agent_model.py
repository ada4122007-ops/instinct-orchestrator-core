"""Tests for the agent/model layer: model clients and the ModelWorker.

Everything here is offline. The Gemini client is exercised through an injected
fake transport (its `opener`), so no test touches the network; the mock client
covers the worker contract end to end through the real orchestrator, real
ThreadRunner and real verification engine.
"""
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.error
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import orch_support  # noqa: E402,F401
from orchestrator import Orchestrator, models  # noqa: E402
from orchestrator.agent import ModelWorker, parse_model_output, RESULT_ACCEPTANCE  # noqa: E402
from orchestrator.modelclient import (  # noqa: E402
    GeminiModelClient, MalformedModelOutput, MockModelClient, ModelAPIError,
    ModelAuthError, ModelError, ModelTimeout)
from orchestrator.policy import RetryPolicy  # noqa: E402
from orchestrator.verification import VerificationEngine  # noqa: E402
from orchestrator.workers import ThreadRunner  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)


# --------------------------------------------------------------------- #
# helpers
# --------------------------------------------------------------------- #

class FakeResponse:
    def __init__(self, body):
        self._body = body if isinstance(body, bytes) else body.encode("utf-8")

    def read(self):
        return self._body

    def close(self):
        pass


def http_error(code, payload=b'{"error": "nope"}'):
    return urllib.error.HTTPError("https://example.invalid/", code, "err", {}, io.BytesIO(payload))


def gemini_reply(text):
    return json.dumps({"candidates": [{"content": {"parts": [{"text": text}]}}]})


class FakeTransport:
    """Records requests and replays scripted responses/exceptions."""

    def __init__(self, *script):
        self.script = list(script)
        self.requests = []

    def __call__(self, req, timeout=None):
        self.requests.append({"url": req.full_url, "timeout": timeout, "headers": dict(req.header_items()),
                              "body": req.data.decode("utf-8")})
        if not self.script:
            raise AssertionError("FakeTransport script exhausted")
        item = self.script.pop(0)
        if isinstance(item, BaseException):
            raise item
        return FakeResponse(item)


# --------------------------------------------------------------------- #
# 1. reply parsing contract
# --------------------------------------------------------------------- #

class TestParseModelOutput(unittest.TestCase):
    def test_plain_json_object(self):
        self.assertEqual(parse_model_output('{"answer": "4"}'), {"answer": "4"})

    def test_fenced_json_is_tolerated(self):
        text = '```json\n{"answer": "4", "confidence": 0.9}\n```'
        self.assertEqual(parse_model_output(text)["answer"], "4")

    def test_answer_may_be_any_json_value(self):
        data = parse_model_output('{"answer": [1, 2, 3]}')
        self.assertEqual(data["answer"], [1, 2, 3])

    def test_non_json_rejected(self):
        with self.assertRaises(MalformedModelOutput) as cm:
            parse_model_output("The answer is 4.")
        self.assertEqual(cm.exception.kind, "malformed_output")

    def test_non_object_json_rejected(self):
        for bad in ('[1, 2]', '"just a string"', '42'):
            with self.assertRaises(MalformedModelOutput):
                parse_model_output(bad)

    def test_missing_answer_key_rejected(self):
        with self.assertRaises(MalformedModelOutput):
            parse_model_output('{"result": "4"}')

    def test_empty_reply_rejected(self):
        with self.assertRaises(MalformedModelOutput):
            parse_model_output("   ")


# --------------------------------------------------------------------- #
# 2. mock client behaviour
# --------------------------------------------------------------------- #

class TestMockModelClient(unittest.TestCase):
    def test_scripted_replies_in_order(self):
        c = MockModelClient("one", "two")
        self.assertEqual(c.generate("a"), "one")
        self.assertEqual(c.generate("b"), "two")
        self.assertEqual([call["prompt"] for call in c.calls], ["a", "b"])

    def test_scripted_exception_raised(self):
        c = MockModelClient(ModelAPIError("503"))
        with self.assertRaises(ModelAPIError):
            c.generate("x")

    def test_callable_item(self):
        c = MockModelClient(lambda prompt: '{"answer": %d}' % len(prompt))
        self.assertEqual(c.generate("abcd"), '{"answer": 4}')

    def test_exhaustion_is_a_clear_error_not_a_crash(self):
        c = MockModelClient()
        with self.assertRaises(ModelError):
            c.generate("x")


# --------------------------------------------------------------------- #
# 3. ModelWorker unit behaviour (no orchestrator)
# --------------------------------------------------------------------- #

class TestModelWorkerUnit(unittest.TestCase):
    def test_success_result_shape(self):
        w = ModelWorker(MockModelClient('{"answer": "4", "confidence": 0.9}'))
        out = w.run({"prompt": "2+2?"})
        self.assertEqual(out["answer"], "4")
        self.assertEqual(out["model"], "mock")
        self.assertEqual(out["prompt_chars"], len("2+2?"))
        self.assertGreater(out["output_chars"], 0)
        self.assertEqual(out["confidence"], 0.9)
        # storable verbatim, the same contract workerlib enforces
        json.dumps(out, sort_keys=True, allow_nan=False)

    def test_missing_prompt_is_invalid_input(self):
        w = ModelWorker(MockModelClient('{"answer": "x"}'))
        for payload in ({}, {"prompt": ""}, {"prompt": "   "}, {"prompt": 5}, None):
            with self.assertRaises(ModelError) as cm:
                w.run(payload)
            self.assertEqual(cm.exception.kind, "invalid_input")

    def test_model_failure_kind_propagates(self):
        w = ModelWorker(MockModelClient(ModelTimeout("slow")))
        with self.assertRaises(ModelTimeout) as cm:
            w.run({"prompt": "hi"})
        self.assertEqual(cm.exception.kind, "timeout")

    def test_malformed_reply_kind(self):
        w = ModelWorker(MockModelClient("not json at all"))
        with self.assertRaises(MalformedModelOutput) as cm:
            w.run({"prompt": "hi"})
        self.assertEqual(cm.exception.kind, "malformed_output")

    def test_timeout_budget_passed_to_client(self):
        c = MockModelClient('{"answer": "x"}')
        ModelWorker(c).run({"prompt": "hi"}, timeout=7.5)
        self.assertEqual(c.calls[0]["timeout"], 7.5)

    def test_rejects_non_client(self):
        with self.assertRaises(TypeError):
            ModelWorker(object())


# --------------------------------------------------------------------- #
# 4. Gemini client, offline via a fake transport
# --------------------------------------------------------------------- #

class TestGeminiClientOffline(unittest.TestCase):
    def test_missing_key_fails_cleanly_before_any_network(self):
        transport = FakeTransport(gemini_reply("ignored"))
        c = GeminiModelClient(opener=transport)
        with mock.patch.dict(os.environ):
            os.environ.pop("GEMINI_API_KEY", None)
            with self.assertRaises(ModelAuthError) as cm:
                c.generate("hello")
        self.assertEqual(cm.exception.kind, "permanent")
        self.assertIn("GEMINI_API_KEY", str(cm.exception))
        self.assertEqual(transport.requests, [], "network was touched without a key")

    def test_success_extracts_text(self):
        transport = FakeTransport(gemini_reply('{"answer": "4"}'))
        c = GeminiModelClient(api_key="k", opener=transport)
        self.assertEqual(c.generate("2+2?"), '{"answer": "4"}')
        req = transport.requests[0]
        self.assertIn("gemini-3.1-flash-lite", req["url"])
        self.assertNotIn("key=", req["url"])
        self.assertEqual(req["headers"].get("X-goog-api-key"), "k")
        body = json.loads(req["body"])
        self.assertEqual(body["contents"][0]["parts"][0]["text"], "2+2?")

    def test_key_comes_from_environment(self):
        transport = FakeTransport(gemini_reply('{"answer": "4"}'))
        with mock.patch.dict(os.environ, {"GEMINI_API_KEY": "env-key"}):
            c = GeminiModelClient(opener=transport)
            self.assertEqual(c.generate("hi"), '{"answer": "4"}')
        self.assertEqual(transport.requests[0]["headers"].get("X-goog-api-key"), "env-key")
        self.assertNotIn("env-key", transport.requests[0]["url"])

    def test_http_5xx_is_retryable(self):
        c = GeminiModelClient(api_key="k", opener=FakeTransport(http_error(503)))
        with self.assertRaises(ModelAPIError) as cm:
            c.generate("hi")
        self.assertEqual(cm.exception.kind, "retryable")

    def test_http_429_is_a_quota_refusal(self):
        # Retryable, but as its own kind: the retry waits for the quota floor instead of
        # the normal backoff, which is what makes a free-tier 429 worth retrying at all.
        c = GeminiModelClient(api_key="k", opener=FakeTransport(http_error(429)))
        with self.assertRaises(ModelAPIError) as cm:
            c.generate("hi")
        self.assertEqual(cm.exception.kind, "quota")
        self.assertTrue(models.failure_retryable("quota"))

    def test_http_401_is_permanent_auth_error(self):
        c = GeminiModelClient(api_key="k", opener=FakeTransport(http_error(401)))
        with self.assertRaises(ModelAuthError) as cm:
            c.generate("hi")
        self.assertEqual(cm.exception.kind, "permanent")

    def test_http_400_is_permanent(self):
        c = GeminiModelClient(api_key="k", opener=FakeTransport(http_error(400)))
        with self.assertRaises(ModelAPIError) as cm:
            c.generate("hi")
        self.assertEqual(cm.exception.kind, "permanent")

    def test_garbage_body_is_malformed(self):
        c = GeminiModelClient(api_key="k", opener=FakeTransport(b"\x00\xff not json"))
        with self.assertRaises(MalformedModelOutput) as cm:
            c.generate("hi")
        self.assertEqual(cm.exception.kind, "malformed_output")

    def test_no_candidates_is_malformed(self):
        c = GeminiModelClient(api_key="k", opener=FakeTransport('{"promptFeedback": {}}'))
        with self.assertRaises(MalformedModelOutput):
            c.generate("hi")

    def test_timeout_is_classified(self):
        c = GeminiModelClient(api_key="k", opener=FakeTransport(
            urllib.error.URLError(TimeoutError("timed out"))))
        with self.assertRaises(ModelTimeout) as cm:
            c.generate("hi")
        self.assertEqual(cm.exception.kind, "timeout")

    def test_unreachable_is_retryable_api_error(self):
        c = GeminiModelClient(api_key="k", opener=FakeTransport(
            urllib.error.URLError("connection refused")))
        with self.assertRaises(ModelAPIError) as cm:
            c.generate("hi")
        self.assertEqual(cm.exception.kind, "retryable")

    def test_empty_prompt_rejected(self):
        c = GeminiModelClient(api_key="k", opener=FakeTransport())
        with self.assertRaises(ModelError) as cm:
            c.generate("  ")
        self.assertEqual(cm.exception.kind, "invalid_input")


# --------------------------------------------------------------------- #
# 5. end to end through the real orchestrator (mock client, ThreadRunner)
# --------------------------------------------------------------------- #

class AgentE2EBase(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="orch-agent-")
        self.o = Orchestrator(
            os.path.join(self.dir, "state.db"),
            clock=time.time, lease_seconds=10.0, max_inflight=4, aging_interval=0,
            workdir=os.path.join(self.dir, "work"), poll_interval=0.01,
            retry_policy=RetryPolicy(base=0.01, factor=1.0, max_delay=0.05),
            verification=VerificationEngine(timeout=5.0))
        self.o.start()

    def tearDown(self):
        try:
            self.o.close(graceful=False)
        except Exception:
            pass
        shutil.rmtree(self.dir, ignore_errors=True)

    def add_agent(self, client, wid="agent-1"):
        self.o.register_worker(wid, capabilities=["llm"], max_concurrency=1,
                               runner=ThreadRunner(ModelWorker(client)))

    def submit(self, payload, **kw):
        kw.setdefault("requires", ["llm"])
        return self.o.submit(payload, **kw).task_id

    def run_until(self, tid, statuses, timeout=20.0):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            self.o.tick()
            if self.o.core.get(tid)["status"] in statuses:
                return self.o.core.get(tid)["status"]
            time.sleep(0.01)
        self.fail("task %s never reached %s (status %s)"
                  % (tid, statuses, self.o.core.get(tid)["status"]))

    def meta(self, tid):
        return self.o.store.get_task(tid)

    def event_types(self, tid):
        return [e["type"] for e in self.o.store.events(task_id=tid)]


class TestAgentEndToEnd(AgentE2EBase):
    def test_success_verified_and_completed(self):
        self.add_agent(MockModelClient('{"answer": "4", "confidence": 0.95}'))
        tid = self.submit({"prompt": "What is 2+2?"}, acceptance=RESULT_ACCEPTANCE)
        self.assertEqual(self.run_until(tid, ("completed",)), "completed")
        row = self.o.core.get(tid)
        result = json.loads(row["result"])
        self.assertEqual(result["output"]["answer"], "4")
        self.assertEqual(result["output"]["model"], "mock")
        self.assertTrue(result["verification"]["passed"])
        self.assertEqual(result["verification"]["verifier"], "schema")
        self.assertEqual(row["attempts"], 1)
        self.assertIn("verification_passed", self.event_types(tid))
        self.assertEqual(self.meta(tid)["verification_status"], "passed")
        self.assertEqual(self.o.check_invariants(), [])

    def test_wrong_schema_keys_fail_verification_honestly(self):
        # the worker's reply parses, but the result does not meet the task's
        # acceptance criteria: the task must NOT complete
        self.add_agent(MockModelClient('{"answer": 42}'))  # answer is an int
        tid = self.submit({"prompt": "answer with words"},
                          acceptance={"verifier": "schema",
                                      "required": ["answer"],
                                      "types": {"answer": "str"}},
                          max_attempts=2)
        self.assertEqual(self.run_until(tid, ("failed",)), "failed")
        self.assertEqual(self.meta(tid)["verification_status"], "failed")
        self.assertIn("verification_failed", self.event_types(tid))
        self.assertNotIn("completed", self.event_types(tid))
        self.assertEqual(self.o.check_invariants(), [])

    def test_verification_recomputes_answer_and_rejects_lie(self):
        # a stronger verifier recomputes the property from the payload; the
        # model's wrong answer must be reported as a failure, never passed
        engine = self.o.verifier

        def recompute(ctx):
            expected = ctx.payload["expected_answer"]
            got = ctx.result.get("answer") if isinstance(ctx.result, dict) else None
            ok = got == expected
            return ok, [] if ok else ["answer %r != expected %r" % (got, expected)]

        engine.register_callable("recompute", recompute)
        self.add_agent(MockModelClient('{"answer": "5"}', '{"answer": "5"}'))
        tid = self.submit({"prompt": "2+2?", "expected_answer": "4"},
                          acceptance={"verifier": "callable", "name": "recompute"},
                          max_attempts=2)
        self.assertEqual(self.run_until(tid, ("failed",)), "failed")
        meta = self.meta(tid)
        self.assertEqual(meta["verification_status"], "failed")
        self.assertGreaterEqual(meta["verification_failures"], 1)
        self.assertEqual(meta["last_failure_kind"], "verification_failed")
        self.assertNotIn("completed", self.event_types(tid))
        # and the same rig accepts the right answer
        self.add_agent(MockModelClient('{"answer": "4"}'), wid="agent-2")
        tid2 = self.submit({"prompt": "2+2?", "expected_answer": "4"},
                           acceptance={"verifier": "callable", "name": "recompute"})
        self.assertEqual(self.run_until(tid2, ("completed",)), "completed")
        self.assertEqual(self.o.check_invariants(), [])

    def test_model_error_retries_then_fails(self):
        self.add_agent(MockModelClient(ModelAPIError("503"),
                                       ModelAPIError("503")))
        tid = self.submit({"prompt": "hi"}, max_attempts=2)
        self.assertEqual(self.run_until(tid, ("failed",)), "failed")
        row = self.o.core.get(tid)
        self.assertEqual(row["attempts"], 2)
        self.assertEqual(self.meta(tid)["last_failure_kind"], "retryable")
        self.assertIn("retry_scheduled", self.event_types(tid))
        self.assertIn("failed_terminal", self.event_types(tid))
        self.assertEqual(self.o.check_invariants(), [])

    def test_timeout_is_reported_as_timeout(self):
        self.add_agent(MockModelClient(ModelTimeout("exceeded budget")))
        tid = self.submit({"prompt": "hi"}, max_attempts=1)
        self.assertEqual(self.run_until(tid, ("failed",)), "failed")
        self.assertEqual(self.meta(tid)["last_failure_kind"], "timeout")

    def test_malformed_model_output_is_reported(self):
        self.add_agent(MockModelClient("The answer is 4, trust me."))
        tid = self.submit({"prompt": "hi"}, max_attempts=1)
        self.assertEqual(self.run_until(tid, ("failed",)), "failed")
        self.assertEqual(self.meta(tid)["last_failure_kind"], "malformed_output")

    def test_missing_api_key_fails_permanently_without_retry(self):
        # the real client with no key in the environment: clean, honest,
        # permanent failure after exactly one attempt, no network touched
        with mock.patch.dict(os.environ):
            os.environ.pop("GEMINI_API_KEY", None)
            self.add_agent(GeminiModelClient())
            tid = self.submit({"prompt": "hi"}, max_attempts=3)
            self.assertEqual(self.run_until(tid, ("failed",)), "failed")
        row = self.o.core.get(tid)
        self.assertEqual(row["attempts"], 1, "a permanent failure must not burn retries")
        self.assertEqual(self.meta(tid)["last_failure_kind"], "permanent")
        self.assertEqual(self.o.check_invariants(), [])


# --------------------------------------------------------------------- #
# 6. process-mode entry point (workerlib protocol), offline
# --------------------------------------------------------------------- #

class TestAgentProcessEntry(unittest.TestCase):
    def test_process_entry_fails_cleanly_without_key(self):
        d = tempfile.mkdtemp(prefix="orch-agent-proc-")
        try:
            spec_path = os.path.join(d, "spec.json")
            result_path = os.path.join(d, "result.json")
            with open(spec_path, "w") as f:
                json.dump({"task_id": "t1", "attempt": 1, "worker_id": "w1",
                           "payload": {"prompt": "2+2?"},
                           "result_file": result_path,
                           "heartbeat_file": os.path.join(d, "hb")}, f)
            env = {k: v for k, v in os.environ.items() if k != "GEMINI_API_KEY"}
            env["PYTHONPATH"] = ROOT + os.pathsep + env.get("PYTHONPATH", "")
            p = subprocess.run([sys.executable, "-m", "orchestrator.agent", spec_path],
                               env=env, cwd=ROOT, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, timeout=30)
            self.assertEqual(p.returncode, 1)
            with open(result_path) as f:
                result = json.load(f)
            self.assertFalse(result["ok"])
            self.assertEqual(result["kind"], "permanent")
            self.assertIn("GEMINI_API_KEY", result["error"])
        finally:
            shutil.rmtree(d, ignore_errors=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)
