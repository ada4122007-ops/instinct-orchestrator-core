"""Decision 12: quota is its own failure class, and it never retries immediately.

The provider says "nothing left until the window resets". Retrying that on the normal
backoff curve burns every attempt in a few seconds and reports a quota problem as if it
were a transient blip. The class exists so the wait is the window, and so the audit
trail says quota instead of retryable.
"""
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import orch_support  # noqa: E402,F401
from orchestrator import models, policy  # noqa: E402
from orchestrator.modelclient import (  # noqa: E402
    GeminiModelClient, ModelAPIError, OpenAICompatClient, _walkable)


class FakeTransport(object):
    def __init__(self, code):
        self.code = code

    def __call__(self, req, timeout=None):
        import io
        import urllib.error
        raise urllib.error.HTTPError(req.full_url, self.code, "err", {},
                                     io.BytesIO(b'{"error": {"message": "nope"}}'))


def task_row(attempts=1, max_attempts=3):
    return {"attempts": attempts, "max_attempts": max_attempts}


SPEC = {"on_verification_failure": "retry", "max_verification_failures": None}


class TestQuotaIsItsOwnKind(unittest.TestCase):
    def test_quota_is_retryable_but_distinct(self):
        self.assertIn("quota", models.RETRYABLE_KINDS)
        self.assertTrue(models.failure_retryable("quota"))
        self.assertEqual(models.normalize_kind("quota"), "quota")

    def test_gemini_429_is_quota_and_5xx_is_not(self):
        c = GeminiModelClient(api_key="k", opener=FakeTransport(429))
        with self.assertRaises(ModelAPIError) as cm:
            c.generate("hi")
        self.assertEqual(cm.exception.kind, "quota")
        c = GeminiModelClient(api_key="k", opener=FakeTransport(503))
        with self.assertRaises(ModelAPIError) as cm:
            c.generate("hi")
        self.assertEqual(cm.exception.kind, "retryable")

    def test_openai_compat_429_is_quota_and_408_is_retryable(self):
        for code, kind in ((429, "quota"), (408, "retryable"), (500, "retryable")):
            c = OpenAICompatClient(base_url="https://x.test/v1", model="m", provider="groq",
                                   api_key="k", opener=FakeTransport(code), json_mode=False)
            with self.assertRaises(ModelAPIError) as cm:
                c.generate("hi")
            self.assertEqual(cm.exception.kind, kind, code)

    def test_a_quota_refusal_walks_to_the_next_provider(self):
        e = ModelAPIError("429 RESOURCE_EXHAUSTED", kind="quota")
        e.status = 429
        self.assertTrue(_walkable(e), "a quota refusal on one provider is another provider's chance")


class TestQuotaDelay(unittest.TestCase):
    def test_the_floor_beats_the_backoff_curve(self):
        p = policy.RetryPolicy(base=1.0, factor=2.0, max_delay=5.0, quota_delay=60.0)
        d = policy.decide(SPEC, task_row(attempts=1), "quota", policy=p)
        self.assertTrue(d.retry)
        self.assertEqual(d.kind, "quota")
        self.assertGreaterEqual(d.delay, 60.0, "a quota refusal retried on the normal curve")
        self.assertGreater(d.delay, p.delay(1))

    def test_the_floor_does_not_shorten_a_longer_backoff(self):
        p = policy.RetryPolicy(base=1.0, factor=2.0, max_delay=600.0, quota_delay=30.0)
        d = policy.decide(SPEC, task_row(attempts=6, max_attempts=10), "quota", policy=p)
        self.assertGreaterEqual(d.delay, p.delay(6))

    def test_quota_still_stops_at_the_attempt_budget(self):
        p = policy.RetryPolicy(base=1.0, quota_delay=60.0)
        d = policy.decide(SPEC, task_row(attempts=3, max_attempts=3), "quota", policy=p)
        self.assertFalse(d.retry)
        self.assertEqual(d.kind, "retry_exhausted")

    def test_quota_delay_must_be_a_number(self):
        with self.assertRaises(ValueError):
            policy.RetryPolicy(quota_delay=-1)

    def test_a_normal_retryable_failure_keeps_the_curve(self):
        p = policy.RetryPolicy(base=1.0, factor=2.0, max_delay=60.0, quota_delay=60.0)
        d = policy.decide(SPEC, task_row(attempts=1), "retryable", policy=p)
        self.assertEqual(d.delay, p.delay(1))


if __name__ == "__main__":
    unittest.main()
