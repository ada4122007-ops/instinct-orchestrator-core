"""Defect 5: a provider answering HTTP 200 with a body the client cannot read
stopped the whole fallback chain instead of falling through to the next provider.
"""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import orch_support  # noqa: E402,F401
from orch_support import Base  # noqa: E402


class TestMalformedReplyFallsThrough(Base):
    def test_malformed_reply_walks_to_the_next_provider(self):
        from test_stage9 import OK, Resp, chat, client, entry
        from orchestrator.modelclient import FallbackChain, GeminiModelClient

        g = GeminiModelClient(model="g1", api_key="k",
                              opener=lambda req, timeout=None: Resp({"candidates": []}))
        o, op = client([chat(OK)])
        ch = FallbackChain([entry("gemini", "g1", g), entry("groq", "m1", o)])
        self.assertEqual(ch.generate("p"), OK)
        info = ch.last_call()
        self.assertEqual(info["provider"], "groq")
        self.assertEqual(info["skipped"][0]["provider"], "gemini")
        self.assertEqual(len(op.calls), 1)

    def test_all_providers_malformed_is_still_a_failure(self):
        from test_stage9 import Resp, entry
        from orchestrator.modelclient import FallbackChain, GeminiModelClient, ModelAPIError

        g = GeminiModelClient(model="g1", api_key="k",
                              opener=lambda req, timeout=None: Resp({"candidates": []}))
        g2 = GeminiModelClient(model="g2", api_key="k",
                               opener=lambda req, timeout=None: Resp({"candidates": []}))
        ch = FallbackChain([entry("gemini", "g1", g), entry("gemini", "g2", g2)])
        with self.assertRaises(ModelAPIError) as cm:
            ch.generate("p")
        self.assertIn("g1", str(cm.exception))
        self.assertIn("g2", str(cm.exception))


if __name__ == "__main__":
    unittest.main(verbosity=2)
