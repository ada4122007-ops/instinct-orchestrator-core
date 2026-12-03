"""A production run with a one-entry model chain has nothing to fall back to.

The malformed-200 fix makes an unreadable reply walk, but walking needs somewhere
to walk to. A chain of one entry turns every walkable failure into the end of the
run, and nothing said so at start. Two things are required here: a warning at
start for any single-entry chain, and a refusal to run in production with fewer
than two providers.
"""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import orch_support  # noqa: E402,F401
from orch_support import Base  # noqa: E402

ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)


class TestProviderCount(unittest.TestCase):
    def test_single_model_client_warns_and_is_refused_in_production(self):
        from orchestrator.modelclient import GeminiModelClient, provider_count_problem

        warn, err = provider_count_problem(GeminiModelClient(model="only-one"))
        self.assertIsNotNone(warn, "a one-entry chain must warn at start")
        self.assertIn("only-one", warn)
        self.assertIsNotNone(err, "a production run with one provider must be refused")
        self.assertIn("at least two", err)

    def test_two_entry_chain_is_clean(self):
        from orchestrator.modelclient import GeminiFallbackClient, provider_count_problem

        self.assertEqual(provider_count_problem(GeminiFallbackClient(["a", "b"])), (None, None))

    def test_mock_client_only_warns(self):
        from orchestrator.modelclient import MockModelClient, provider_count_problem

        warn, err = provider_count_problem(MockModelClient(default="{}"))
        self.assertIsNotNone(warn)
        self.assertIsNone(err, "a mock client is not a production provider and must not be refused")


class TestRunnerRefusesOneProvider(Base):
    def test_production_run_with_one_model_exits_2_before_working(self):
        from test_github_runner import FakeAPI, env
        from orchestrator import github_runner as gr

        api = FakeAPI()
        api.add(1, title="What is 6*7?", body="just the number")
        lines = []
        # client=None: the runner builds the real provider client from env, so the
        # production check applies. GEMINI_MODEL names exactly one model.
        rc = gr.run(env(GEMINI_MODEL="only-one-model"), api=api, client=None, out=lines.append)
        log = "\n".join(lines)
        self.assertEqual(rc, 2, log)
        self.assertIn("warning:", log)
        self.assertIn("at least two providers", log)
        self.assertEqual(api.issues[1]["state"], "open", "nothing may be attempted")
        self.assertFalse([c for c in api.calls if c[0] == "post"], "no comment posted")


if __name__ == "__main__":
    unittest.main()
