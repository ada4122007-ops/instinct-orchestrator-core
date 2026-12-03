"""Defect 6: a run where every processed issue failed still exited 0, so a total
outage showed up as a green workflow and nobody was alerted.

What this covers: bounded attempts (MAX_ATTEMPTS), a final-failure record in the
comment and the log, and no green run when nothing was answered. Retry-After is
not honoured by the runner at 9629f05 and is reported, not fixed here.
"""
import json
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import orch_support  # noqa: E402,F401
from orch_support import Base  # noqa: E402


class TestTotalFailureIsNotGreen(Base):
    def run_runner(self, api, client, **kw):
        from test_github_runner import env
        from orchestrator import github_runner as gr

        lines = []
        rc = gr.run(env(MAX_ATTEMPTS="1", **kw), api=api, client=client, out=lines.append)
        return rc, "\n".join(lines)

    def test_all_issues_failing_exits_nonzero(self):
        from test_github_runner import FakeAPI
        from orchestrator.modelclient import MockModelClient

        api = FakeAPI()
        api.add(1, title="one")
        api.add(2, title="two")
        bad = MockModelClient(default="this is not the json the worker asked for")
        rc, log = self.run_runner(api, bad)
        self.assertNotEqual(rc, 0, "a total failure was reported as a green run")
        self.assertIn("all 2 issue(s) processed this run failed", log)
        for n in (1, 2):
            self.assertEqual(api.issues[n]["state"], "open")
            self.assertIn("status=failed", api.comments_by[n][0]["body"])
            self.assertIn("class=terminal", api.comments_by[n][0]["body"])

    def test_bounded_attempts_are_capped_and_recorded(self):
        from test_github_runner import FakeAPI
        from orchestrator.modelclient import MockModelClient, ModelAPIError

        api = FakeAPI()
        api.add(1)
        down = MockModelClient(default=ModelAPIError("HTTP 503"))
        rc, log = self.run_runner(api, down, ISSUE_MAX_RUNS="1")
        self.assertNotEqual(rc, 0, log)
        self.assertEqual(len(api.comments_by[1]), 1, "one failure record per run")
        body = api.comments_by[1][0]["body"]
        self.assertIn("class=terminal", body)
        self.assertIn("1 of 1 attempts", body)

    def test_partial_success_stays_green(self):
        from test_github_runner import FakeAPI
        from orchestrator.modelclient import MockModelClient

        api = FakeAPI()
        api.add(1, title="one")
        api.add(2, title="two")

        def answer(prompt):
            return "still not json" if "two" in prompt else json.dumps({"answer": "42"})

        rc, log = self.run_runner(api, MockModelClient(default=answer))
        self.assertEqual(rc, 0, "one answered issue should keep the run green\n" + log)
        self.assertEqual(api.issues[1]["state"], "closed")
        self.assertEqual(api.issues[2]["state"], "open")


if __name__ == "__main__":
    unittest.main(verbosity=2)
