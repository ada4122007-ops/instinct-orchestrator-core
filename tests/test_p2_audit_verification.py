"""Defect 4: an unreadable reviewer verdict used to count as accept, so an answer
nothing had checked was published and the issue closed as verified.

Scope of this fix (approved): a failed verification blocks publishing and blocks
closing as success. Per-type semantic verification (arithmetic, historical,
unsupported-claim checks) is held as a proposal, not implemented here.
"""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import orch_support  # noqa: E402,F401
from orch_support import Base  # noqa: E402

PROSE = "The answer looks right to me, so I would approve it."


class TestUnstructuredReviewIsNotVerified(Base):
    def test_pipeline_fails_when_the_verdict_cannot_be_read(self):
        from test_reviewer_parse import P, plan, w
        from orchestrator.modelclient import MockModelClient

        c = MockModelClient(plan("a"), w("42"), PROSE, PROSE)
        r = P(c).run("x")
        self.assertNotEqual(r["status"], "completed", "an unchecked answer was published")
        self.assertEqual(r["failure_kind"], "review_unverified")
        self.assertEqual(r["reviews"][0]["verdict"], "unverified")
        self.assertEqual(r["reviews"][0]["parse_path"], "unstructured")
        self.assertIsNone(r.get("answer"))

    def test_runner_does_not_publish_or_close_on_an_unreadable_verdict(self):
        from test_github_runner import FakeAPI, env
        from test_reviewer_parse import plan, w
        from orchestrator import github_runner as gr
        from orchestrator.modelclient import MockModelClient

        api = FakeAPI()
        api.add(1, labels=("pipeline",))
        c = MockModelClient(plan("a"), w("42"), PROSE, PROSE)
        lines = []
        gr.run(env(MAX_ATTEMPTS="1"), api=api, client=c, out=lines.append)
        log = "\n".join(lines)
        self.assertEqual(api.issues[1]["state"], "open", "the issue was closed as verified")
        body = api.comments_by[1][0]["body"]
        self.assertIn("status=failed", body)
        self.assertIn("review_unverified", body)
        self.assertIn("NOT PARSED, not accepted", body)
        self.assertNotIn("status=completed", body)

    def test_a_parsed_accept_is_recorded_as_verified(self):
        from test_reviewer_parse import P, plan, w, ACCEPT_BARE
        from orchestrator.modelclient import MockModelClient

        r = P(MockModelClient(plan("a"), w("42"), ACCEPT_BARE)).run("x")
        self.assertEqual(r["status"], "completed")
        self.assertTrue(r["verified"], "an accepted answer must be marked verified")

    def test_completed_but_unverified_is_neither_published_nor_closed(self):
        from test_github_runner import FakeAPI
        from orchestrator import github_runner as gr

        api = FakeAPI()
        api.add(1)
        lines = []
        result = {"status": "completed", "mode": "pipeline", "answer": "42",
                  "verified": False, "reviews": [], "steps": []}
        errors = gr._publish(api, 1, result, "m", lines.append, 0, 3, 0)
        log = "\n".join(lines)
        self.assertEqual(errors, 0, log)
        self.assertEqual(api.issues[1]["state"], "open", "an unverified answer was closed")
        self.assertEqual(len(api.comments_by[1]), 1)
        body = api.comments_by[1][0]["body"]
        self.assertIn("status=failed", body)
        self.assertIn("unverified", body)
        self.assertNotIn("status=completed", body)

    def test_verified_pipeline_result_is_published_and_closed(self):
        from test_github_runner import FakeAPI, env
        from test_reviewer_parse import plan, w, ACCEPT_BARE
        from orchestrator import github_runner as gr
        from orchestrator.modelclient import MockModelClient

        api = FakeAPI()
        api.add(1, labels=("pipeline",))
        c = MockModelClient(plan("a"), w("42"), ACCEPT_BARE)
        rc = gr.run(env(MAX_ATTEMPTS="1"), api=api, client=c, out=lambda s: None)
        self.assertEqual(rc, 0)
        self.assertEqual(api.issues[1]["state"], "closed")
        self.assertIn("status=completed", api.comments_by[1][0]["body"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
