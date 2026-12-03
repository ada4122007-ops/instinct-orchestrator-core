"""The opt-in model check for prose, and the rule that matters about it: a check
that could not run is not a check that passed.

Every failure mode here - no client, a provider error, a quota refusal, an empty
reply, a reply that is not the agreed JSON - must end as a failed verification
that says it did not run. There is no path from "we could not check" to "passed".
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

PASS = '{"verdict": "pass", "defects": []}'
FAIL = '{"verdict": "fail", "defects": ["the quote is attributed to the wrong author"]}'


def run_prose(client, answer="The quote is by Mark Twain.", acceptance=None):
    from orchestrator.verification import VerificationContext, VerificationEngine

    class Spec:
        pass

    spec = Spec()
    spec.acceptance = acceptance or {"verifier": "prose"}
    eng = VerificationEngine(prose_client=client)
    return eng.verify(VerificationContext(spec=spec, payload="who said it?", result={"answer": answer}))


class TestProseIsOffByDefault(unittest.TestCase):
    def test_a_spec_asking_for_prose_without_a_client_fails(self):
        from orchestrator.verification import VerificationContext, VerificationEngine

        class Spec:
            acceptance = {"verifier": "prose"}

        r = VerificationEngine().verify(
            VerificationContext(spec=Spec(), payload="p", result={"answer": "a"}))
        self.assertFalse(r.passed, "a prose check with no model passed anyway")
        self.assertIn("unknown verifier", " ".join(r.reasons))

    def test_a_normal_spec_never_calls_the_model(self):
        from orchestrator.modelclient import MockModelClient

        c = MockModelClient(default=PASS)
        r = run_prose(c, acceptance={"verifier": "schema", "required": ["answer"]})
        self.assertTrue(r.passed, r.reasons)
        self.assertEqual(c.calls, [], "the model was called for a spec that did not ask for it")


class TestProseVerdicts(unittest.TestCase):
    def test_a_readable_pass_passes(self):
        from orchestrator.modelclient import MockModelClient

        r = run_prose(MockModelClient(default=PASS))
        self.assertTrue(r.passed, r.reasons)
        self.assertEqual(r.verifier, "prose")
        self.assertEqual(r.evidence["verdict"], "pass")

    def test_a_readable_fail_fails_with_the_defect(self):
        from orchestrator.modelclient import MockModelClient

        r = run_prose(MockModelClient(default=FAIL))
        self.assertFalse(r.passed)
        self.assertIn("wrong author", " ".join(r.reasons))

    def test_a_pass_buried_in_chatter_is_still_read(self):
        from orchestrator.modelclient import MockModelClient

        r = run_prose(MockModelClient(default="Sure. Here it is:\n" + PASS + "\nDone."))
        self.assertTrue(r.passed, r.reasons)


class TestNoPathFromCouldNotCheckToPassed(unittest.TestCase):
    def test_an_unreadable_reply_is_not_verified(self):
        from orchestrator.modelclient import MockModelClient

        r = run_prose(MockModelClient(default="I think the answer looks fine to me."))
        self.assertFalse(r.passed, "an unreadable reply passed as a verdict")
        self.assertIn("could not be read", " ".join(r.reasons))

    def test_a_provider_error_is_not_verified(self):
        from orchestrator.modelclient import MockModelClient, ModelAPIError

        r = run_prose(MockModelClient(ModelAPIError("HTTP 503", kind="retryable")))
        self.assertFalse(r.passed)
        self.assertIn("did not run", " ".join(r.reasons))

    def test_quota_exhaustion_is_not_verified(self):
        from orchestrator.modelclient import MockModelClient, ModelAPIError

        err = ModelAPIError("429 RESOURCE_EXHAUSTED", kind="retryable")
        err.status = 429
        r = run_prose(MockModelClient(err))
        self.assertFalse(r.passed, "a quota refusal passed as a verification")
        self.assertIn("did not run", " ".join(r.reasons))

    def test_an_empty_reply_is_not_verified(self):
        from orchestrator.modelclient import MockModelClient

        r = run_prose(MockModelClient(default=""))
        self.assertFalse(r.passed)
        self.assertIn("could not be read", " ".join(r.reasons))

    def test_an_empty_answer_is_not_verified(self):
        from orchestrator.modelclient import MockModelClient

        c = MockModelClient(default=PASS)
        r = run_prose(c, answer="   ")
        self.assertFalse(r.passed)
        self.assertEqual(c.calls, [], "the model was called about an empty answer")


class TestProseGate(Base):
    """The end-to-end property: an unverified prose check cannot complete a task."""

    def dispatch(self, runner, acceptance):
        t = self.submit("who said it?", requires=["x"], acceptance=acceptance, max_attempts=1)
        self.orch.tick()
        self.assertTrue(runner.started, "task was not dispatched")
        return t.task_id, runner.started[-1]

    def test_a_rejected_answer_does_not_complete(self):
        from orchestrator.modelclient import MockModelClient
        from orchestrator.verification import VerificationEngine

        self.make(verification=VerificationEngine(prose_client=MockModelClient(default=FAIL)))
        r = self.scripted(caps=["x"])
        tid, _ = self.dispatch(r, {"verifier": "prose"})
        r.finish(r.started[-1], {"answer": "The quote is by Shakespeare."})
        self.orch.tick()
        self.assertEqual(self.status_of(tid), "failed")
        self.assertHealthy()

    def test_a_broken_provider_does_not_complete_either(self):
        from orchestrator.modelclient import MockModelClient, ModelAPIError
        from orchestrator.verification import VerificationEngine

        err = ModelAPIError("429 RESOURCE_EXHAUSTED", kind="retryable")
        err.status = 429
        self.make(verification=VerificationEngine(prose_client=MockModelClient(err)))
        r = self.scripted(caps=["x"])
        tid, _ = self.dispatch(r, {"verifier": "prose"})
        r.finish(r.started[-1], {"answer": "The quote is by Mark Twain."})
        self.orch.tick()
        self.assertEqual(self.status_of(tid), "failed", "a check that never ran completed the task")
        self.assertHealthy()


if __name__ == "__main__":
    unittest.main()
