"""N-10: a slow verification must not starve other attempts' leases.

Verification runs inside the tick, so while it runs `_poll` cannot renew anybody
else's lease. At 9629f05 a command verifier that outlasted lease_seconds made the
next recovery pass abandon attempts whose worker never stopped.

Deviation from the prescribed fix (see the branch report): verification is not
moved out of the tick. The lease keeper that already holds the verifying
attempt's lease renews the other live attempts too, which makes the property
true with a much smaller change.
"""
import os
import sys
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import orch_support  # noqa: E402,F401
from orch_support import ProcessBase  # noqa: E402

from orchestrator import models  # noqa: E402
from orchestrator.verification import VerificationEngine, Verifier  # noqa: E402


def handle_for(runner, task_id):
    for h in runner.started:
        if getattr(h, "task_id", None) == task_id:
            return h
    return runner.started[-1]


class SlowPass(Verifier):
    """A stoppable verifier that burns time, like a 30s command verifier."""

    name = "slow"
    stoppable = True

    def __init__(self, seconds):
        self.seconds = seconds

    def verify(self, ctx):
        time.sleep(self.seconds)
        return models.VerificationResult(True, ["slow verifier passed"], {"slow": True}, self.name)


class TestSlowVerifierDoesNotStarveOtherLeases(ProcessBase):
    """Real clock: the lease keeper renews on wall time, so a fake clock cannot show
    whether a renewal happened. Lease 0.6s, verifier 1.0s."""

    lease_seconds = 0.6

    def test_other_attempt_keeps_its_lease_across_a_slow_verification(self):
        self.make(max_inflight=2)
        eng = VerificationEngine()
        eng.register(SlowPass(1.0))
        self.orch.verifier = eng
        self.orch.start()
        r = self.scripted(caps=["x"], conc=2)
        a = self.submit({"n": "a"}, requires=["x"], acceptance={"name": "slow"})
        b = self.submit({"n": "b"}, requires=["x"])
        self.orch.tick()
        self.assertEqual(len(r.started), 2, "both attempts should have been dispatched")
        r.finish(handle_for(r, a.task_id), {"ok": "a"})
        self.orch.tick()                    # a verifies for 1.0s of wall time
        self.assertEqual(self.status_of(a.task_id), "completed")
        self.orch.tick()                    # the recovery pass that used to abandon b
        self.assertEqual(self.status_of(b.task_id), "running",
                         "b never stopped; only the tick did")
        self.assertGreater(self.orch.core.get(b.task_id)["lease_expires"], time.time())


if __name__ == "__main__":
    unittest.main(verbosity=2)
