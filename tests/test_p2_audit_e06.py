"""E-06: a task spec must not be able to name the program that verifies it.

At 9629f05 acceptance.verifier="command" took argv, cwd and timeout straight from
the spec, so anything able to submit work ran a program of its choosing with the
orchestrator's uid, environment and privileges. See docs/p2-threat-model.md.
"""
import json
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import orch_support  # noqa: E402,F401
from orch_support import Base  # noqa: E402

from orchestrator.verification import CommandVerifier, VerificationEngine  # noqa: E402

REPORT = ("import json, os; print(json.dumps({'env': sorted(os.environ), "
          "'cwd': os.getcwd()}))")


def handle_for(runner, task_id):
    for h in runner.started:
        if getattr(h, "task_id", None) == task_id:
            return h
    return runner.started[-1]


class TestSpecCommandVerifierIsNotTrusted(Base):
    def start_orch(self, **kw):
        self.o = self.make(max_inflight=2, **kw)
        self.o.start()
        return self.scripted(caps=["x"], conc=2)

    def finish_and_verify(self, r, task_id):
        r.finish(handle_for(r, task_id), {"ok": 1})
        self.o.tick()

    def evidence(self, task_id):
        v = self.o.store.verifications_for(task_id)[-1]
        return v, json.loads(v["evidence"])

    def test_spec_argv_is_refused_by_default(self):
        marker = os.path.join(self.dir, "ran")
        r = self.start_orch()
        t = self.submit(requires=["x"], max_attempts=1,
                        acceptance={"verifier": "command",
                                    "argv": [sys.executable, "-c",
                                             "open(%r, 'w').write('x')" % marker]})
        self.o.tick()
        self.finish_and_verify(r, t.task_id)
        self.assertFalse(os.path.exists(marker), "a task spec executed a program of its choosing")
        self.assertEqual(self.status_of(t.task_id), "failed")
        v, _ = self.evidence(t.task_id)
        self.assertEqual(v["passed"], 0)
        self.assertIn("inline argv is refused", json.loads(v["reasons"])[0])

    def test_operator_opt_in_still_runs_a_spec_argv(self):
        r = self.start_orch(allow_spec_command_verifier=True)
        t = self.submit(requires=["x"], max_attempts=1,
                        acceptance={"verifier": "command",
                                    "argv": [sys.executable, "-c", "raise SystemExit(0)"]})
        self.o.tick()
        self.finish_and_verify(r, t.task_id)
        self.assertEqual(self.status_of(t.task_id), "completed")
        v, _ = self.evidence(t.task_id)
        self.assertEqual(v["passed"], 1)

    def test_opted_in_command_cannot_read_orchestrator_secrets(self):
        os.environ["ORCH_TEST_SECRET"] = "top-secret-value"
        try:
            self.start_orch()
            self.o.verifier = VerificationEngine()
            self.o.verifier.register(CommandVerifier([sys.executable, "-c", REPORT]))
            self.o.verifier.default = "command"
            r = self.scripted(caps=["x"], conc=2)
            t = self.submit(requires=["x"])
            self.o.tick()
            self.finish_and_verify(r, t.task_id)
            self.assertEqual(self.status_of(t.task_id), "completed")
            _, ev = self.evidence(t.task_id)
            seen = json.loads(ev["stdout"])
            self.assertNotIn("ORCH_TEST_SECRET", seen["env"])
            self.assertIn("PATH", seen["env"])          # the basics still work
            self.assertNotIn("top-secret-value", ev["stdout"])
        finally:
            os.environ.pop("ORCH_TEST_SECRET", None)

    def test_opted_in_command_runs_in_the_attempt_workdir(self):
        self.start_orch()
        self.o.verifier = VerificationEngine()
        self.o.verifier.register(CommandVerifier([sys.executable, "-c", REPORT]))
        self.o.verifier.default = "command"
        r = self.scripted(caps=["x"], conc=2)
        t = self.submit(requires=["x"])
        self.o.tick()
        self.finish_and_verify(r, t.task_id)
        _, ev = self.evidence(t.task_id)
        cwd = json.loads(ev["stdout"])["cwd"]
        self.assertIn(self.workdir, cwd, "the verifier ran outside the attempt workdir")


if __name__ == "__main__":
    unittest.main(verbosity=2)
