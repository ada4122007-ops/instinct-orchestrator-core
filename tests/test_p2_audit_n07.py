"""N-07: a worker must not inherit the operator's home or settings.

At 9629f05 DEFAULT_ENV_ALLOW passed HOME through, so every worker could read
~/.ssh, ~/.gitconfig, ~/.config/gh and anything else in the real home.
"""
import json
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import orch_support  # noqa: E402,F401
from orch_support import ProcessBase, worker_script  # noqa: E402

from orchestrator.workers import ProcessRunner  # noqa: E402


class TestWorkerHomeIsIsolated(ProcessBase):
    def run_probe(self):
        self.make()
        self.orch.register_worker(
            "w1", capabilities=["x"], max_concurrency=1,
            runner=ProcessRunner([sys.executable, worker_script("home_probe_worker.py")]))
        t = self.orch.submit({}, requires=["x"])
        self.assertTrue(self.orch.run_until_idle(timeout=30))
        return json.loads(self.orch.core.get(t.task_id)["result"])["output"]

    def test_worker_home_is_its_own_workdir(self):
        out = self.run_probe()
        self.assertTrue(out["home"], "a worker still needs a writable HOME")
        self.assertNotEqual(out["home"], os.environ.get("HOME"))
        self.assertIn(self.workdir, out["home"])

    def test_sensitive_file_in_the_real_home_is_unreachable_through_home(self):
        real_home = os.environ.get("HOME")
        self.assertTrue(real_home)
        probe = os.path.join(real_home, ".orch-secret-probe")
        with open(probe, "w") as f:
            f.write("planted")
        try:
            out = self.run_probe()
            self.assertIsNone(out["probe"], "a worker read a file from the operator's home")
            self.assertIsNone(out["probe_error"], out["probe_error"])
        finally:
            os.unlink(probe)


if __name__ == "__main__":
    unittest.main(verbosity=2)
