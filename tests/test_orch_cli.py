"""End-to-end tests of the local operator CLI (subprocess, real processes)."""
import json
import os
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import orch_support  # noqa: E402,F401

ROOT = orch_support.ROOT


class CliTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="orch-cli-")
        self.db = os.path.join(self.dir, "state.db")

    def tearDown(self):
        import shutil
        shutil.rmtree(self.dir, ignore_errors=True)

    def cli(self, *args, expect=0):
        p = subprocess.run([sys.executable, "-m", "orchestrator.cli", "--db", self.db] + list(args),
                           cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=120)
        if p.returncode != expect:
            raise AssertionError("cli %s exited %d\nstdout: %s\nstderr: %s"
                                 % (args, p.returncode, p.stdout.decode(), p.stderr.decode()))
        return p.stdout.decode()

    def workers_file(self, script="sum_worker.py", caps=("math",), conc=2):
        path = os.path.join(self.dir, "workers.json")
        with open(path, "w") as f:
            json.dump({"workers": [{"id": "w1", "capabilities": list(caps),
                                    "max_concurrency": conc,
                                    "command": [sys.executable,
                                                orch_support.worker_script(script)]}]}, f)
        return path

    def test_submit_run_status_explain(self):
        out = json.loads(self.cli("submit", "--payload", '{"items":[1,2,3]}',
                                  "--requires", "math", "--priority", "5",
                                  "--acceptance",
                                  json.dumps({"verifier": "command",
                                              "argv": [sys.executable,
                                                       orch_support.worker_script("check_sum.py")]})))
        tid = out["task_id"]
        self.assertTrue(out["created"])
        status = json.loads(self.cli("status", "--json"))
        self.assertEqual(status["tasks"]["by_status"], {"queued": 1})
        self.assertEqual(status["tasks"]["queue"]["no_worker"], 1)

        run = json.loads(self.cli("run", "--workers", self.workers_file(), "--until-idle",
                                  "--attempt-timeout", "20",
                                  "--allow-spec-command-verifier"))
        self.assertEqual(run["status"]["by_status"], {"completed": 1})
        self.assertEqual(run["invariants"], [])

        explain = json.loads(self.cli("status", "--task", tid))
        self.assertEqual(explain["status"], "completed")
        self.assertEqual(explain["verifications"][-1]["passed"], 1)
        types = [h["type"] for h in explain["history"]]
        self.assertIn("completed", types)
        self.assertIn("verification_passed", types)

    def test_idempotent_submit_from_cli(self):
        a = json.loads(self.cli("submit", "--payload", "{}", "--idem-key", "same"))
        b = json.loads(self.cli("submit", "--payload", "{}", "--idem-key", "same"))
        self.assertEqual(a["task_id"], b["task_id"])
        self.assertFalse(b["created"])

    def test_cancel_from_cli(self):
        tid = json.loads(self.cli("submit", "--payload", "{}"))["task_id"]
        out = json.loads(self.cli("cancel", "--task", tid))
        self.assertTrue(out["cancelled"])
        status = json.loads(self.cli("status", "--json"))
        self.assertEqual(status["tasks"]["by_status"], {"cancelled": 1})
        self.cli("cancel", "--task", tid, expect=1)     # already terminal

    def test_bad_payload_is_rejected(self):
        self.cli("submit", "--payload", "{not json", expect=1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
