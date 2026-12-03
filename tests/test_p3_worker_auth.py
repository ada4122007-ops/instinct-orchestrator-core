"""Worker messages are signed: a swapped spec or a forged result is refused.

A process worker runs as the same user as the orchestrator, so the files in an
attempt's scratch directory are writable by anything else that user runs. A key
shared only with that worker turns the spec and the result into messages that
cannot be altered or invented without it.
"""
import json
import os
import shutil
import sys
import tempfile
import textwrap
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)
from orchestrator.service import ConfigError, Service  # noqa: E402
from orchestrator.workerlib import sign, verify  # noqa: E402

KEY = "k3y-for-tests-0f1e2d"

SIGNED_WORKER = """
import json, os, sys
sys.path.insert(0, %r)
from orchestrator.workerlib import main
def work(payload, spec):
    return {"answer": "signed:" + str(payload.get("prompt"))}
if __name__ == "__main__":
    raise SystemExit(main(work, auth_key=os.environ.get("ORCH_WORKER_KEY")))
""" % ROOT

UNSIGNED_WORKER = """
import json, sys
spec = json.load(open(sys.argv[1]))
json.dump({"ok": True, "result": {"answer": "unsigned"}}, open(spec["result_file"], "w"))
"""


class MacTests(unittest.TestCase):
    def test_a_signed_document_verifies_and_a_tampered_one_does_not(self):
        doc = {"task_id": "t1", "payload": {"a": 1}}
        signed = sign(doc, KEY)
        self.assertTrue(verify(signed, KEY))
        self.assertFalse(verify(dict(signed, task_id="t2"), KEY))
        self.assertFalse(verify(signed, "another-key-entirely"))

    def test_an_unsigned_document_does_not_verify(self):
        self.assertFalse(verify({"task_id": "t1"}, KEY))


class ServiceAuthTests(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.mkdtemp(prefix="orch-auth-")
        self.signed = self._write("signed.py", SIGNED_WORKER)
        self.unsigned = self._write("unsigned.py", UNSIGNED_WORKER)
        os.environ["ORCH_TEST_WORKER_KEY"] = KEY

    def tearDown(self):
        os.environ.pop("ORCH_TEST_WORKER_KEY", None)
        shutil.rmtree(self.d, ignore_errors=True)

    def _write(self, name, src):
        path = os.path.join(self.d, name)
        with open(path, "w") as f:
            f.write(textwrap.dedent(src))
        return path

    def cfg(self, command, **kw):
        c = {"base_dir": os.path.join(self.d, "run"), "exit_when_idle": True,
             "poll_interval": 0.01, "lease_seconds": 3, "ownership_ttl": 3,
             "attempt_timeout": 20, "max_attempts": 1,
             "extra_workers": [{"id": "cli-1", "capabilities": ["cli"],
                                "command": [sys.executable, command],
                                "auth_key_env": "ORCH_TEST_WORKER_KEY"}]}
        c.update(kw)
        return c

    def drop(self, tid, doc):
        inbox = os.path.join(self.d, "run", "inbox")
        os.makedirs(inbox, exist_ok=True)
        with open(os.path.join(inbox, tid + ".json"), "w") as f:
            json.dump(doc, f)

    def result(self, tid):
        with open(os.path.join(self.d, "run", "results", tid + ".json")) as f:
            return json.load(f)

    def test_a_signing_worker_completes(self):
        self.drop("a1", {"id": "a1", "prompt": "work", "requires": ["cli"]})
        Service(self.cfg(self.signed)).run()
        r = self.result("a1")
        self.assertEqual(r["status"], "completed")
        self.assertEqual(r["output"]["answer"], "signed:work")

    def test_an_unsigned_result_is_refused(self):
        self.drop("a2", {"id": "a2", "prompt": "work", "requires": ["cli"]})
        Service(self.cfg(self.unsigned)).run()
        r = self.result("a2")
        self.assertEqual(r["status"], "failed")
        self.assertIn("mac mismatch", r["error"])

    def test_a_missing_key_is_a_config_error_not_a_silent_pass(self):
        os.environ.pop("ORCH_TEST_WORKER_KEY")
        self.drop("a3", {"id": "a3", "prompt": "work", "requires": ["cli"]})
        with self.assertRaises(ConfigError):
            Service(self.cfg(self.signed)).run()


if __name__ == "__main__":
    unittest.main()
