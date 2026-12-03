"""A secret that reaches the output must not land in a file."""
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
from orchestrator import redact  # noqa: E402
from orchestrator.service import ConfigError, Service, load_config  # noqa: E402

SECRET = "s3cr3t-value-9f2a"
ECHO_WORKER = """
import json, sys
spec = json.load(open(sys.argv[1]))
payload = spec.get("payload") or {}
json.dump({"ok": True, "result": {"answer": "the token is " + str(payload.get("prompt"))}},
          open(spec["result_file"], "w"))
"""


class RedactUnitTests(unittest.TestCase):
    def test_short_values_are_ignored(self):
        self.assertEqual(redact.collect({"A": "abc"}, ["A"]), [])

    def test_values_are_replaced_everywhere(self):
        secrets = [SECRET]
        self.assertEqual(redact.text("x %s y" % SECRET, secrets), "x *** y")
        self.assertEqual(redact.walk({"a": [SECRET, {"b": SECRET}]}, secrets),
                         {"a": ["***", {"b": "***"}]})

    def test_an_unknown_key_is_rejected(self):
        d = tempfile.mkdtemp()
        try:
            with self.assertRaises(ConfigError):
                load_config({"base_dir": d, "redact": {"vars": []}})
        finally:
            shutil.rmtree(d, ignore_errors=True)


class ServiceRedactionTests(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.mkdtemp(prefix="orch-redact-")
        self.worker = os.path.join(self.d, "worker.py")
        with open(self.worker, "w") as f:
            f.write(textwrap.dedent(ECHO_WORKER))
        os.environ["ORCH_TEST_SECRET"] = SECRET

    def tearDown(self):
        os.environ.pop("ORCH_TEST_SECRET", None)
        shutil.rmtree(self.d, ignore_errors=True)

    def cfg(self, **kw):
        c = {"base_dir": os.path.join(self.d, "run"), "exit_when_idle": True,
             "poll_interval": 0.01, "lease_seconds": 3, "ownership_ttl": 3,
             "attempt_timeout": 20, "max_attempts": 1, "redact": {"env": ["ORCH_TEST_SECRET"]},
             "extra_workers": [{"id": "cli-1", "capabilities": ["cli"],
                                "command": [sys.executable, self.worker]}]}
        c.update(kw)
        return c

    def drop(self, name, doc):
        inbox = os.path.join(self.d, "run", "inbox")
        os.makedirs(inbox, exist_ok=True)
        with open(os.path.join(inbox, name + ".json"), "w") as f:
            json.dump(doc, f)

    def test_a_secret_in_the_worker_output_is_masked_in_the_result_file(self):
        self.drop("r1", {"id": "r1", "prompt": SECRET, "requires": ["cli"]})
        Service(self.cfg()).run()
        with open(os.path.join(self.d, "run", "results", "r1.json")) as f:
            raw = f.read()
        self.assertNotIn(SECRET, raw)
        self.assertIn("***", raw)

    def test_a_secret_in_a_rejection_reason_is_masked(self):
        # an id with a space is invalid, so the file is rejected with the id in the reason
        self.drop("r2", {"id": SECRET + " bad id", "prompt": "x", "requires": ["cli"]})
        Service(self.cfg()).run()
        path = os.path.join(self.d, "run", "inbox", "rejected", "r2.json.reason")
        with open(path) as f:
            raw = f.read()
        self.assertNotIn(SECRET, raw)
        self.assertIn("***", raw)

    def test_without_the_config_the_value_is_untouched(self):
        self.drop("r3", {"id": "r3", "prompt": SECRET, "requires": ["cli"]})
        Service(self.cfg(redact={"env": []})).run()
        with open(os.path.join(self.d, "run", "results", "r3.json")) as f:
            self.assertIn(SECRET, f.read())


if __name__ == "__main__":
    unittest.main()
