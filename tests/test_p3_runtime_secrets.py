"""Decision 10: a secret is fetched when it is needed, never carried in the payload.

The value is read from its file at dispatch, handed to that one child in its
environment, and added to the redaction set so it cannot come back out in a result, a
log or a rejection reason. The spec a worker reads never holds it.
"""
import json
import os
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import orch_support  # noqa: E402,F401
from orchestrator import redact, service, workers  # noqa: E402


class TestConfig(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="secrets-")

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def worker(self, **extra):
        item = {"id": "w1", "capabilities": ["cli"], "command": ["python3", "x.py"]}
        item.update(extra)
        return service.load_config({"base_dir": self.dir, "extra_workers": [item]})

    def secret_file(self, name="s.txt", value="s3cret-value"):
        path = os.path.join(self.dir, name)
        with open(path, "w") as f:
            f.write(value)
        return path

    def test_a_secret_file_is_accepted_and_stored_as_a_path(self):
        path = self.secret_file()
        cfg = self.worker(secrets={"MY_TOKEN": path})
        self.assertEqual(cfg["extra_workers"][0]["secrets"], {"MY_TOKEN": path})

    def test_a_missing_file_fails_at_startup(self):
        with self.assertRaises(service.ConfigError) as cm:
            self.worker(secrets={"MY_TOKEN": os.path.join(self.dir, "nope")})
        self.assertIn("no such file", str(cm.exception))

    def test_a_relative_path_fails_at_startup(self):
        self.secret_file()
        with self.assertRaises(service.ConfigError):
            self.worker(secrets={"MY_TOKEN": "s.txt"})

    def test_a_bad_variable_name_fails_at_startup(self):
        path = self.secret_file()
        with self.assertRaises(service.ConfigError):
            self.worker(secrets={"my-token": path})

    def test_no_secrets_is_the_default(self):
        cfg = self.worker()
        self.assertEqual(cfg["extra_workers"][0]["secrets"], {})


class TestDispatch(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="secrets-run-")
        self.value = "tok-abcdef-123456"
        self.path = os.path.join(self.dir, "secret")
        with open(self.path, "w") as f:
            f.write(self.value + "\n")

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def test_the_child_gets_the_value_and_nothing_is_written(self):
        seen = []
        runner = workers.ProcessRunner(["true"], secrets={"MY_TOKEN": self.path},
                                       on_secret=seen.append)
        env = runner._worker_env(type("Ctx", (), {"workdir": self.dir})())
        self.assertEqual(env["MY_TOKEN"], self.value)
        self.assertEqual(seen, [self.value], "the service must learn the value to redact it")
        for name in os.listdir(self.dir):
            if name == "secret":
                continue
            with open(os.path.join(self.dir, name)) as f:
                self.assertNotIn(self.value, f.read())

    def test_a_missing_file_at_dispatch_is_a_permanent_failure(self):
        runner = workers.ProcessRunner(["true"], secrets={"MY_TOKEN": os.path.join(self.dir, "gone")})
        with self.assertRaises(workers.WorkerSecretError) as cm:
            runner._worker_env(type("Ctx", (), {"workdir": self.dir})())
        self.assertEqual(cm.exception.kind, "permanent")

    def test_an_empty_secret_is_refused(self):
        empty = os.path.join(self.dir, "empty")
        open(empty, "w").close()
        runner = workers.ProcessRunner(["true"], secrets={"MY_TOKEN": empty})
        with self.assertRaises(workers.WorkerSecretError):
            runner._worker_env(type("Ctx", (), {"workdir": self.dir})())

    def test_the_learned_value_is_scrubbed_from_output(self):
        learned = []
        runner = workers.ProcessRunner(["true"], secrets={"MY_TOKEN": self.path},
                                       on_secret=learned.append)
        runner._worker_env(type("Ctx", (), {"workdir": self.dir})())
        doc = {"error": "provider said: key %s is invalid" % self.value, "ok": False}
        scrubbed = redact.walk(doc, learned)
        self.assertNotIn(self.value, json.dumps(scrubbed))
        self.assertIn(redact.MASK, scrubbed["error"])


class TestServiceLearns(unittest.TestCase):
    def test_learn_secret_keeps_the_longest_first_and_dedupes(self):
        svc = service.Service.__new__(service.Service)
        svc.secrets = ["short", "a-much-longer-secret"]
        svc.learn_secret("a-much-longer-secret")
        self.assertEqual(svc.secrets.count("a-much-longer-secret"), 1)
        svc.learn_secret("tiny")
        self.assertNotIn("tiny", svc.secrets, "a two-character value is not a secret worth scrubbing")
        svc.learn_secret("0123456789abcdef")
        self.assertLess(svc.secrets.index("0123456789abcdef"), svc.secrets.index("short"),
                        "longest first, so a shorter value cannot mask part of a longer one")


if __name__ == "__main__":
    unittest.main()
