"""P6 tests: the helpers behind the scheduled GitHub Actions deployment.

prepare() must write a config the service accepts and seed the declarative queue exactly
once; report() must pass a clean run and fail loudly on the things that mean the run was
broken (no heartbeat, a refused queue file, a task that failed in this run).
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)
from orchestrator import actions_run as ar          # noqa: E402
from orchestrator.service import load_config        # noqa: E402


def env():
    e = {k: v for k, v in os.environ.items()
         if k not in ("GEMINI_API_KEY", "GROQ_API_KEY", "OPENROUTER_API_KEY")}
    e["PYTHONPATH"] = ROOT
    return e


class Base(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.mkdtemp(prefix="orch-actions-")
        self.state = os.path.join(self.d, "state")
        self.queue = os.path.join(self.d, "queue")
        os.makedirs(self.queue)
        self.config = os.path.join(self.d, "config.json")

    def tearDown(self):
        shutil.rmtree(self.d, ignore_errors=True)

    def run_service(self, mock_reply=None):
        ar.prepare(self.state, self.queue, self.config)
        with open(self.config) as f:
            cfg = json.load(f)
        cfg["model"] = "mock"          # the tests never touch a provider
        if mock_reply is not None:
            cfg["mock_reply"] = mock_reply
        cfg["max_run_seconds"] = 60
        with open(self.config, "w") as f:
            json.dump(cfg, f)
        started = time.time()
        r = subprocess.run([sys.executable, "-m", "orchestrator.service", self.config],
                           cwd=ROOT, env=env(), stdout=subprocess.PIPE,
                           stderr=subprocess.PIPE, timeout=120)
        self.assertEqual(r.returncode, 0, r.stderr.decode()[-2000:])
        return started

    def put(self, name, doc):
        with open(os.path.join(self.queue, name), "w") as f:
            if isinstance(doc, str):
                f.write(doc)
            else:
                json.dump(doc, f)
        return name


class TestPrepare(Base):
    def test_config_is_one_the_service_accepts(self):
        ar.prepare(self.state, self.queue, self.config)
        cfg = load_config(self.config)      # raises on an unknown key or bad value
        self.assertTrue(cfg["exit_when_idle"])
        self.assertEqual(os.path.abspath(cfg["base_dir"]),
                         os.path.abspath(os.path.join(self.state, "data")))
        self.assertIn("GEMINI_API_KEY", cfg["redact"]["env"])
        self.assertEqual(cfg["model"], "auto")
        self.assertGreater(cfg["max_run_seconds"], 0)

    def test_seeds_the_queue_once(self):
        self.put("a.json", {"prompt": "one", "id": "t-a"})
        first = ar.prepare(self.state, self.queue, self.config)
        self.assertEqual([i["id"] for i in first["seeded"]], ["t-a"])
        inbox = os.path.join(self.state, "data", "inbox")
        self.assertTrue(os.path.exists(os.path.join(inbox, "a.json")))
        # still waiting in the inbox: not copied twice
        second = ar.prepare(self.state, self.queue, self.config)
        self.assertEqual(second["seeded"], [])
        self.assertIn("already waiting", second["skipped"][0]["reason"])
        # accepted by an earlier run: still not copied again
        os.makedirs(os.path.join(inbox, "accepted"), exist_ok=True)
        os.replace(os.path.join(inbox, "a.json"), os.path.join(inbox, "accepted", "a.json"))
        third = ar.prepare(self.state, self.queue, self.config)
        self.assertEqual(third["seeded"], [])
        self.assertIn("already submitted", third["skipped"][0]["reason"])

    def test_invalid_queue_files_are_reported_not_seeded(self):
        self.put("bad.json", "{not json")
        self.put("noprompt.json", {"id": "x"})
        out = ar.prepare(self.state, self.queue, self.config)
        self.assertEqual(len(out["invalid"]), 2)
        self.assertEqual(out["seeded"], [])
        self.assertFalse(os.path.exists(os.path.join(self.state, "data", "inbox", "bad.json")))
        self.assertEqual(ar.main(["prepare", "--state", self.state, "--queue", self.queue,
                                  "--config-out", self.config]), 2)

    def test_prepare_then_report_before_any_run_is_a_failure(self):
        ar.prepare(self.state, self.queue, self.config)
        code, text, md = ar.report(self.state)
        self.assertEqual(code, 1)
        self.assertIn("never wrote a heartbeat", text)
        self.assertIn("orchestrator scheduled run", md)


class TestReport(Base):
    def test_clean_run_passes(self):
        self.put("ok.json", {"prompt": "what is 2+2", "id": "t-ok", "expected_answer": "what is 2+2"})
        # one reply that serves as the answer and as the reviewer's explicit pass: the gate is on
        started = self.run_service(mock_reply=json.dumps(
            {"answer": "what is 2+2", "verdict": "pass", "reason": "answers the question"}))
        summary = os.path.join(self.d, "summary.md")
        code, text, md = ar.report(self.state, since=started, summary_path=summary)
        self.assertEqual(code, 0, text)
        self.assertIn("health:    OK", text)
        self.assertIn("t-ok", md)
        self.assertIn("| t-ok | completed | verified (gate) |", md)
        with open(summary) as f:
            self.assertIn("orchestrator scheduled run", f.read())

    def test_failure_in_this_run_fails_the_job_and_an_old_one_does_not(self):
        self.put("bad.json", {"prompt": "what is 2+2", "id": "t-bad", "expected_answer": "99"})
        started = self.run_service()
        code, text, _md = ar.report(self.state, since=started)
        self.assertEqual(code, 1)
        self.assertIn("1 task(s) failed in this run", text)
        self.assertIn("t-bad", text)
        # the same result is old news on the next scheduled run: it must not fail the job again
        code2, text2, _md2 = ar.report(self.state, since=time.time() + 1)
        self.assertEqual(code2, 0, text2)

    def test_refused_queue_file_fails_the_job(self):
        self.put("ok.json", {"prompt": "hello", "id": "t-ok"})
        self.run_service()
        rejected = os.path.join(self.state, "data", "inbox", "rejected")
        os.makedirs(rejected, exist_ok=True)
        with open(os.path.join(rejected, "x.json"), "w") as f:
            json.dump({"id": "x"}, f)
        with open(os.path.join(rejected, "x.json.reason"), "w") as f:
            json.dump({"reason": "task needs a non-empty 'prompt'"}, f)
        code, text, _md = ar.report(self.state, since=time.time() + 1)
        self.assertEqual(code, 1)
        self.assertIn("refused", text)
        self.assertIn("non-empty 'prompt'", text)


class TestCheckpoint(Base):
    """The state branch is the only copy of the database: prove it is sound before saving."""

    def test_no_database_yet_is_fine(self):
        ok, message = ar.checkpoint(self.state)
        self.assertTrue(ok)
        self.assertIn("no database", message)

    def test_a_real_database_passes(self):
        self.put("ok.json", {"prompt": "hello", "id": "t-ok"})
        self.run_service()
        ok, message = ar.checkpoint(self.state)
        self.assertTrue(ok, message)
        self.assertEqual(message, "database ok")
        self.assertEqual(ar.main(["checkpoint", "--state", self.state]), 0)

    def test_a_corrupt_database_fails_the_check(self):
        dbdir = os.path.join(self.state, "data", "db")
        os.makedirs(dbdir)
        with open(os.path.join(dbdir, "state.db"), "wb") as f:
            f.write(b"this is not a sqlite database" * 10)
        ok, message = ar.checkpoint(self.state)
        self.assertFalse(ok)
        self.assertIn("database", message)
        self.assertEqual(ar.main(["checkpoint", "--state", self.state]), 1)


class TestDeployedWorkflow(Base):
    """The workflow file is the deployment; a quiet edit to it must not pass the suite."""

    def setUp(self):
        super().setUp()
        self.wf = os.path.join(ROOT, ".github", "workflows", "orchestrator-scheduled.yml")
        with open(self.wf) as f:
            self.text = f.read()

    def test_it_is_scheduled_and_never_overlaps(self):
        self.assertIn("schedule:", self.text)
        self.assertIn("cron:", self.text)
        self.assertIn("concurrency:", self.text)
        self.assertIn("group: orchestrator-service", self.text)
        self.assertIn("cancel-in-progress: false", self.text)

    def test_secrets_come_from_github_and_never_from_the_file(self):
        self.assertIn("${{ secrets.GEMINI_API_KEY }}", self.text)
        self.assertNotRegex(self.text, r"AIza[0-9A-Za-z_\-]{20,}")   # a literal Google key

    def test_state_is_restored_and_saved_on_the_state_branch(self):
        self.assertIn("refs/heads/$STATE_BRANCH", self.text)
        self.assertIn("git archive", self.text)
        self.assertIn("git push --force origin", self.text)
        self.assertIn("if: always()", self.text)          # state is saved even when the run failed
        self.assertIn("orchestrator.actions_run checkpoint", self.text)
        self.assertIn("steps.dbcheck.outcome == 'success'", self.text)

    def test_the_queue_is_declared_and_valid(self):
        qdir = os.path.join(ROOT, "queue")
        self.assertTrue(os.path.isdir(qdir))
        names = [n for n in os.listdir(qdir) if n.endswith(".json")]
        # Real tasks live in the private state repo; this directory only has to exist and be valid.
        out = ar.seed(self.state, qdir)
        self.assertEqual(out["invalid"], [])
        self.assertEqual(len(out["seeded"]), len(names))

    def test_ci_does_not_run_on_the_state_branch(self):
        with open(os.path.join(ROOT, ".github", "workflows", "ci.yml")) as f:
            ci = f.read()
        self.assertIn("orchestrator-state", ci)


if __name__ == "__main__":
    unittest.main()
