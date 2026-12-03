"""Stage 3 tests: submit, status, supervisor, installer, unit file, CI files. All offline."""
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)
from orchestrator import submit as submit_mod, status as status_mod  # noqa: E402
from orchestrator.submit import SubmitError  # noqa: E402


def env():
    e = {k: v for k, v in os.environ.items() if k != "GEMINI_API_KEY"}
    e["PYTHONPATH"] = ROOT
    return e


def run(args, **kw):
    return subprocess.run([sys.executable, "-m"] + args, cwd=ROOT, env=env(),
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=60, **kw)


class Base(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.mkdtemp(prefix="orch-dep-")

    def tearDown(self):
        shutil.rmtree(self.d, ignore_errors=True)

    def wait(self, pred, timeout=30, msg="condition"):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if pred():
                return
            time.sleep(0.1)
        self.fail("timed out waiting for " + msg)


class TestSubmit(Base):
    def test_writes_wellformed_task(self):
        tid, path = submit_mod.submit("hello", self.d, max_attempts=2, expected_answer="x")
        doc = json.load(open(path))
        self.assertEqual(doc, {"prompt": "hello", "id": tid, "max_attempts": 2, "expected_answer": "x"})
        self.assertEqual(os.listdir(os.path.join(self.d, "inbox")), [tid + ".json"])

    def test_validation_errors(self):
        for kw in ({"prompt": ""}, {"prompt": "   "}, {"prompt": "x" * 100001},
                   {"prompt": "x", "task_id": "bad id"}, {"prompt": "x", "max_attempts": 0},
                   {"prompt": "x", "max_attempts": True}, {"prompt": "x", "max_attempts": 5000}):
            kw = dict(kw)
            p = kw.pop("prompt")
            with self.assertRaises(SubmitError, msg=str(kw)):
                submit_mod.submit(p, self.d, **kw)
        self.assertFalse(os.path.exists(os.path.join(self.d, "inbox")) and
                         os.listdir(os.path.join(self.d, "inbox")))

    def test_duplicate_id_refused(self):
        submit_mod.submit("a", self.d, task_id="same")
        with self.assertRaises(SubmitError):
            submit_mod.submit("b", self.d, task_id="same")

    def test_cli_success_and_plain_errors(self):
        r = run(["orchestrator.submit", "hi", "--base-dir", self.d, "--id", "t1"])
        self.assertEqual((r.returncode, r.stdout.strip()), (0, b"t1"))
        r = run(["orchestrator.submit", "", "--base-dir", self.d])
        self.assertEqual(r.returncode, 2)
        self.assertIn(b"error: prompt must be a non-empty string", r.stderr)
        self.assertNotIn(b"Traceback", r.stderr)
        r = run(["orchestrator.submit", "hi"])
        self.assertEqual(r.returncode, 2)
        self.assertIn(b"no inbox location", r.stderr)
        r = run(["orchestrator.submit", "hi", "--base-dir", self.d, "--max-attempts", "abc"])
        self.assertEqual(r.returncode, 2)

    def test_config_resolves_base_dir(self):
        cfgp = os.path.join(self.d, "c.json")
        json.dump({"base_dir": os.path.join(self.d, "b")}, open(cfgp, "w"))
        r = run(["orchestrator.submit", "hi", "--config", cfgp, "--id", "c1"])
        self.assertEqual(r.returncode, 0)
        self.assertTrue(os.path.exists(os.path.join(self.d, "b", "inbox", "c1.json")))

    def test_service_ignores_partial_tmp_files(self):
        inbox = os.path.join(self.d, "inbox")
        os.makedirs(inbox)
        open(os.path.join(inbox, ".half.1.tmp"), "w").write('{"prom')
        from orchestrator.service import Service
        s = Service({"base_dir": self.d, "exit_when_idle": True, "poll_interval": 0.01})
        s.run()
        self.assertEqual(os.listdir(os.path.join(self.d, "results")), [])
        self.assertEqual(os.listdir(os.path.join(inbox, "rejected")), [])


class TestStatus(Base):
    def test_empty_base_dir(self):
        info = status_mod.collect(self.d)
        self.assertFalse(info["service"]["alive"])
        self.assertEqual((info["queue_depth"], info["completed"], info["failed"]), (0, 0, 0))
        self.assertIn("NOT RUNNING", status_mod.render(info))

    def test_counts_after_run_with_failure_kinds(self):
        from orchestrator.service import Service
        from orchestrator.modelclient import MockModelClient
        submit_mod.submit("ok", self.d, task_id="good")
        submit_mod.submit("bad", self.d, task_id="bad", max_attempts=1, expected_answer="nope")
        Service({"base_dir": self.d, "exit_when_idle": True, "poll_interval": 0.01},
                client=MockModelClient(default='{"answer": "fine"}')).run()
        info = status_mod.collect(self.d)
        self.assertEqual((info["completed"], info["failed"], info["queue_depth"]), (1, 1, 0))
        self.assertEqual(info["failure_kinds"], {"verification_failed": 1})
        self.assertEqual(info["last_failure"]["id"], "bad")
        self.assertIn("verification_failed=1", status_mod.render(info))
        self.assertFalse(info["service"]["alive"])  # finished and stopped

    def test_json_flag_and_check_exit_codes(self):
        r = run(["orchestrator.status", "--base-dir", self.d, "--json"])
        self.assertEqual(r.returncode, 0)
        doc = json.loads(r.stdout)
        for k in ("queue_depth", "completed", "failed", "failure_kinds", "workers", "last_error", "service"):
            self.assertIn(k, doc)
        r = run(["orchestrator.status", "--base-dir", self.d, "--check"])
        self.assertEqual(r.returncode, 1)
        self.assertTrue(r.stdout.startswith(b"DOWN"))

    def test_stale_heartbeat_and_dead_pid_are_not_alive(self):
        p = os.path.join(self.d, "status.json")
        json.dump({"pid": os.getpid(), "state": "running", "updated_at": time.time() - 120,
                   "workers": 2}, open(p, "w"))
        self.assertFalse(status_mod.collect(self.d)["service"]["alive"])
        dead = subprocess.Popen([sys.executable, "-c", "pass"])
        dead.wait()
        json.dump({"pid": dead.pid, "state": "running", "updated_at": time.time(), "workers": 2},
                  open(p, "w"))
        info = status_mod.collect(self.d)
        self.assertFalse(info["service"]["alive"])
        self.assertEqual(info["workers"], 0)
        json.dump({"pid": os.getpid(), "state": "running", "updated_at": time.time(), "workers": 2},
                  open(p, "w"))
        self.assertTrue(status_mod.collect(self.d)["service"]["alive"])

    def test_last_error_surfaced(self):
        json.dump({"pid": os.getpid(), "state": "running", "updated_at": time.time(), "workers": 1,
                   "last_error": {"at": time.time(), "type": "OSError", "message": "disk full"}},
                  open(os.path.join(self.d, "status.json"), "w"))
        self.assertIn("disk full", status_mod.render(status_mod.collect(self.d)))


class TestServiceHeartbeatAndErrors(Base):
    def test_loop_error_is_recorded_and_service_survives(self):
        from orchestrator.service import Service
        submit_mod.submit("x", self.d, task_id="t")
        s = Service({"base_dir": self.d, "exit_when_idle": True, "poll_interval": 0.01})
        real = s.export_results
        calls = {"n": 0}

        def flaky():
            calls["n"] += 1
            if calls["n"] == 1:
                raise OSError("simulated disk error")
            return real()
        s.export_results = flaky
        self.assertEqual(s.run(), "idle")
        self.assertEqual(s.error_count, 1)
        st = json.load(open(os.path.join(self.d, "status.json")))
        self.assertEqual(st["state"], "stopped")
        self.assertEqual(st["last_error"]["type"], "OSError")
        self.assertTrue(os.path.exists(os.path.join(self.d, "results", "t.json")))

    def test_persistent_errors_exit_nonzero_for_supervisor(self):
        from orchestrator.service import Service
        submit_mod.submit("x", self.d, task_id="t")
        s = Service({"base_dir": self.d, "exit_when_idle": False, "poll_interval": 0.01})

        def broken():
            raise RuntimeError("always")
        s.export_results = broken
        s.export_results_safe = lambda: None
        self.assertEqual(s.run(), "too_many_errors")


class TestSupervisor(Base):
    def sup(self, extra, **kw):
        e = env()
        e.update({"ORCH_CONFIG": os.path.join(self.d, "c.json"), "ORCH_RESTART_DELAY": "1",
                  "ORCH_MAX_DELAY": "1"})
        e.update(extra)
        return subprocess.Popen(["sh", os.path.join(ROOT, "deploy", "supervisor.sh")], env=e,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, **kw)

    def test_restarts_crashing_child_and_stops_on_sigterm(self):
        log = os.path.join(self.d, "runs")
        script = os.path.join(self.d, "crash.sh")
        open(script, "w").write("#!/bin/sh\necho run >> %s\nexit 3\n" % log)
        os.chmod(script, 0o755)
        p = self.sup({"ORCH_CMD": script})
        self.wait(lambda: os.path.exists(log) and len(open(log).read().split()) >= 3, 30, "3 restarts")
        p.send_signal(signal.SIGTERM)
        out, _ = p.communicate(timeout=20)
        self.assertEqual(p.returncode, 0)
        self.assertIn(b"supervisor stopped", out)
        n = len(open(log).read().split())
        time.sleep(2.5)
        self.assertEqual(len(open(log).read().split()), n, "restarted after being stopped")

    def test_sigterm_reaches_child_and_escalates_to_kill(self):
        pidf = os.path.join(self.d, "child.pid")
        script = os.path.join(self.d, "stubborn.sh")
        open(script, "w").write("#!/bin/sh\ntrap '' TERM\necho $$ > %s\nwhile :; do sleep 1; done\n" % pidf)
        os.chmod(script, 0o755)
        p = self.sup({"ORCH_CMD": script, "ORCH_STOP_TIMEOUT": "2"})
        self.wait(lambda: os.path.exists(pidf) and open(pidf).read().strip(), 10, "child start")
        cpid = int(open(pidf).read())
        p.send_signal(signal.SIGTERM)
        out, _ = p.communicate(timeout=30)
        self.assertEqual(p.returncode, 0)
        self.assertIn(b"SIGKILL", out)
        time.sleep(0.5)
        with self.assertRaises(ProcessLookupError):
            os.kill(cpid, 0)

    def test_real_service_killed_9_is_restarted_and_finishes_work(self):
        cfg = {"base_dir": os.path.join(self.d, "data"), "poll_interval": 0.02,
               "lease_seconds": 2, "ownership_ttl": 2, "model": "mock"}
        json.dump(cfg, open(os.path.join(self.d, "c.json"), "w"))
        p = self.sup({})
        try:
            self.wait(lambda: status_mod.collect(cfg["base_dir"])["service"]["alive"], 30, "service up")
            first = status_mod.collect(cfg["base_dir"])["service"]["pid"]
            os.kill(first, signal.SIGKILL)
            submit_mod.submit("after crash", cfg["base_dir"], task_id="t1")
            self.wait(lambda: os.path.exists(os.path.join(cfg["base_dir"], "results", "t1.json")),
                      60, "task completed after restart")
            info = status_mod.collect(cfg["base_dir"])
            self.assertTrue(info["service"]["alive"])
            self.assertNotEqual(info["service"]["pid"], first)
            self.assertEqual(info["completed"], 1)
        finally:
            p.send_signal(signal.SIGTERM)
            p.communicate(timeout=60)

    def test_env_file_is_loaded_and_missing_one_is_an_error(self):
        out_file = os.path.join(self.d, "seen")
        envf = os.path.join(self.d, "e.env")
        open(envf, "w").write("MY_SECRET_FOR_TEST=abc123\n")
        script = os.path.join(self.d, "show.sh")
        open(script, "w").write("#!/bin/sh\necho \"$MY_SECRET_FOR_TEST\" > %s\nsleep 30\n" % out_file)
        os.chmod(script, 0o755)
        p = self.sup({"ORCH_CMD": script, "ORCH_ENV_FILE": envf})
        self.wait(lambda: os.path.exists(out_file) and open(out_file).read().strip(), 10, "env")
        self.assertEqual(open(out_file).read().strip(), "abc123")
        p.send_signal(signal.SIGTERM)
        p.communicate(timeout=60)
        p2 = self.sup({"ORCH_CMD": script, "ORCH_ENV_FILE": os.path.join(self.d, "nope.env")})
        out, _ = p2.communicate(timeout=20)
        self.assertEqual(p2.returncode, 2)


class TestInstallAndFiles(Base):
    def test_install_shell_mode_end_to_end(self):
        prefix = os.path.join(self.d, "inst")
        r = subprocess.run(["sh", os.path.join(ROOT, "deploy", "install.sh"), "--prefix", prefix,
                            "--mode", "shell"], env=env(), stdout=subprocess.PIPE,
                           stderr=subprocess.STDOUT, timeout=90)
        out = r.stdout.decode()
        try:
            self.assertEqual(r.returncode, 0, out)
            self.assertIn("VERIFIED: service is alive", out)
            cfg = os.path.join(prefix, "config.json")
            json.load(open(cfg))
            self.assertEqual(oct(os.stat(os.path.join(prefix, "orchestrator.env")).st_mode & 0o777), "0o600")
            # use the installed copy, not the repo
            e = {k: v for k, v in env().items() if k != "PYTHONPATH"}
            e["PYTHONPATH"] = os.path.join(prefix, "app")
            s = subprocess.run([sys.executable, "-m", "orchestrator.submit", "via install", "--config", cfg,
                                "--id", "i1"], env=e, cwd=self.d, stdout=subprocess.PIPE, timeout=30)
            self.assertEqual(s.returncode, 0)
            self.wait(lambda: os.path.exists(os.path.join(prefix, "data", "results", "i1.json")), 30, "result")
        finally:
            subprocess.run(["sh", os.path.join(prefix, "stop.sh")], timeout=90,
                           stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        self.assertFalse(status_mod.collect(os.path.join(prefix, "data"))["service"]["alive"])

    def test_install_keeps_existing_config_and_rejects_bad_mode(self):
        prefix = os.path.join(self.d, "inst2")
        os.makedirs(prefix)
        open(os.path.join(prefix, "config.json"), "w").write('{"base_dir": "%s", "workers": 5}' % self.d)
        r = subprocess.run(["sh", os.path.join(ROOT, "deploy", "install.sh"), "--prefix", prefix,
                            "--mode", "shell", "--no-start"], env=env(), stdout=subprocess.PIPE,
                           stderr=subprocess.STDOUT, timeout=60)
        self.assertEqual(r.returncode, 0, r.stdout.decode())
        self.assertEqual(json.load(open(os.path.join(prefix, "config.json")))["workers"], 5)
        r = subprocess.run(["sh", os.path.join(ROOT, "deploy", "install.sh"), "--mode", "bogus"],
                           env=env(), stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=30)
        self.assertEqual(r.returncode, 2)

    def test_systemd_unit_rendering_and_contract(self):
        unit = open(os.path.join(ROOT, "deploy", "orchestrator.service")).read()
        for needle in ("Restart=always", "ExecStart=@PYTHON@ -m orchestrator.service @CONFIG@",
                       "EnvironmentFile=-@ENV_FILE@", "PYTHONPATH=@APP_DIR@", "TimeoutStopSec=",
                       "[Install]"):
            self.assertIn(needle, unit)
        # every placeholder the installer fills exists, and vice versa
        install = open(os.path.join(ROOT, "deploy", "install.sh")).read()
        import re
        for ph in set(re.findall(r"@[A-Z_]+@", unit)):
            self.assertIn(ph, install, ph)
        # the supervisor documents the same variables the unit uses
        sup = open(os.path.join(ROOT, "deploy", "supervisor.sh")).read()
        for var in ("ORCH_CONFIG", "ORCH_PYTHON", "ORCH_APP_DIR", "ORCH_ENV_FILE"):
            self.assertIn(var, sup)
        if shutil.which("systemd-analyze"):
            rendered = os.path.join(self.d, "orchestrator.service")
            open(rendered, "w").write(unit.replace("@APP_DIR@", "/tmp").replace("@ENV_FILE@", "/tmp/e")
                                      .replace("@WORKDIR@", "/tmp").replace("@PYTHON@", sys.executable)
                                      .replace("@CONFIG@", "/tmp/c.json").replace("@WANTED_BY@", "multi-user.target"))
            r = subprocess.run(["systemd-analyze", "verify", rendered], stdout=subprocess.PIPE,
                               stderr=subprocess.STDOUT, timeout=30)
            self.assertNotIn(b"Unknown key", r.stdout)

    def test_shell_scripts_parse(self):
        for f in ("deploy/install.sh", "deploy/supervisor.sh", "ci.sh"):
            r = subprocess.run(["sh", "-n", os.path.join(ROOT, f)], stderr=subprocess.PIPE)
            self.assertEqual(r.returncode, 0, f + r.stderr.decode())

    def test_ci_files(self):
        wf = open(os.path.join(ROOT, ".github", "workflows", "ci.yml")).read()
        self.assertIn("python3 -m unittest discover tests", wf)
        self.assertIn("pull_request", wf)
        self.assertIn("push", wf)
        self.assertNotIn("pip install", wf)
        ci = open(os.path.join(ROOT, "ci.sh")).read()
        self.assertIn("python", ci)
        self.assertIn("unittest discover tests", ci)
        self.assertTrue(os.access(os.path.join(ROOT, "ci.sh"), os.X_OK))


if __name__ == "__main__":
    unittest.main(verbosity=2)
