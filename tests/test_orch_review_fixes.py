"""Regression tests for the P2 review fix cycle.

One class per review item:
  1. CLI / close() shutdown policy (leave / kill / graceful)
  2. workerlib <-> ProcessRunner error-kind protocol
  3. verification timeouts must not accumulate lingering verifiers
  4. AcceptVerifier rejects results that are not JSON-serialisable
  5. heartbeat / log / result-file bounds
  6. status is read-only and separated from recovery
"""
import json
import os
import signal
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import orch_support  # noqa: E402,F401
from orch_support import ProcessBase, Base, wait_until  # noqa: E402
from orchestrator import Orchestrator  # noqa: E402
from orchestrator import models  # noqa: E402
from orchestrator.store import OrchestrationStore  # noqa: E402
from orchestrator.verification import (AcceptVerifier, CommandVerifier,  # noqa: E402
                                       VerificationContext, VerificationEngine)
from orchestrator.workers import ProcessRunner, ThreadRunner  # noqa: E402
from taskcore import TaskCore  # noqa: E402

ROOT = orch_support.ROOT


def alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    try:
        # a re-parented worker killed by another process may linger as a zombie;
        # a zombie is dead for our purposes
        with open("/proc/%d/stat" % pid) as f:
            return f.read().rsplit(")", 1)[1].split()[0] != "Z"
    except OSError:
        return False


def kill_tree(pid):
    try:
        os.killpg(os.getpgid(pid), signal.SIGKILL)
    except OSError:
        try:
            os.kill(pid, signal.SIGKILL)
        except OSError:
            pass


class ProcCase(ProcessBase):
    def worker(self, script, wid="w1", caps=(), conc=1, **kw):
        runner = ProcessRunner([sys.executable, orch_support.worker_script(script)], **kw)
        self.orch.register_worker(wid, capabilities=caps, max_concurrency=conc, runner=runner)
        return runner

    def wait_status(self, task_id, statuses, timeout=20.0):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            self.orch.tick()
            st = self.orch.core.get(task_id)["status"]
            if st in statuses:
                return st
            time.sleep(0.01)
        raise AssertionError("timed out waiting for %s in %s" % (task_id, statuses))

    def pid_of(self, task_id):
        a = self.orch.store.last_assignment(task_id)
        return None if a is None else a["pid"]


# --------------------------------------------------------------------- #
# 1. shutdown policy
# --------------------------------------------------------------------- #
class TestShutdownPolicy(ProcCase):
    def test_leave_detaches_without_killing_or_failing(self):
        self.make()
        self.worker("slow_worker.py", caps=["x"])
        t = self.orch.submit({"sleep": 5}, requires=["x"])
        self.orch.tick()
        pid = self.pid_of(t.task_id)
        self.assertTrue(alive(pid))
        self.orch.close(inflight="leave")
        try:
            self.assertTrue(alive(pid), "leave must not kill the worker")
            probe = TaskCore(self.db, clock=time.time, lease_seconds=20.0)
            try:
                self.assertEqual(probe.get(t.task_id)["status"], "running")
            finally:
                probe.close()
            st = OrchestrationStore(self.db, time.time)
            try:
                types = [e["type"] for e in st.events(task_id=t.task_id)]
                self.assertIn("attempt_detached", types)
                self.assertNotIn("attempt_interrupted", types)
                a = st.last_assignment(t.task_id)
                self.assertEqual(a["state"], "active", "leave must not fail the assignment")
            finally:
                st.close()
        finally:
            kill_tree(pid)

    def test_leave_detaches_cleanly_and_recovery_follows_lease_policy(self):
        """Deep 'leave' regression: not just PID survival.

        Detach a worker that is about to finish successfully. While detached
        it must keep every file it needs and finish normally; the task and
        assignment keep their identity (no failure, no extra attempt, no
        claimed completion); a later orchestrator never completes it on trust
        and recovers it only through the documented lease expiry.
        """
        self.make(lease_seconds=2.0)
        runner = self.worker("slow_worker.py", caps=["x"])
        t = self.orch.submit({"sleep": 0.8, "i": 7}, requires=["x"], max_attempts=3)
        self.orch.tick()
        a0 = self.orch.store.last_assignment(t.task_id)
        row0 = self.orch.core.get(t.task_id)
        pid = a0["pid"]
        aid = a0["assignment_id"]
        wd = os.path.join(self.workdir, aid)
        self.assertTrue(alive(pid))
        self.assertEqual(row0["status"], "running")

        self.orch.close(inflight="leave")
        # the supervisor released only its own handles; the files are untouched
        self.assertEqual(runner._files, {}, "parent log descriptors released")
        for name in ("spec.json", "stdout.log", "stderr.log"):
            self.assertTrue(os.path.exists(os.path.join(wd, name)), name)

        # the detached worker finishes on its own, using its workdir
        wait_until(lambda: not alive(pid), message="detached worker to finish")
        with open(os.path.join(wd, "result.json")) as f:
            data = json.load(f)
        self.assertEqual(data, {"ok": True, "result": {"i": 7}})
        self.assertTrue(os.path.exists(os.path.join(wd, "heartbeat")))
        self.assertTrue(os.path.exists(os.path.join(wd, "spec.json")))

        # state is exactly what it was: same attempt, nothing failed/completed
        probe = TaskCore(self.db, clock=time.time, lease_seconds=2.0)
        try:
            row = probe.get(t.task_id)
        finally:
            probe.close()
        self.assertEqual(row["status"], "running")
        self.assertEqual(row["attempts"], row0["attempts"])
        self.assertEqual(row["attempt_id"], row0["attempt_id"])
        st = OrchestrationStore(self.db, time.time)
        try:
            a = st.last_assignment(t.task_id)
            self.assertEqual(a["assignment_id"], aid)
            self.assertEqual(a["state"], "active")
            types = [e["type"] for e in st.events(task_id=t.task_id)]
            for bad in ("attempt_interrupted", "completed", "failed", "verified"):
                self.assertNotIn(bad, types)
            self.assertEqual(st.verifications_for(t.task_id), [])
        finally:
            st.close()

        # a successor orchestrator must not trust the orphan's result file...
        self.make(lease_seconds=2.0)
        self.worker("slow_worker.py", caps=["x"])
        self.orch.tick()
        self.assertEqual(self.status_of(t.task_id), "running", "never completed on trust")
        self.assertTrue(os.path.exists(os.path.join(wd, "result.json")),
                        "recovery before lease expiry must not delete artifacts")
        # ...and recovers only via lease expiry: requeued, no attempt consumed by recovery
        end = time.monotonic() + 15
        while time.monotonic() < end and self.status_of(t.task_id) == "running":
            self.orch.tick()
            time.sleep(0.05)
        row = self.orch.core.get(t.task_id)
        self.assertEqual(row["status"], "queued")
        self.assertEqual(row["attempts"], 1)
        self.assertEqual(self.orch.store.get_assignment(aid)["state"], "abandoned")
        self.assertIn("lease_expired",
                      [e["type"] for e in self.orch.store.events(task_id=t.task_id)])
        # the retry is a fresh attempt and completes normally
        self.assertEqual(self.wait_status(t.task_id, {"completed", "done", "succeeded"}, timeout=30)
                         in {"completed", "done", "succeeded"}, True)
        self.assertEqual(self.orch.core.get(t.task_id)["attempts"], 2)
        self.assertHealthy()

    def test_kill_kills_without_failing(self):
        self.make()
        self.worker("slow_worker.py", caps=["x"])
        t = self.orch.submit({"sleep": 5}, requires=["x"])
        self.orch.tick()
        pid = self.pid_of(t.task_id)
        self.orch.close(inflight="kill")
        wait_until(lambda: not alive(pid), message="worker to die")
        probe = TaskCore(self.db, clock=time.time, lease_seconds=20.0)
        try:
            self.assertEqual(probe.get(t.task_id)["status"], "running")
        finally:
            probe.close()

    def test_graceful_remains_the_default(self):
        self.make()
        self.worker("slow_worker.py", caps=["x"])
        t = self.orch.submit({"sleep": 5}, requires=["x"])
        self.orch.tick()
        pid = self.pid_of(t.task_id)
        self.orch.close()  # graceful == inflight "fail"
        wait_until(lambda: not alive(pid), message="worker to die")
        probe = TaskCore(self.db, clock=time.time, lease_seconds=20.0)
        try:
            self.assertEqual(probe.get(t.task_id)["status"], "queued")
        finally:
            probe.close()
        st = OrchestrationStore(self.db, time.time)
        try:
            types = [e["type"] for e in st.events(task_id=t.task_id)]
            self.assertIn("attempt_interrupted", types)
        finally:
            st.close()

    def test_invalid_policy_rejected(self):
        self.make()
        with self.assertRaises(Exception):
            self.orch.close(inflight="bogus")
        # still open and usable afterwards
        t = self.submit(requires=["x"])
        self.assertEqual(self.status_of(t.task_id), "queued")


class TestCliShutdownAndReadOnlyStatus(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="orch-clifix-")
        self.db = os.path.join(self.dir, "state.db")

    def tearDown(self):
        import shutil
        shutil.rmtree(self.dir, ignore_errors=True)

    def cli(self, *args, expect=0, global_args=()):
        p = subprocess.run([sys.executable, "-m", "orchestrator.cli", "--db", self.db]
                           + list(global_args) + list(args),
                           cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=120)
        if p.returncode != expect:
            raise AssertionError("cli %s exited %d\nstdout: %s\nstderr: %s"
                                 % (args, p.returncode, p.stdout.decode(), p.stderr.decode()))
        return p.stdout.decode()

    def dbval(self, sql, args=()):
        c = sqlite3.connect(self.db)
        try:
            return c.execute(sql, args).fetchone()[0]
        finally:
            c.close()

    def workers_file(self):
        path = os.path.join(self.dir, "workers.json")
        with open(path, "w") as f:
            json.dump({"workers": [{"id": "w1", "capabilities": ["x"], "max_concurrency": 1,
                                    "command": [sys.executable,
                                                orch_support.worker_script("slow_worker.py")]}]}, f)
        return path

    def test_bounded_run_leaves_inflight_status_stays_read_only(self):
        tid = json.loads(self.cli("submit", "--payload", '{"sleep": 8}',
                                  "--requires", "x"))["task_id"]
        wf = self.workers_file()
        # bounded sampling run: must not kill the worker or consume the attempt
        run = json.loads(self.cli("run", "--workers", wf, "--max-ticks", "3",
                                  global_args=("--lease-seconds", "0.5")))
        self.assertEqual(run["shutdown"], "leave")
        self.assertEqual(run["status"]["by_status"], {"running": 1})
        pid = self.dbval("SELECT pid FROM orch_assignments WHERE task_id=?", (tid,))
        self.assertTrue(alive(pid), "bounded run must leave the worker process alone")
        self.assertEqual(self.dbval("SELECT attempts FROM tasks WHERE id=?", (tid,)), 1)
        time.sleep(1.0)  # let the lease expire
        # status is read-only: an expired lease is reported, not recovered
        status = json.loads(self.cli("status", "--json"))
        self.assertEqual(status["tasks"]["by_status"], {"running": 1})
        self.assertEqual(self.dbval("SELECT count(*) FROM events WHERE type='lease_expired'"), 0)
        # an explicit graceful bounded run recovers and requeues safely
        run2 = json.loads(self.cli("run", "--workers", wf, "--max-ticks", "5",
                                   "--shutdown", "graceful"))
        self.assertEqual(run2["shutdown"], "graceful")
        self.assertEqual(run2["invariants"], [])
        self.assertEqual(self.dbval("SELECT status FROM tasks WHERE id=?", (tid,)), "queued")
        wait_until(lambda: not alive(pid), message="orphan worker to be killed by recovery")


# --------------------------------------------------------------------- #
# 2. workerlib <-> ProcessRunner error-kind protocol
# --------------------------------------------------------------------- #
class TestErrorKindProtocol(ProcCase):
    def test_timeout_kind_survives_process_boundary(self):
        self.make()
        self.worker("raise_timeout_worker.py", caps=["x"])
        t = self.orch.submit({}, requires=["x"], max_attempts=1)
        self.assertEqual(self.wait_status(t.task_id, {"failed"}), "failed")
        self.assertEqual(self.orch.store.get_task(t.task_id)["last_failure_kind"], "timeout")

    def test_permanent_kind_survives_process_boundary(self):
        self.make()
        self.worker("raise_permanent_worker.py", caps=["x"])
        t = self.orch.submit({}, requires=["x"], max_attempts=3)
        self.assertEqual(self.wait_status(t.task_id, {"failed"}), "failed")
        row = self.orch.core.get(t.task_id)
        self.assertEqual(row["attempts"], 1, "permanent failure must not retry")
        self.assertEqual(self.orch.store.get_task(t.task_id)["last_failure_kind"], "permanent")

    def test_unserialisable_result_is_malformed_output_not_crash(self):
        self.make()
        self.worker("unserializable_worker.py", caps=["x"])
        t = self.orch.submit({}, requires=["x"], max_attempts=1)
        self.assertEqual(self.wait_status(t.task_id, {"failed"}), "failed")
        meta = self.orch.store.get_task(t.task_id)
        self.assertEqual(meta["last_failure_kind"], "malformed_output")
        a = self.orch.store.last_assignment(t.task_id)
        self.assertIn("JSON-serialisable", a["error"])

    def test_inprocess_and_process_classification_agree(self):
        # the same exception class must classify identically on both runners
        self.make()
        fn_calls = []

        def boom(task):
            fn_calls.append(1)
            raise TimeoutError("in-process timeout")

        self.orch.register_worker("wt", capabilities=["x"], runner=ThreadRunner(boom))
        t = self.orch.submit({}, requires=["x"], max_attempts=1)
        end = time.monotonic() + 10
        while time.monotonic() < end and self.status_of(t.task_id) != "failed":
            self.orch.tick()
            time.sleep(0.01)
        self.assertEqual(self.orch.store.get_task(t.task_id)["last_failure_kind"], "timeout")


# --------------------------------------------------------------------- #
# 3. verification timeouts
# --------------------------------------------------------------------- #
_MISSING = object()


def vctx(acceptance, result=_MISSING):
    spec = models.TaskSpec({}, task_id="t_v", acceptance=acceptance)
    return VerificationContext(spec=spec, payload={},
                               result={"x": 1} if result is _MISSING else result,
                               task_id="t_v")


class TestVerificationTimeouts(unittest.TestCase):
    def test_hanging_verifier_times_out_then_backpressure(self):
        eng = VerificationEngine(timeout=0.3, max_lingering=2)
        eng.register_callable("hang", lambda ctx: time.sleep(20) or True)
        ctx = vctx({"name": "hang"})
        r1 = eng.verify(ctx)
        self.assertFalse(r1.passed)
        self.assertIn("timed out", r1.reasons[0])
        r2 = eng.verify(ctx)
        self.assertFalse(r2.passed)
        start = time.monotonic()
        r3 = eng.verify(ctx)  # must be refused immediately, not after another timeout
        self.assertLess(time.monotonic() - start, 0.2)
        self.assertFalse(r3.passed)
        self.assertIn("refused", r3.reasons[0])

    def test_timed_out_verifier_gets_cancel_event(self):
        eng = VerificationEngine(timeout=0.3, max_lingering=10)
        seen = []

        def coop(ctx):
            for _ in range(200):
                if ctx.cancel is not None and ctx.cancel.is_set():
                    seen.append(True)
                    return False
                time.sleep(0.02)
            return True

        eng.register_callable("coop", coop)
        r = eng.verify(vctx({"name": "coop"}))
        self.assertFalse(r.passed)
        self.assertIn("timed out", r.reasons[0])
        wait_until(lambda: seen, timeout=10, message="cooperative verifier to notice cancel")
        self.assertEqual(seen, [True])

    def test_command_verifier_is_killed_inline_and_lingers_not(self):
        eng = VerificationEngine(timeout=0.3, allow_spec_command=True)
        argv = [sys.executable, "-c", "import time; time.sleep(30)"]
        before = {t.ident for t in threading.enumerate() if t.name.startswith("verify-")}
        start = time.monotonic()
        r = eng.verify(vctx({"verifier": "command", "argv": argv, "timeout": 0.5}))
        self.assertLess(time.monotonic() - start, 10)
        self.assertFalse(r.passed)
        self.assertIn("timed out", r.reasons[0])
        after = {t.ident for t in threading.enumerate() if t.name.startswith("verify-")}
        self.assertEqual(after - before, set(),
                         "stoppable verifiers must not spawn lingering threads")


class TestVerificationTimeoutEndToEnd(ProcCase):
    def test_hanging_callable_fails_verification_not_the_loop(self):
        eng = VerificationEngine(timeout=0.3)
        eng.register_callable("hang", lambda ctx: time.sleep(20) or True)
        self.make(verification=eng)
        self.worker("sum_worker.py", caps=["x"])
        t = self.orch.submit({"items": [1, 2]}, requires=["x"], max_attempts=1,
                             acceptance={"name": "hang"})
        self.assertEqual(self.wait_status(t.task_id, {"failed"}, timeout=30), "failed")
        vs = self.orch.store.verifications_for(t.task_id)
        self.assertEqual(len(vs), 1)
        self.assertFalse(vs[0]["passed"])
        self.assertIn("timed out", json.loads(vs[0]["reasons"])[0])


# --------------------------------------------------------------------- #
# 4. AcceptVerifier JSON-serialisability
# --------------------------------------------------------------------- #
class TestAcceptVerifierJson(unittest.TestCase):
    def check(self, result):
        return AcceptVerifier().verify(vctx(None, result=result))

    def test_plain_json_result_accepted(self):
        self.assertTrue(self.check({"a": [1, 2.5, "x", None, True]}).passed)

    def test_none_result_rejected(self):
        self.assertFalse(self.check(None).passed)

    def test_non_serialisable_result_rejected(self):
        r = self.check({"handle": object()})
        self.assertFalse(r.passed)
        self.assertIn("JSON-serialisable", r.reasons[0])

    def test_nan_result_rejected(self):
        self.assertFalse(self.check(float("nan")).passed)
        self.assertFalse(self.check({"x": float("inf")}).passed)


class TestAcceptVerifierEndToEnd(Base):
    def test_unstorable_result_fails_verification(self):
        self.make()
        self.orch.register_worker("w1", capabilities=["x"],
                                  runner=ThreadRunner(lambda task: {"bad": object()}))
        t = self.submit(requires=["x"], max_attempts=1)
        end = time.monotonic() + 10
        while time.monotonic() < end and self.status_of(t.task_id) != "failed":
            self.orch.tick()
            time.sleep(0.01)
        self.assertEqual(self.status_of(t.task_id), "failed")
        self.assertEqual(self.orch.store.get_task(t.task_id)["last_failure_kind"],
                         "verification_failed")
        vs = self.orch.store.verifications_for(t.task_id)
        self.assertIn("JSON-serialisable", json.loads(vs[0]["reasons"])[0])
        self.assertHealthy()


# --------------------------------------------------------------------- #
# 5. heartbeat / log / result-file bounds
# --------------------------------------------------------------------- #
class TestArtifactBounds(ProcCase):
    def test_heartbeat_file_stays_one_line(self):
        self.make()
        self.worker("slow_worker.py", caps=["x"], keep_artifacts=True)
        t = self.orch.submit({"sleep": 2.5}, requires=["x"])
        self.assertTrue(self.orch.run_until_idle(timeout=30))
        self.assertEqual(self.status_of(t.task_id), "completed")
        a = self.orch.store.last_assignment(t.task_id)
        hb = os.path.join(self.orch.workdir, a["assignment_id"], "heartbeat")
        with open(hb) as f:
            lines = f.read().splitlines()
        self.assertLessEqual(len(lines), 2, "heartbeat must overwrite, not append: %r" % lines)

    def test_worker_logs_are_capped(self):
        self.make()
        self.worker("noisy_worker.py", caps=["x"], keep_artifacts=True, max_log_bytes=8192)
        t = self.orch.submit({}, requires=["x"])
        self.assertTrue(self.orch.run_until_idle(timeout=30))
        self.assertEqual(self.status_of(t.task_id), "completed")
        a = self.orch.store.last_assignment(t.task_id)
        d = os.path.join(self.orch.workdir, a["assignment_id"])
        for name in ("stdout.log", "stderr.log"):
            path = os.path.join(d, name)
            size = os.path.getsize(path)
            self.assertLessEqual(size, 8192, "%s grew to %d bytes" % (name, size))
            with open(path, "rb") as f:
                head = f.read(200)
            self.assertIn(b"truncated", head)

    def test_workerlib_enforces_result_cap(self):
        import orchestrator.workerlib as wl
        d = tempfile.mkdtemp(prefix="orch-wlib-")
        spec = {"payload": {}, "result_file": os.path.join(d, "r.json"),
                "heartbeat_file": os.path.join(d, "hb"), "max_result_bytes": 100}
        spec_path = os.path.join(d, "spec.json")
        with open(spec_path, "w") as f:
            json.dump(spec, f)
        rc = wl.main(lambda p, s: {"blob": "x" * 5000}, argv=["worker", spec_path])
        self.assertEqual(rc, 1)
        with open(spec["result_file"]) as f:
            data = json.load(f)
        self.assertFalse(data["ok"])
        self.assertEqual(data["kind"], "malformed_output")
        self.assertIn("exceeds limit", data["error"])

    def test_oversize_result_rejected_by_runner(self):
        # a worker that bypasses workerlib is still bounded on the read side
        self.make()
        self.worker("raw_big_result_worker.py", caps=["x"], max_result_bytes=4096)
        t = self.orch.submit({}, requires=["x"], max_attempts=1)
        self.assertEqual(self.wait_status(t.task_id, {"failed"}), "failed")
        self.assertEqual(self.orch.store.get_task(t.task_id)["last_failure_kind"],
                         "malformed_output")
        a = self.orch.store.last_assignment(t.task_id)
        self.assertIn("exceeds limit", a["error"])


# --------------------------------------------------------------------- #
# 6. read-only status vs recovery
# --------------------------------------------------------------------- #
class TestReadOnlyOpen(ProcCase):
    def test_read_only_open_does_not_recover_then_tick_does(self):
        self.make(lease_seconds=0.4)
        self.worker("slow_worker.py", caps=["x"])
        t = self.orch.submit({"sleep": 4}, requires=["x"])
        self.orch.tick()
        pid = self.pid_of(t.task_id)
        time.sleep(0.7)  # lease expired, worker still running
        try:
            before = len([e for e in self.orch.store.events()
                          if e["type"] == "orchestrator_started"])
            probe = Orchestrator(self.db, clock=time.time, lease_seconds=0.4,
                                 workdir=os.path.join(self.dir, "probe-work"))
            try:
                probe.start(recover=False)
                self.assertEqual(probe.core.get(t.task_id)["status"], "running",
                                 "read-only open must not recover expired leases")
                types = [e["type"] for e in probe.store.events(task_id=t.task_id)]
                self.assertNotIn("lease_expired", types)
                after = len([e for e in probe.store.events()
                             if e["type"] == "orchestrator_started"])
                self.assertEqual(before, after, "read-only open must not write audit events")
                # read-only is not ownership: while the owner is live, a tick that
                # would make this instance the operator of record is refused
                from orchestrator import OwnershipError
                with self.assertRaises(OwnershipError):
                    probe.tick()
                self.assertEqual(probe.core.get(t.task_id)["status"], "running")
                # once the owner releases the database, the same tick acquires
                # ownership and recovers the expired lease
                self.orch.close(inflight="leave")
                probe.tick()
                self.assertEqual(probe.core.get(t.task_id)["status"], "queued")
            finally:
                probe.close(inflight="leave")
                self.orch = None
        finally:
            kill_tree(pid)


if __name__ == "__main__":
    unittest.main(verbosity=2)
