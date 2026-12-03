"""Shared helpers for the P2 orchestration tests."""
import json
import os
import shutil
import sys
import tempfile
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
for p in (ROOT, HERE):
    if p not in sys.path:
        sys.path.insert(0, p)

from orchestrator import Orchestrator                       # noqa: E402
from orchestrator.workers import ScriptedRunner             # noqa: E402

WORKERS = os.path.join(HERE, "workers")


def worker_script(name):
    path = os.path.join(WORKERS, name)
    if not os.path.exists(path):
        raise AssertionError("missing worker script %s" % path)
    return path


def wait_until(predicate, timeout=15.0, interval=0.01, message="condition"):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if predicate():
            return True
        time.sleep(interval)
    raise AssertionError("timed out waiting for %s" % message)


class Clock:
    """Controllable clock: time only moves when a test moves it."""

    def __init__(self, start=1000.0):
        self.t = float(start)

    def __call__(self):
        return self.t

    def adv(self, d):
        self.t += d
        return self.t


class Base(unittest.TestCase):
    lease_seconds = 10.0

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="orch-test-")
        self.db = os.path.join(self.dir, "state.db")
        self.workdir = os.path.join(self.dir, "work")
        self.clk = Clock()
        self.orch = None

    def tearDown(self):
        if self.orch is not None:
            try:
                self.orch.close()
            except Exception:
                pass
        shutil.rmtree(self.dir, ignore_errors=True)

    def make(self, **kw):
        kw.setdefault("clock", self.clk)
        kw.setdefault("lease_seconds", self.lease_seconds)
        kw.setdefault("workdir", self.workdir)
        kw.setdefault("poll_interval", 0.005)
        o = Orchestrator(self.db, **kw)
        self.orch = o
        return o

    def scripted(self, wid="w1", caps=(), conc=1, **kw):
        r = ScriptedRunner()
        self.orch.register_worker(wid, capabilities=caps, max_concurrency=conc, runner=r, **kw)
        return r

    def submit(self, payload=None, **kw):
        return self.orch.submit({} if payload is None else payload, **kw)

    def attempt(self, runner):
        self.assertTrue(runner.started, "runner never received an attempt")
        return runner.started[-1]

    def status_of(self, task_id):
        return self.orch.core.get(task_id)["status"]

    def events(self, task_id=None, type_=None):
        return self.orch.store.events(task_id=task_id, type_=type_)

    def assertHealthy(self):
        self.assertEqual(self.orch.check_invariants(), [])


class ProcessBase(Base):
    """Real clock, real subprocesses."""

    lease_seconds = 20.0

    def setUp(self):
        Base.setUp(self)
        self.clk = time.time

    def make(self, **kw):
        kw.setdefault("clock", time.time)
        kw.setdefault("lease_seconds", self.lease_seconds)
        kw.setdefault("workdir", self.workdir)
        kw.setdefault("poll_interval", 0.01)
        kw.setdefault("default_attempt_timeout", 30.0)
        o = Orchestrator(self.db, **kw)
        self.orch = o
        return o
