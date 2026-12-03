"""Regression tests for the P2 E1 ownership-guard hardening (final audit).

The four gaps these tests pin down:

1. Lease renewal during long operations: the orchestrator's own ownership
   lease must keep renewing through a long tick / verification / shutdown -
   renewing only the *task* lease is not enough.
2. Real write fencing: ownership is validated transactionally with the write
   itself (store._check_fence inside BEGIN IMMEDIATE, TaskCore write_fence
   hook), so a fenced-out orchestrator cannot write even in the race window
   between a passed _ensure_owner() and the write.
3. close() ordering: the ownership lease is released LAST, after every
   shutdown write; takeover is impossible mid-close but immediate after a
   clean close (no TTL wait).
4. Duplicate instance_id: a live lease is owned by its token, not its name -
   a second orchestrator reusing the same instance_id is refused.

Ownership expiry is wall-clock by design (a fake task clock must not make a
live owner look dead), so these tests use small real TTLs and real sleeps.
"""
import os
import sqlite3
import sys
import threading
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import orch_support  # noqa: E402,F401
from orchestrator import Orchestrator, OwnershipError, FencingError  # noqa: E402
from orchestrator.verification import VerificationEngine  # noqa: E402
from orchestrator.workers import ScriptedRunner  # noqa: E402
from orchestrator.store import OwnershipConflict  # noqa: E402
from taskcore import FencingError as CoreFencingError  # noqa: E402


class Base(orch_support.Base):
    def second(self, **kw):
        kw.setdefault("clock", self.clk)
        kw.setdefault("lease_seconds", self.lease_seconds)
        kw.setdefault("workdir", os.path.join(self.dir, "work2"))
        return Orchestrator(self.db, **kw)

    def third(self, **kw):
        kw.setdefault("clock", self.clk)
        kw.setdefault("lease_seconds", self.lease_seconds)
        kw.setdefault("workdir", os.path.join(self.dir, "work3"))
        return Orchestrator(self.db, **kw)

    def owner_row(self):
        c = sqlite3.connect(self.db)
        try:
            return c.execute("SELECT * FROM orch_owner WHERE id=1").fetchone()
        finally:
            c.close()


class TestRenewalDuringLongOperations(Base):
    """Gap 1: the ownership lease survives operations longer than the TTL."""

    def test_ownership_renewed_during_long_verification(self):
        eng = VerificationEngine()
        entered = threading.Event()

        def slow_verifier(vctx):
            entered.set()
            time.sleep(2.0)          # far longer than the 0.8s ownership TTL
            return True

        eng.register_callable("slow", slow_verifier)
        o1 = self.make(ownership_ttl=0.8, verification=eng)
        o1.start()
        r = ScriptedRunner()
        o1.register_worker("w1", capabilities=["x"], runner=r)
        t = o1.submit({"n": 1}, requires=["x"],
                      acceptance={"verifier": "callable", "name": "slow"})
        o1.tick()                    # dispatch -> running
        self.assertEqual(self.status_of(t.task_id), "running")
        r.finish(r.started[-1], {"ok": 1})
        hb_before = self.owner_row()[4]  # heartbeat_at

        tick_thread = threading.Thread(target=o1.tick)
        tick_thread.start()
        # wait until the verifier is actually blocking inside the tick, then
        # sit past the point where the un-renewed lease would have expired
        self.assertTrue(entered.wait(timeout=5.0))
        time.sleep(1.2)              # > ownership_ttl since the tick began
        # the lease is still o1's and still being renewed
        row = self.owner_row()
        self.assertEqual(row[1], o1.instance_id)
        self.assertGreater(row[4], hb_before, "ownership lease was not renewed")
        # a takeover attempt while the long operation runs is refused
        o2 = self.second()
        try:
            with self.assertRaises(OwnershipError):
                o2.start()
        finally:
            o2.close(graceful=False)
        tick_thread.join(timeout=15.0)
        # the verified completion landed normally under the renewed lease
        self.assertEqual(self.status_of(t.task_id), "completed")
        self.assertTrue(o1.owns())
        self.assertEqual(o1.check_invariants(), [])


class TestWriteFencing(Base):
    """Gap 2: after losing ownership, NO write lands - checked transactionally."""

    def test_no_writes_after_ownership_loss(self):
        o1 = self.make(ownership_ttl=0.3)
        o1.start()
        t = o1.submit({})
        time.sleep(0.45)             # o1 goes silent; its lease expires
        o2 = self.second()
        try:
            o2.start()               # legitimate takeover of the expired lease
            self.assertTrue(o2.owns())
            # the entry-point guard refuses every public mutation...
            with self.assertRaises(OwnershipError):
                o1.submit({})
            with self.assertRaises(OwnershipError):
                o1.cancel(t.task_id)
            with self.assertRaises(OwnershipError):
                o1.tick()
            with self.assertRaises(OwnershipError):
                o1.register_worker("w9", capabilities=["x"])
            # ...and even bypassing it, the transactional fence refuses every
            # write at both layers:
            with self.assertRaises(FencingError):
                o1.store.update_task(t.task_id, last_failure_kind="forged")
            with self.assertRaises(FencingError):
                o1.store.create_assignment("as_forged", t.task_id, "w9")
            with self.assertRaises(FencingError):
                o1.store.event("forged", task_id=t.task_id)
            with self.assertRaises(FencingError):
                o1.store.meta_set("forged", "1")
            with self.assertRaises(CoreFencingError):
                o1.core.enqueue({})
            with self.assertRaises(CoreFencingError):
                o1.core.cancel(t.task_id, reason="forged")
            # nothing landed
            self.assertEqual(o2.core.counts(), {"queued": 1})
            self.assertIsNone(o2.store.get_assignment("as_forged"))
            self.assertEqual(o2.store.events(type_="forged"), [])
            self.assertIsNone(o2.store.get_task(t.task_id)["last_failure_kind"])
            self.assertIsNone(o2.store.meta_get("forged"))
            self.assertEqual(o2.check_invariants(), [])
        finally:
            o2.close(graceful=False)
            self.orch = None

    def test_write_fence_closes_the_check_then_write_race(self):
        """A writer thread hammering the store must not land a single write
        once the lease is gone - the fence checks inside the write tx, so the
        validation/write pair is atomic."""
        o1 = self.make(ownership_ttl=0.3)
        o1.start()
        t = o1.submit({})
        stop = threading.Event()

        def probe():
            while not stop.is_set():
                try:
                    o1.store.event("probe", task_id=t.task_id)
                except Exception:
                    return             # fenced: the first refusal ends the loop
                time.sleep(0.01)

        th = threading.Thread(target=probe)
        th.start()
        time.sleep(0.45)               # lease expires; probes start failing here
        o2 = self.second()
        try:
            o2.start()                 # takeover
            time.sleep(0.2)
        finally:
            stop.set()
            th.join(timeout=5.0)
        try:
            acq_seq = o2.store.events(type_="ownership_acquired")[-1]["seq"]
            early = [e for e in o2.store.events(type_="probe") if e["seq"] < acq_seq]
            late = [e for e in o2.store.events(type_="probe") if e["seq"] > acq_seq]
            self.assertTrue(early, "sanity: probes landed while o1 was the live owner")
            self.assertEqual(late, [], "a fenced-out orchestrator wrote after takeover")
            self.assertTrue(o2.owns())
            self.assertEqual(o2.check_invariants(), [])
        finally:
            o2.close(graceful=False)
            self.orch = None


class TestCloseOrdering(Base):
    """Gap 3: close() releases ownership LAST; takeover waits for the writes,
    then needs no TTL."""

    def test_takeover_impossible_mid_close_immediate_after(self):
        o1 = self.make()
        o1.start()
        r = SlowKillRunner(delay=1.2)
        o1.register_worker("w1", capabilities=["x"], runner=r)
        t = o1.submit({"n": 1}, requires=["x"])
        o1.tick()
        self.assertEqual(self.status_of(t.task_id), "running")

        close_error = []

        def do_close():
            try:
                o1.close(inflight="fail")
            except Exception as e:  # noqa: BLE001
                close_error.append(e)

        th = threading.Thread(target=do_close)
        th.start()
        # wait until close() is genuinely inside its shutdown write path
        self.assertTrue(r.kill_entered.wait(timeout=5.0))
        # mid-close: the lease is still o1's, a successor is refused
        row = self.owner_row()
        self.assertIsNotNone(row)
        self.assertEqual(row[1], o1.instance_id)
        o2 = self.second()
        try:
            with self.assertRaises(OwnershipError):
                o2.start()
        finally:
            o2.close(graceful=False)
        th.join(timeout=15.0)
        self.assertEqual(close_error, [])
        # after the clean close: the shutdown writes committed (the running
        # attempt was failed retryable -> queued again), the lease is gone...
        self.assertIsNone(self.owner_row())
        self.assertEqual(o1_status(self.db, t.task_id), "queued")
        # ...and a successor takes over IMMEDIATELY, without waiting out the TTL
        o3 = self.third()
        try:
            o3.start()
            self.assertTrue(o3.owns())
            self.assertEqual(o3.check_invariants(), [])
        finally:
            o3.close(graceful=False)

    def test_clean_close_releases_without_ttl_wait(self):
        o1 = self.make(ownership_ttl=60.0)   # long TTL: only a real release lets o2 in
        o1.start()
        o1.close()
        self.assertIsNone(self.owner_row())
        o2 = self.second()
        try:
            o2.start()                        # succeeds at once, no 60s wait
            self.assertTrue(o2.owns())
        finally:
            o2.close(graceful=False)


class TestDuplicateInstanceId(Base):
    """Gap 4: a live lease belongs to its token, never to the instance_id."""

    def test_same_instance_id_cannot_take_a_live_lease(self):
        o1 = self.make(instance_id="orch-dup")
        o1.start()
        self.assertTrue(o1.owns())
        o2 = self.second(instance_id="orch-dup")
        try:
            # name equality is not ownership: start is refused like any contender
            with self.assertRaises(OwnershipError):
                o2.start()
            # and the raw primitive refuses a live-row takeover under the same name
            with self.assertRaises(OwnershipConflict) as cm:
                o2.store.owner_acquire("orch-dup", "own_impostor", 30.0)
            self.assertEqual(cm.exception.holder, "orch-dup")
            self.assertEqual(self.owner_row()[1], "orch-dup")
            self.assertTrue(o1.owns())
            self.assertFalse(o2.owns())
        finally:
            o2.close(graceful=False)
        # after a clean close the same name is free again: identity is the
        # token + live lease, not the string
        o1.close()
        o3 = self.third(instance_id="orch-dup")
        try:
            o3.start()
            self.assertTrue(o3.owns())
        finally:
            o3.close(graceful=False)
            self.orch = None


class SlowKillRunner(ScriptedRunner):
    """Scripted runner whose kill() blocks, so close() spends real time inside
    its shutdown write path."""

    def __init__(self, delay):
        super().__init__()
        self.delay = delay
        self.kill_entered = threading.Event()

    def kill(self, ctx):
        self.kill_entered.set()
        time.sleep(self.delay)
        super().kill(ctx)


def o1_status(db, task_id):
    c = sqlite3.connect(db)
    try:
        return c.execute("SELECT status FROM tasks WHERE id=?", (task_id,)).fetchone()[0]
    finally:
        c.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
