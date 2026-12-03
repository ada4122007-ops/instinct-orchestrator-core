"""check_invariants() across every scenario touched by this hardening pass.

Run from the P2 root: python3 verify_scenarios.py
Prints one line per scenario with the exact list check_invariants() returned.
"""
import os
import shutil
import sys
import tempfile
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(HERE, "tests"))

import orch_support  # noqa: E402
from orchestrator import Orchestrator, OwnershipError  # noqa: E402
from orchestrator import models  # noqa: E402
from orchestrator.verification import VerificationEngine  # noqa: E402
from orchestrator.workers import ScriptedRunner  # noqa: E402


def fresh():
    d = tempfile.mkdtemp(prefix="orch-verify-")
    return d, os.path.join(d, "state.db"), os.path.join(d, "work")


def report(name, orch, extra=""):
    bad = orch.check_invariants()
    print("%-58s check_invariants() = %r%s" % (name, bad, extra))
    return not bad


def s1_long_verification():
    d, db, work = fresh()
    clk = orch_support.Clock()
    eng = VerificationEngine()
    entered = threading.Event()

    def slow(_ctx):
        entered.set()
        time.sleep(1.5)
        return True

    eng.register_callable("slow", slow)
    o = Orchestrator(db, clock=clk, lease_seconds=10.0, workdir=work,
                     poll_interval=0.005, ownership_ttl=0.8, verification=eng)
    try:
        o.start()
        r = ScriptedRunner()
        o.register_worker("w1", capabilities=["x"], runner=r)
        t = o.submit({"n": 1}, requires=["x"],
                     acceptance={"verifier": "callable", "name": "slow"})
        o.tick()
        r.finish(r.started[-1], {"ok": 1})
        th = threading.Thread(target=o.tick)
        th.start()
        entered.wait(timeout=5.0)
        time.sleep(1.0)
        th.join(timeout=20.0)
        return report("S1 long verification inside tick (renewal)", o,
                      " status=%s" % o.core.get(t.task_id)["status"])
    finally:
        o.close()
        shutil.rmtree(d, ignore_errors=True)


def s2_deferred_recovery():
    d, db, work = fresh()
    clk = orch_support.Clock()
    o = Orchestrator(db, clock=clk, lease_seconds=10.0, workdir=work,
                     poll_interval=0.005, ownership_ttl=0.8)
    try:
        o.start(recover=False)
        o.core.enqueue({"n": 1})          # TaskCore-only row: recovery adopts it
        real = o._recover

        def slow():
            time.sleep(1.5)
            real()

        o._recover = slow
        th = threading.Thread(target=o.tick)
        th.start()
        th.join(timeout=20.0)
        return report("S2 deferred recovery after start(recover=False)", o,
                      " adopted=%d" % len(o.store.task_ids()))
    finally:
        o.close()
        shutil.rmtree(d, ignore_errors=True)


def s3_recovery_fenced_out():
    d, db, work = fresh()
    clk = orch_support.Clock()
    o = Orchestrator(db, clock=clk, lease_seconds=10.0, workdir=work,
                     poll_interval=0.005, ownership_ttl=0.8)
    try:
        o.start(recover=False)
        o.core.enqueue({"n": 1})
        real = o._recover

        def lose():
            import sqlite3
            c = sqlite3.connect(db)
            c.execute("DELETE FROM orch_owner WHERE id=1")
            c.commit()
            c.close()
            real()

        o._recover = lose
        raised = None
        try:
            o.tick()
        except OwnershipError as e:
            raised = type(e).__name__
        return report("S3 ownership lost during deferred recovery", o,
                      " raised=%s recovered_flag=%s adopted=%d"
                      % (raised, o._recovered, len(o.store.task_ids())))
    finally:
        o.close()
        shutil.rmtree(d, ignore_errors=True)


def s4_terminate_blocked():
    d, db, work = fresh()
    clk = orch_support.Clock()
    o = Orchestrator(db, clock=clk, lease_seconds=10.0, workdir=work, poll_interval=0.005)
    try:
        o.start()
        t = o.submit({}, deadline=clk() - 5.0)
        o.store.create_assignment("as_leftover", t.task_id, "w_leftover", now=clk(),
                                  state=models.RESERVED)
        clk.adv(10.0)
        rep = o.tick()
        return report("S4 terminate blocked by a live assignment", o,
                      " status=%s attempts=%d failed_report=%d live=%d"
                      % (o.core.get(t.task_id)["status"],
                         o.core.get(t.task_id)["attempts"], rep.failed,
                         len(o.store.live_assignments())))
    finally:
        o.close()
        shutil.rmtree(d, ignore_errors=True)


def s5_deadline_terminated():
    d, db, work = fresh()
    clk = orch_support.Clock()
    o = Orchestrator(db, clock=clk, lease_seconds=10.0, workdir=work, poll_interval=0.005)
    try:
        o.start()
        t = o.submit({}, deadline=clk() - 5.0)
        clk.adv(10.0)
        rep = o.tick()
        return report("S5 deadline termination, no live assignment", o,
                      " status=%s attempts=%d failed_report=%d"
                      % (o.core.get(t.task_id)["status"],
                         o.core.get(t.task_id)["attempts"], rep.failed))
    finally:
        o.close()
        shutil.rmtree(d, ignore_errors=True)


def s6_takeover_after_loss():
    d, db, work = fresh()
    clk = orch_support.Clock()
    o1 = Orchestrator(db, clock=clk, lease_seconds=10.0, workdir=work,
                      poll_interval=0.005, ownership_ttl=0.3)
    o2 = None
    try:
        o1.start()
        o1.submit({})
        time.sleep(0.45)                 # o1 silent: lease expires
        o2 = Orchestrator(db, clock=clk, lease_seconds=10.0,
                          workdir=os.path.join(d, "work2"), poll_interval=0.005,
                          ownership_ttl=0.3)
        o2.start()
        refused = None
        try:
            o1.submit({})
        except OwnershipError as e:
            refused = type(e).__name__
        return report("S6 takeover after lease expiry", o2,
                      " old_owner_write_refused=%s" % refused)
    finally:
        if o2 is not None:
            o2.close()
        o1.close()
        shutil.rmtree(d, ignore_errors=True)


if __name__ == "__main__":
    results = [s1_long_verification(), s2_deferred_recovery(), s3_recovery_fenced_out(),
               s4_terminate_blocked(), s5_deadline_terminated(), s6_takeover_after_loss()]
    print("\nALL SCENARIOS CLEAN: %s" % all(results))
    sys.exit(0 if all(results) else 1)
