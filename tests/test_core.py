import os, sys, random, sqlite3, subprocess, tempfile, threading, unittest, json
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from taskcore import *
from taskcore.core import TRANSITIONS, STATES

class Clock:
    def __init__(s): s.t = 1000.0
    def __call__(s): return s.t
    def adv(s, d): s.t += d

class Base(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(); self.path = os.path.join(self.dir, "t.db")
        self.clk = Clock(); self.core = TaskCore(self.path, clock=self.clk, lease_seconds=10)
        self.tr = LocalTransport(self.core)
    def tearDown(self): self.core.close()

class TestStateMachine(Base):
    def test_legal_paths(self):
        t, _ = self.core.enqueue({"a": 1})
        c = self.core.claim("w1"); self.assertEqual(self.core.get(t)["status"], "running")
        self.core.heartbeat(t, c["attempt_id"], c["fence"])
        self.core.complete(t, c["attempt_id"], c["fence"], {"ok": 1})
        self.assertEqual(self.core.get(t)["status"], "completed")
        t2, _ = self.core.enqueue({}, max_attempts=2)
        c = self.core.claim("w"); self.core.fail(t2, c["attempt_id"], c["fence"], "x")
        self.assertEqual(self.core.get(t2)["status"], "queued")
        c = self.core.claim("w"); self.core.fail(t2, c["attempt_id"], c["fence"], "x")
        self.assertEqual(self.core.get(t2)["status"], "failed")
        t3, _ = self.core.enqueue({}); self.core.cancel(t3)
        self.assertEqual(self.core.get(t3)["status"], "cancelled")
        self.assertEqual(self.core.check_invariants(), [])

    def test_every_state_pair_exhaustive(self):
        """Drive every (from,to) pair through the choke point; legal ones pass, others raise."""
        import sqlite3 as s
        for frm in STATES:
            for to in STATES:
                tid, _ = self.core.enqueue({}, idem_key=f"{frm}-{to}")
                self.core.db.execute("UPDATE tasks SET status=? WHERE id=?", (frm, tid))  # force start state
                row = self.core._row(tid)
                self.core.db.execute("BEGIN IMMEDIATE")
                try:
                    if (frm, to) in TRANSITIONS:
                        self.core._move(row, to, "test", "t", {}); ok = True
                    else:
                        with self.assertRaises(IllegalTransition): self.core._move(row, to, "test", "t", {})
                finally: self.core.db.execute("ROLLBACK")
        self.assertEqual(len(TRANSITIONS), 7)

    def test_illegal_operations(self):
        t, _ = self.core.enqueue({}); c = self.core.claim("w")
        self.core.complete(t, c["attempt_id"], c["fence"])
        for fn in (lambda: self.core.complete(t, c["attempt_id"], c["fence"]),
                   lambda: self.core.fail(t, c["attempt_id"], c["fence"]),
                   lambda: self.core.heartbeat(t, c["attempt_id"], c["fence"])):
            with self.assertRaises(StaleAttempt): fn()
        with self.assertRaises(IllegalTransition): self.core.cancel(t)  # completed -> cancelled
        with self.assertRaises(NotFound): self.core.get("nope")
        with self.assertRaises(sqlite3.IntegrityError):
            self.core.db.execute("UPDATE tasks SET status='bogus' WHERE id=?", (t,))

    def test_events_append_only(self):
        self.core.enqueue({})
        with self.assertRaises(sqlite3.DatabaseError): self.core.db.execute("UPDATE events SET type='x'")
        with self.assertRaises(sqlite3.DatabaseError): self.core.db.execute("DELETE FROM events")

class TestConcurrency(Base):
    def test_two_workers_one_task(self):
        t, _ = self.core.enqueue({}); wins = []; errs = []
        def go(name):
            try:
                c = TaskCore(self.path, clock=self.clk).claim(name)
                if c: wins.append(name)
            except Exception as e: errs.append(e)
        for _ in range(20):  # repeat the race
            wins.clear()
            self.core.db.execute("DELETE FROM tasks"); 
            tid, _ = self.core.enqueue({}, idem_key=f"r{_}")
            ths = [threading.Thread(target=go, args=(f"w{i}",)) for i in range(8)]
            [x.start() for x in ths]; [x.join() for x in ths]
            self.assertEqual(len(wins), 1, wins); self.assertEqual(errs, [])
    def test_claim_empty(self): self.assertIsNone(self.core.claim("w"))

class TestLease(Base):
    def test_expiry_recovery_and_stale_worker(self):
        t, _ = self.core.enqueue({}); old = self.core.claim("old")
        self.assertEqual(self.core.recover_expired(), [])          # not yet
        self.clk.adv(11)
        with self.assertRaises(StaleAttempt): self.core.complete(t, old["attempt_id"], old["fence"])  # expired, even before recovery
        self.assertEqual(self.core.recover_expired(), [t])
        self.assertEqual(self.core.get(t)["status"], "queued")
        new = self.core.claim("new"); self.assertGreater(new["fence"], old["fence"])
        for fn in (self.core.complete, ):
            with self.assertRaises(StaleAttempt): fn(t, old["attempt_id"], old["fence"], {"stale": 1})
        with self.assertRaises(StaleAttempt): self.core.fail(t, old["attempt_id"], old["fence"])
        with self.assertRaises(StaleAttempt): self.core.heartbeat(t, old["attempt_id"], old["fence"])
        # right attempt id but wrong fence, and vice versa
        with self.assertRaises(StaleAttempt): self.core.complete(t, new["attempt_id"], old["fence"])
        with self.assertRaises(StaleAttempt): self.core.complete(t, old["attempt_id"], new["fence"])
        self.core.complete(t, new["attempt_id"], new["fence"], {"good": 1})
        self.assertEqual(json.loads(self.core.get(t)["result"]), {"good": 1})
        self.assertEqual(self.core.check_invariants(), [])
    def test_heartbeat_extends(self):
        t, _ = self.core.enqueue({}); c = self.core.claim("w")
        for _ in range(5):
            self.clk.adv(8); self.core.heartbeat(t, c["attempt_id"], c["fence"])
        self.assertEqual(self.core.recover_expired(), [])
        self.core.complete(t, c["attempt_id"], c["fence"])
    def test_expiry_exhausts_attempts(self):
        t, _ = self.core.enqueue({}, max_attempts=2)
        for i in range(2):
            self.core.claim("w"); self.clk.adv(11); self.core.recover_expired()
        self.assertEqual(self.core.get(t)["status"], "failed")

class TestIdempotency(Base):
    def test_dupes(self):
        a = self.core.enqueue({"x": 1}, idem_key="k"); b = self.core.enqueue({"x": 1}, idem_key="k")
        self.assertEqual(a[0], b[0]); self.assertEqual((a[1], b[1]), (True, False))
        self.assertEqual(self.core.counts(), {"queued": 1})
        self.assertEqual(len(self.core.events()), 1)
    def test_concurrent_dupes(self):
        res = []
        def go(): res.append(TaskCore(self.path).enqueue({}, idem_key="same"))
        ths = [threading.Thread(target=go) for _ in range(10)]
        [t.start() for t in ths]; [t.join() for t in ths]
        self.assertEqual(len({r[0] for r in res}), 1); self.assertEqual(sum(r[1] for r in res), 1)
    def test_no_key_creates_distinct(self):
        self.assertNotEqual(self.core.enqueue({})[0], self.core.enqueue({})[0])

CRASH = r'''
import sys, os
sys.path.insert(0, sys.argv[1])
from taskcore import TaskCore
path, op, point = sys.argv[2:5]
c = TaskCore(path, lease_seconds=60)
def hook(t):
    if point == "mid": os._exit(9)   # row updated, event not yet written, tx uncommitted
c._crash_hook = hook
if op == "claim": c.claim("crasher")
elif op == "complete":
    r = c.get(sys.argv[5]); c.complete(sys.argv[5], r["attempt_id"], r["fence"], {"r": 1})
if point == "after": os._exit(9)    # committed, then process dies before returning
'''
class TestCrash(Base):
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    def run_child(self, *a):
        return subprocess.run([sys.executable, "-c", CRASH, self.root, self.path, *a]).returncode
    def test_crash_mid_claim_rolls_back(self):
        t, _ = self.core.enqueue({}); self.core.close()
        self.assertEqual(self.run_child("claim", "mid"), 9)
        c = TaskCore(self.path); r = c.get(t)
        self.assertEqual((r["status"], r["attempts"], r["fence"]), ("queued", 0, 0))
        self.assertEqual(len(c.events()), 1); self.assertEqual(c.check_invariants(), [])
        self.assertIsNotNone(c.claim("w")); c.close(); self.core = TaskCore(self.path)
    def test_crash_after_commit_state_durable_then_recovers(self):
        t, _ = self.core.enqueue({}); self.core.close()
        self.assertEqual(self.run_child("claim", "after"), 9)
        c = TaskCore(self.path, lease_seconds=60); r = c.get(t)
        self.assertEqual(r["status"], "running"); self.assertEqual(c.check_invariants(), [])
        c.clock = lambda: r["lease_expires"] + 1          # lease elapses, worker never came back
        self.assertEqual(c.recover_expired(), [t]); self.assertEqual(c.get(t)["status"], "queued")
        c.close(); self.core = TaskCore(self.path)
    def test_crash_mid_complete_rolls_back(self):
        import time as _t; self.core.clock = _t.time
        t, _ = self.core.enqueue({}); c = self.core.claim("w"); self.core.close()
        self.assertEqual(self.run_child("complete", "mid", t), 9)
        c2 = TaskCore(self.path); self.assertEqual(c2.get(t)["status"], "running")
        self.assertEqual(c2.check_invariants(), []); c2.close(); self.core = TaskCore(self.path)
    def test_sigkill_style_many(self):
        ids = [self.core.enqueue({}, idem_key=str(i))[0] for i in range(10)]; self.core.close()
        for _ in range(5): self.run_child("claim", "mid")
        c = TaskCore(self.path); self.assertEqual(c.counts(), {"queued": 10}); self.assertEqual(c.check_invariants(), [])
        c.close(); self.core = TaskCore(self.path)

class TestVolume(Base):
    def test_50_plus_tasks_no_loss_no_dupe(self):
        N = 120
        for i in range(N): self.tr.enqueue({"i": i}, idem_key=f"k{i}")
        for i in range(N): self.tr.enqueue({"i": i}, idem_key=f"k{i}")  # replayed requests
        done = []; lock = threading.Lock()
        def worker(name):
            core = TaskCore(self.path, clock=self.clk, lease_seconds=10); tr = LocalTransport(core)
            while True:
                c = tr.claim(name)
                if not c: break
                tr.complete(c["task_id"], c["attempt_id"], c["fence"], {"i": c["payload"]["i"]})
                with lock: done.append(c["task_id"])
        ths = [threading.Thread(target=worker, args=(f"w{i}",)) for i in range(6)]
        [t.start() for t in ths]; [t.join() for t in ths]
        self.assertEqual(len(done), N); self.assertEqual(len(set(done)), N)
        self.assertEqual(self.core.counts(), {"completed": N})
        got = sorted(json.loads(r["result"])["i"] for r in self.core.db.execute("SELECT result FROM tasks"))
        self.assertEqual(got, list(range(N)))
        self.assertEqual(self.core.check_invariants(), [])

class TestFuzz(Base):
    def test_random_faults(self):
        for seed in range(25):
            d = tempfile.mkdtemp(); clk = Clock(); rng = random.Random(seed)
            core = TaskCore(os.path.join(d, "f.db"), clock=clk, lease_seconds=10)
            N = rng.randint(20, 60); expected = set()
            for i in range(N): core.enqueue({"i": i}, idem_key=f"s{i}", max_attempts=rng.randint(2, 5))
            held = []  # (claim) outstanding, possibly stale
            late_accepted = 0
            for step in range(rng.randint(300, 600)):
                a = rng.random()
                if a < .25:
                    c = core.claim(f"w{rng.randint(0,4)}")
                    if c: held.append(c)
                elif a < .45 and held:
                    c = rng.choice(held)
                    try: core.complete(c["task_id"], c["attempt_id"], c["fence"], {"by": c["attempt_id"]})
                    except StaleAttempt: pass
                elif a < .55 and held:
                    c = rng.choice(held)
                    try: core.fail(c["task_id"], c["attempt_id"], c["fence"], "boom")
                    except StaleAttempt: pass
                elif a < .65 and held:
                    c = rng.choice(held)
                    try: core.heartbeat(c["task_id"], c["attempt_id"], c["fence"])
                    except StaleAttempt: pass
                elif a < .75: clk.adv(rng.choice([1, 5, 12, 30]))
                elif a < .85: core.recover_expired()
                elif a < .90:  # simulated process restart
                    core.close(); core = TaskCore(os.path.join(d, "f.db"), clock=clk, lease_seconds=10)
                elif a < .93:  # injected mid-transaction crash: must roll back cleanly
                    before = (core.counts(), len(core.events()))
                    def boom(t): raise RuntimeError("injected")
                    core._crash_hook = boom
                    try: core.claim("crashy")
                    except RuntimeError: pass
                    core._crash_hook = None
                    self.assertEqual((core.counts(), len(core.events())), before, f"seed {seed}")
                else:
                    rng.choice([lambda: core.enqueue({"dup": 1}, idem_key="s0")])()
                self.assertEqual(core.check_invariants(), [], f"seed {seed} step {step}")
            # drain: everything must reach a terminal state, nothing lost
            for _ in range(2000):
                clk.adv(15); core.recover_expired()
                c = core.claim("drain")
                if c: core.complete(c["task_id"], c["attempt_id"], c["fence"], {"d": 1})
                elif not core.counts().get("running") and not core.counts().get("queued"): break
            cnt = core.counts()
            self.assertEqual(sum(cnt.values()), N, f"seed {seed} lost tasks {cnt}")
            self.assertTrue(set(cnt) <= {"completed", "failed"}, cnt)
            self.assertEqual(core.check_invariants(), [])
            comp = core.db.execute("SELECT count(*) FROM events WHERE type='completed'").fetchone()[0]
            self.assertEqual(comp, cnt.get("completed", 0))
            core.close()

class TestBackupRestore(Base):
    def populate(self):
        for i in range(30): self.core.enqueue({"i": i}, idem_key=str(i))
        for _ in range(12):
            c = self.core.claim("w"); self.core.complete(c["task_id"], c["attempt_id"], c["fence"], {"r": 1})
        c = self.core.claim("w"); self.held = c
    def dump(self, path):
        x = sqlite3.connect(path)
        r = (x.execute("SELECT * FROM tasks ORDER BY id").fetchall(), x.execute("SELECT * FROM events ORDER BY seq").fetchall()); x.close(); return r
    def test_backup_restore_after_disaster(self):
        self.populate(); bk = os.path.join(self.dir, "b.db"); backup(self.path, bk)
        self.assertEqual(verify(bk), [])
        snap = self.dump(bk)
        # keep working after the backup (state diverges), then destroy the live DB
        for _ in range(5):
            c = self.core.claim("w2"); self.core.complete(c["task_id"], c["attempt_id"], c["fence"], {})
        self.core.close()
        for s in ("", "-wal", "-shm"):
            if os.path.exists(self.path + s): os.remove(self.path + s)
        open(self.path, "wb").write(b"garbage not a database" * 100)   # corruption
        restore(bk, self.path)
        self.core = TaskCore(self.path, clock=self.clk, lease_seconds=10)
        self.assertEqual(self.dump(self.path), snap)                  # byte-for-row identical to backup
        self.assertEqual(self.core.check_invariants(), []); self.assertEqual(verify(self.path), [])
        # restored system keeps working: held lease still valid, can finish, rest drains
        self.core.complete(self.held["task_id"], self.held["attempt_id"], self.held["fence"], {"after": 1})
        while True:
            c = self.core.claim("w3")
            if not c: break
            self.core.complete(c["task_id"], c["attempt_id"], c["fence"], {})
        self.assertEqual(self.core.counts(), {"completed": 30}); self.assertEqual(self.core.check_invariants(), [])
    def test_refuses_corrupt_backup(self):
        self.populate(); bk = os.path.join(self.dir, "b.db"); backup(self.path, bk)
        data = bytearray(open(bk, "rb").read()); data[4096:] = b"\xff" * (len(data) - 4096)
        bad = os.path.join(self.dir, "bad.db"); open(bad, "wb").write(data)
        with self.assertRaises(Exception): restore(bad, os.path.join(self.dir, "target.db"))
        self.assertFalse(os.path.exists(os.path.join(self.dir, "target.db")))
    def test_backup_while_live_consistent(self):
        self.populate(); stop = threading.Event()
        def churn():
            c = TaskCore(self.path, clock=self.clk, lease_seconds=10)
            i = 0
            while not stop.is_set():
                c.enqueue({}, idem_key=f"x{i}"); i += 1
                cl = c.claim("churn")
                if cl: c.complete(cl["task_id"], cl["attempt_id"], cl["fence"])
        th = threading.Thread(target=churn); th.start()
        try:
            for i in range(5): backup(self.path, os.path.join(self.dir, f"live{i}.db"))  # verifies internally
        finally: stop.set(); th.join()

class TestTransport(Base):
    def test_interface_complete(self):
        import inspect
        for n, m in inspect.getmembers(TaskTransport, inspect.isfunction):
            self.assertTrue(getattr(m, "__isabstractmethod__", False) or n.startswith("_"))
        with self.assertRaises(TypeError): TaskTransport()
        self.assertTrue(issubclass(LocalTransport, TaskTransport))
    def test_no_external_deps(self):
        import re, glob
        src = "".join(open(f).read() for f in glob.glob(os.path.join(TestCrash.root, "taskcore", "*.py")))
        imports = set(re.findall(r"^(?:import|from)\s+(\w+)", src, re.M))
        self.assertTrue(imports <= {"json","sqlite3","time","uuid","abc","os","shutil","core","transport","backup"}, imports)

if __name__ == "__main__": unittest.main(verbosity=2)
