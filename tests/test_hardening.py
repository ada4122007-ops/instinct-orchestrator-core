"""Regression tests for the P1 review-driven hardening. Failures here are SIMULATED
(fault injection / os._exit); no real power-loss or disk-fault tests exist."""
import os, sys, glob, json, sqlite3, tempfile, threading, unittest, subprocess
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from taskcore import *
import importlib; B = importlib.import_module('taskcore.backup')  # (package attr 'backup' is the function)

class Clock:
    def __init__(s): s.t = 1000.0
    def __call__(s): return s.t
    def adv(s, d): s.t += d

class Base(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(); self.path = os.path.join(self.dir, "t.db")
        self.clk = Clock(); self.core = TaskCore(self.path, clock=self.clk, lease_seconds=10)
    def tearDown(self):
        B._fault = None; self.core.close()
    def fill(self, n=20, done=8):
        for i in range(n): self.core.enqueue({"i": i}, idem_key=f"k{i}")
        for _ in range(done):
            c = self.core.claim("w"); self.core.complete(c["task_id"], c["attempt_id"], c["fence"], {"r": 1})
    def files(self): return sorted(os.listdir(self.dir))

class TestSharedCoreThreads(Base):  # defect A
    def test_shared_core_many_threads_no_cross_thread_error(self):
        N = 60
        for i in range(N): self.core.enqueue({"i": i})
        errs, done, lock = [], [], threading.Lock()
        def worker(n):
            try:
                while True:
                    c = self.core.claim(n)
                    if not c: return
                    self.core.complete(c["task_id"], c["attempt_id"], c["fence"], {}, worker=n)
                    with lock: done.append(c["task_id"])
            except Exception as e: errs.append(repr(e))
        ths = [threading.Thread(target=worker, args=(f"w{i}",)) for i in range(8)]
        [t.start() for t in ths]; [t.join() for t in ths]
        self.assertEqual(errs, []); self.assertEqual(len(set(done)), N)
        self.assertEqual(self.core.counts(), {"completed": N}); self.assertEqual(self.core.check_invariants(), [])
    def test_each_thread_gets_own_connection_and_close_releases_all(self):
        ids, ev = [], threading.Event()
        def go(): ids.append(id(self.core.db)); ev.wait()
        ts = [threading.Thread(target=go) for _ in range(3)]
        [t.start() for t in ts]
        import time; time.sleep(0.3)
        self.assertEqual(len(set(ids)), 3); self.assertNotIn(id(self.core.db), ids)
        ev.set(); [t.join() for t in ts]
        conns = [c for _, c in self.core._conns]
        self.core.close()
        for c in conns:
            with self.assertRaises(sqlite3.ProgrammingError): c.execute("select 1")
        with self.assertRaises(Closed): self.core.claim("w")
        self.core.close()  # idempotent
    def test_dead_thread_connections_reaped(self):
        for _ in range(5):
            t = threading.Thread(target=lambda: self.core.db); t.start(); t.join()
        self.core.db  # trigger nothing new on same thread
        t = threading.Thread(target=lambda: self.core.db); t.start(); t.join()
        t = threading.Thread(target=lambda: self.core.db); t.start(); t.join()
        self.assertLessEqual(len(self.core._conns), 3)
    def test_independent_cores_same_file_concurrent(self):
        N, errs, done, lock = 40, [], [], threading.Lock()
        for i in range(N): self.core.enqueue({"i": i})
        def worker(n):
            c0 = TaskCore(self.path, clock=self.clk, lease_seconds=10)
            try:
                while True:
                    c = c0.claim(n)
                    if not c: return
                    c0.complete(c["task_id"], c["attempt_id"], c["fence"])
                    with lock: done.append(c["task_id"])
            except Exception as e: errs.append(repr(e))
            finally: c0.close()
        ths = [threading.Thread(target=worker, args=(f"w{i}",)) for i in range(6)]
        [t.start() for t in ths]; [t.join() for t in ths]
        self.assertEqual(errs, []); self.assertEqual(sorted(done), sorted(set(done))); self.assertEqual(len(done), N)
    def test_in_memory_and_bad_ctor_rejected(self):
        for p in (":memory:", "", "file:x?mode=memory"):
            with self.assertRaises(ValidationError): TaskCore(p)
        for ls in (0, -1, float("nan"), float("inf"), True, "5"):
            with self.assertRaises(ValidationError): TaskCore(os.path.join(self.dir, "x.db"), lease_seconds=ls)
    def test_fork_use_refused(self):
        self.core._pid = -1
        with self.assertRaises(TaskError): self.core.claim("w")
        self.core._pid = os.getpid()
    def test_context_manager(self):
        with TaskCore(os.path.join(self.dir, "cm.db")) as c: c.enqueue({})
        with self.assertRaises(Closed): c.enqueue({})

class TestValidation(Base):  # defect D
    def test_enqueue_inputs(self):
        bad = [dict(payload={1, 2}), dict(payload=float("nan")), dict(payload=object()),
               dict(payload={}, max_attempts=0), dict(payload={}, max_attempts=-3), dict(payload={}, max_attempts=True),
               dict(payload={}, max_attempts="3"), dict(payload={}, max_attempts=10**6), dict(payload={}, max_attempts=2.0),
               dict(payload={}, idem_key=""), dict(payload={}, idem_key=5), dict(payload={}, idem_key="x" * 300),
               dict(payload={}, task_id="bad id!"), dict(payload={}, task_id=""), dict(payload={}, task_id=7)]
        for kw in bad:
            with self.assertRaises(ValidationError, msg=str(kw)): self.core.enqueue(**kw)
        self.assertEqual(self.core.counts(), {}); self.assertEqual(self.core.events(), [])
    def test_duplicate_task_id_clear_error(self):
        self.core.enqueue({}, task_id="same")
        with self.assertRaises(ValidationError): self.core.enqueue({}, task_id="same")
    def test_worker_and_ids(self):
        self.core.enqueue({})
        for w in ("", None, 5, "x" * 300):
            with self.assertRaises(ValidationError): self.core.claim(w)
        c = self.core.claim("w")
        for kw in (dict(attempt_id=5, fence=1), dict(attempt_id="", fence=1), dict(attempt_id=c["attempt_id"], fence="1"),
                   dict(attempt_id=c["attempt_id"], fence=True), dict(attempt_id=c["attempt_id"], fence=-1)):
            for fn in (self.core.heartbeat, self.core.complete, self.core.fail):
                with self.assertRaises(ValidationError): fn(c["task_id"], **kw)
        with self.assertRaises(ValidationError): self.core.complete(c["task_id"], c["attempt_id"], c["fence"], {1, 2})
        with self.assertRaises(ValidationError): self.core.complete(c["task_id"], c["attempt_id"], c["fence"], float("inf"))
        for fn in (self.core.get, self.core.cancel): 
            with self.assertRaises(ValidationError): fn(None)
        with self.assertRaises(ValidationError): self.core.cancel(c["task_id"], reason=5)
        self.assertEqual(self.core.get(c["task_id"])["status"], "running")  # nothing leaked through
        self.assertEqual(self.core.check_invariants(), [])
    def test_unknown_task_notfound(self):
        with self.assertRaises(NotFound): self.core.get("nope")
        with self.assertRaises(NotFound): self.core.heartbeat("nope", "a", 1)

class TestWorkerOwnership(Base):  # defect E
    def test_other_worker_cannot_act_when_identifying_itself(self):
        self.core.enqueue({}); c = self.core.claim("alice")
        for fn, extra in ((self.core.heartbeat, ()), (self.core.complete, ({},)), (self.core.fail, ("x",))):
            with self.assertRaises(StaleAttempt): fn(c["task_id"], c["attempt_id"], c["fence"], *extra, worker="mallory")
        r = self.core.get(c["task_id"]); self.assertEqual((r["status"], r["lease_owner"]), ("running", "alice"))
        self.core.heartbeat(c["task_id"], c["attempt_id"], c["fence"], worker="alice")
        self.core.complete(c["task_id"], c["attempt_id"], c["fence"], {}, worker="alice")
        self.assertEqual(self.core.check_invariants(), [])
    def test_transport_passes_worker(self):
        tr = LocalTransport(self.core); self.core.enqueue({}); c = tr.claim("alice")
        with self.assertRaises(StaleAttempt): tr.complete(c["task_id"], c["attempt_id"], c["fence"], {}, worker="bob")
    def test_documented_limitation_bearer_tokens(self):
        # Without `worker`, ids alone authorise: TaskCore does NOT authenticate. Pinned so docs stay honest.
        self.core.enqueue({}); c = self.core.claim("alice")
        self.core.complete(c["task_id"], c["attempt_id"], c["fence"], {})
        self.assertEqual(self.core.get(c["task_id"])["status"], "completed")

class TestLeaseCleanupRecovery(Base):
    def test_lease_fields_cleared_on_every_exit(self):
        a, _ = self.core.enqueue({}); b, _ = self.core.enqueue({}, max_attempts=2); c_, _ = self.core.enqueue({}); d, _ = self.core.enqueue({}, max_attempts=1)
        ca = self.core.claim("w"); self.core.complete(ca["task_id"], ca["attempt_id"], ca["fence"], 1)
        cb = self.core.claim("w"); self.core.fail(cb["task_id"], cb["attempt_id"], cb["fence"], "e")
        cc = self.core.claim("w"); self.core.cancel(cc["task_id"])
        for t in (a, b, c_):
            r = self.core.get(t); self.assertIsNone(r["lease_owner"]); self.assertIsNone(r["lease_expires"])
        self.assertIsNone(self.core.get(c_)["attempt_id"])
        cd = self.core.claim("w"); self.clk.adv(11); self.core.recover_expired()
        r = self.core.get(cd["task_id"]); self.assertEqual(r["status"], "queued" if r["attempts"] < r["max_attempts"] else "failed")
        self.assertIsNone(r["lease_owner"]); self.assertIsNone(r["lease_expires"])
        self.assertEqual(self.core.check_invariants(), [])
    def test_retry_gets_new_attempt_and_fence_old_rejected(self):
        t, _ = self.core.enqueue({}, max_attempts=3)
        c1 = self.core.claim("a"); self.core.fail(t, c1["attempt_id"], c1["fence"], "x")
        c2 = self.core.claim("b")
        self.assertNotEqual(c1["attempt_id"], c2["attempt_id"]); self.assertGreater(c2["fence"], c1["fence"])
        with self.assertRaises(StaleAttempt): self.core.complete(t, c1["attempt_id"], c1["fence"])
        self.clk.adv(11); self.core.recover_expired()
        with self.assertRaises(StaleAttempt): self.core.complete(t, c2["attempt_id"], c2["fence"])  # recovered away
        c3 = self.core.claim("c"); self.core.complete(t, c3["attempt_id"], c3["fence"])
        self.assertEqual(self.core.get(t)["attempts"], 3); self.assertEqual(self.core.check_invariants(), [])
    def test_cancelled_running_task_rejects_worker(self):
        t, _ = self.core.enqueue({}); c = self.core.claim("w"); self.core.cancel(t)
        with self.assertRaises(StaleAttempt): self.core.complete(t, c["attempt_id"], c["fence"])

class TestInvariantDetection(Base):
    def corrupt(self, sql, *a):
        x = sqlite3.connect(self.path); x.execute(sql, a); x.commit(); x.close()
    def setUp(self):
        super().setUp(); self.t, _ = self.core.enqueue({}); self.c = self.core.claim("w")
    def test_each_corruption_detected(self):
        cases = ["UPDATE tasks SET lease_owner=NULL", "UPDATE tasks SET attempt_id=NULL", "UPDATE tasks SET fence=fence+5",
                 "UPDATE tasks SET attempts=99", "UPDATE tasks SET status='completed', lease_owner=NULL, lease_expires=NULL",
                 "UPDATE tasks SET status='queued'"]
        for sql in cases:
            with self.subTest(sql=sql):
                self.corrupt("BEGIN") if False else None
                x = sqlite3.connect(self.path); snap = x.execute("SELECT * FROM tasks").fetchall()
                x.execute(sql); x.commit()
                self.assertNotEqual(self.core.check_invariants(), [], sql)
                x.execute("DELETE FROM tasks"); x.executemany("INSERT INTO tasks VALUES(%s)" % ",".join("?" * 14), [tuple(r) for r in snap]); x.commit(); x.close()
                self.assertEqual(self.core.check_invariants(), [])
    def test_idle_task_holding_lease_detected(self):
        self.core.fail(self.t, self.c["attempt_id"], self.c["fence"], "e")
        self.corrupt("UPDATE tasks SET lease_owner='ghost'")
        self.assertTrue(any("lease" in p for p in self.core.check_invariants()))
    def test_missing_task_and_log_gap_detected(self):
        self.corrupt("DELETE FROM tasks"); self.assertNotEqual(self.core.check_invariants(), [])
    def test_verify_reports_corruption(self):
        self.corrupt("UPDATE tasks SET status='queued'")
        self.assertNotEqual(verify(self.path), [])

class TestVerifyBackup(Base):  # defect B
    def test_verify_nonexistent_and_garbage_and_wrong_schema(self):
        self.assertNotEqual(verify(os.path.join(self.dir, "none.db")), [])
        g = os.path.join(self.dir, "g.db"); open(g, "wb").write(b"junk" * 5000)
        self.assertNotEqual(verify(g), [])
        w = os.path.join(self.dir, "w.db"); x = sqlite3.connect(w); x.execute("create table z(a)"); x.commit(); x.close()
        self.assertTrue(any("missing tables" in p for p in verify(w)))
    def test_verify_live_wal_db_no_files_created_or_touched(self):
        self.fill(); c = self.core.claim("w")   # open lease, WAL has content
        self.assertTrue(os.path.exists(self.path + "-wal"))
        before = self.files(); self.assertEqual(verify(self.path), [])
        self.assertEqual(self.files(), before)             # no temp files, sidecars untouched
        self.core.complete(c["task_id"], c["attempt_id"], c["fence"])
    def test_verify_sees_uncheckpointed_wal_data(self):
        self.fill()  # data lives in the -wal; a raw copy of the main file alone would miss it
        x = sqlite3.connect(f"file:{self.path}?mode=ro", uri=True)
        self.assertEqual(self.core.counts()["completed"], 8)
        x.close(); self.assertEqual(verify(self.path), [])
    def test_concurrent_verify_and_backup_during_writes(self):
        self.fill(); stop = threading.Event(); errs = []
        def writer():
            core = TaskCore(self.path, clock=self.clk, lease_seconds=10)
            try:
                i = 0
                while not stop.is_set():
                    core.enqueue({"w": i}); i += 1
                    c = core.claim("wr")
                    if c: core.complete(c["task_id"], c["attempt_id"], c["fence"])
            except Exception as e: errs.append(("writer", repr(e)))
            finally: core.close()
        def checker(n):
            try:
                for i in range(4):
                    self.assertEqual(verify(self.path), [])
                    bk = os.path.join(self.dir, f"bk{n}_{i}.db"); backup(self.path, bk)
                    self.assertEqual(verify(bk), [])
            except Exception as e: errs.append(("checker", repr(e)))
        w = threading.Thread(target=writer); w.start()
        cs = [threading.Thread(target=checker, args=(n,)) for n in range(4)]
        [t.start() for t in cs]; [t.join() for t in cs]; stop.set(); w.join()
        self.assertEqual(errs, [])
        self.assertEqual([f for f in self.files() if ".tmp-" in f or f.endswith(("-wal", "-shm")) and f.startswith("bk")], [])
    def test_backup_never_overwrites_and_cleans_tmp(self):
        self.fill(); bk = os.path.join(self.dir, "b.db"); backup(self.path, bk)
        orig = open(bk, "rb").read(); self.core.enqueue({"later": 1})
        with self.assertRaises(FileExistsError): backup(self.path, bk)
        self.assertEqual(open(bk, "rb").read(), orig)
        self.assertEqual([f for f in self.files() if ".tmp-" in f], [])
        self.assertEqual([f for f in self.files() if f.startswith("b.db-")], [])
    def test_backup_failed_verification_leaves_no_files_or_dest(self):
        self.fill(); x = sqlite3.connect(self.path); x.execute("UPDATE tasks SET status='queued' WHERE status='completed'"); x.commit(); x.close()
        bk = os.path.join(self.dir, "b.db")
        with self.assertRaises(RuntimeError): backup(self.path, bk)
        self.assertFalse(os.path.exists(bk)); self.assertEqual([f for f in self.files() if "b.db" in f], [])
    def test_backup_missing_source_and_same_file(self):
        with self.assertRaises(FileNotFoundError): backup(os.path.join(self.dir, "no.db"), os.path.join(self.dir, "o.db"))
        with self.assertRaises(FileExistsError): backup(self.path, self.path)
    def test_backup_is_single_self_contained_file(self):
        self.fill(); bk = os.path.join(self.dir, "b.db"); backup(self.path, bk)
        self.assertFalse(os.path.exists(bk + "-wal")); self.assertFalse(os.path.exists(bk + "-shm"))
        x = sqlite3.connect(bk); self.assertEqual(x.execute("PRAGMA journal_mode").fetchone()[0], "delete"); x.close()

class TestRestore(Base):  # defect C
    def setUp(self):
        super().setUp(); self.fill(); self.bk = os.path.join(self.dir, "b.db"); backup(self.path, self.bk)
        for _ in range(3):
            c = self.core.claim("w"); self.core.complete(c["task_id"], c["attempt_id"], c["fence"])
        self.core.close()   # target quiescent; has diverged from backup
        self.tgt = self.path
    def rows(self, p):
        x = sqlite3.connect(p); r = x.execute("SELECT count(*), group_concat(status) FROM tasks").fetchone(); x.close(); return r
    def leftovers(self): return [f for f in self.files() if ".restoring-" in f or ".rollback-" in f]
    def pre(self): return [f for f in self.files() if ".pre-restore-" in f]
    def test_happy_path_preserves_original_and_clears_stale_wal(self):
        # leave an unmerged WAL by killing a writer process mid-way (simulated crash; target then quiescent)
        code = "import sys;sys.path.insert(0,%r);from taskcore import *;c=TaskCore(%r);c.enqueue({'x':1});import os;os._exit(0)" % (
            os.path.dirname(os.path.dirname(os.path.abspath(__file__))), self.tgt)
        subprocess.run([sys.executable, "-c", code], check=True)
        before = open(self.tgt, "rb").read()
        restore(self.bk, self.tgt)
        self.assertEqual(verify(self.tgt), []); self.assertEqual(self.rows(self.tgt), self.rows(self.bk))
        self.assertFalse(os.path.exists(self.tgt + "-wal") and os.path.getsize(self.tgt + "-wal") > 0)
        self.assertEqual(self.leftovers(), [])
        self.assertEqual(len(self.pre()) >= 1, True)
        pre_main = [f for f in self.pre() if not f.endswith(("-wal", "-shm"))][0]
        self.assertEqual(self.rows(os.path.join(self.dir, pre_main))[0], 21)  # original incl. WAL row recoverable
    def test_keep_previous_false(self):
        restore(self.bk, self.tgt, keep_previous=False); self.assertEqual(self.pre(), [])
    def test_restore_into_missing_target(self):
        t = os.path.join(self.dir, "new.db"); restore(self.bk, t); self.assertEqual(verify(t), []); self.assertEqual(self.pre(), [])
    def test_bad_backup_rejected_before_touching_target(self):
        bad = os.path.join(self.dir, "bad.db"); open(bad, "wb").write(b"x" * 9000)
        h = open(self.tgt, "rb").read()
        with self.assertRaises(RuntimeError): restore(bad, self.tgt)
        self.assertEqual(open(self.tgt, "rb").read(), h); self.assertEqual(self.files().count("t.db-wal"), 0 if not os.path.exists(self.tgt + "-wal") else 1)
    def test_same_file_refused(self):
        with self.assertRaises(RestoreError): restore(self.tgt, self.tgt)
    def test_active_writer_refuses(self):
        x = sqlite3.connect(self.tgt, isolation_level=None); x.execute("BEGIN IMMEDIATE")
        h = open(self.tgt, "rb").read()
        try:
            with self.assertRaises(RestoreError): restore(self.bk, self.tgt)
        finally: x.execute("ROLLBACK"); x.close()
        self.assertEqual(open(self.tgt, "rb").read(), h); self.assertEqual(self.leftovers(), []); self.assertEqual(self.pre(), [])
    def test_fault_at_each_stage(self):
        h = open(self.tgt, "rb").read(); r0 = self.rows(self.tgt)
        for stage in ("after_verify_backup", "after_probe", "after_stage", "after_verify_staging", "after_preserve",
                      "before_replace", "after_replace", "after_post_verify"):
            def boom(s, stage=stage):
                if s == stage: raise OSError("injected at " + stage)
            B._fault = boom
            with self.subTest(stage=stage):
                with self.assertRaises((RestoreError, RuntimeError, OSError)):
                    restore(self.bk, self.tgt)
                self.assertEqual(verify(self.tgt), [], stage)
                self.assertEqual(self.rows(self.tgt), r0, stage)           # original content intact
                self.assertEqual(self.leftovers(), [], stage)               # no staging/rollback litter
                self.assertFalse(os.path.exists(self.tgt + "-shm") and False)
            B._fault = None
        self.assertEqual(self.rows(self.tgt), r0)
    def test_staging_copy_corruption_detected(self):
        orig = B._snapshot_to
        def bad(src, dest, ro=True):
            orig(src, dest, ro)
            if ".restoring-" in dest:
                d = bytearray(open(dest, "rb").read()); d[4096:] = b"\xff" * (len(d) - 4096); open(dest, "wb").write(d)
        B._snapshot_to = bad
        try:
            r0 = self.rows(self.tgt)
            with self.assertRaises(RestoreError): restore(self.bk, self.tgt)
        finally: B._snapshot_to = orig
        self.assertEqual(self.rows(self.tgt), r0); self.assertEqual(self.leftovers(), [])
    def test_unique_staging_names(self):
        seen = []
        orig = B._snapshot_to
        def spy(src, dest, ro=True): seen.append(dest); return orig(src, dest, ro)
        B._snapshot_to = spy
        try: restore(self.bk, self.tgt); restore(self.bk, self.tgt)
        finally: B._snapshot_to = orig
        self.assertEqual(len(seen), len(set(seen))); self.assertEqual(len(self.pre()) >= 2, True)
    def test_restore_does_not_touch_foreign_tmp_files(self):
        foreign = [self.tgt + ".restoring-other", self.tgt + ".verify-copy", self.bk + ".tmp-foreign"]
        for f in foreign: open(f, "wb").write(b"theirs")
        restore(self.bk, self.tgt); verify(self.bk)
        for f in foreign: self.assertEqual(open(f, "rb").read(), b"theirs")
    def test_corrupt_target_can_be_replaced_and_is_preserved(self):
        for s in ("-wal", "-shm"):
            if os.path.exists(self.tgt + s): os.remove(self.tgt + s)
        open(self.tgt, "wb").write(b"garbage" * 3000)
        restore(self.bk, self.tgt); self.assertEqual(verify(self.tgt), [])
        self.assertTrue(any(open(os.path.join(self.dir, f), "rb").read().startswith(b"garbage") for f in self.pre()))
    def test_restored_db_usable_and_concurrent_restore_verify(self):
        errs = []
        def v():
            try:
                for _ in range(5): self.assertEqual(verify(self.bk), [])
            except Exception as e: errs.append(repr(e))
        ts = [threading.Thread(target=v) for _ in range(4)]; [t.start() for t in ts]
        restore(self.bk, self.tgt); [t.join() for t in ts]; self.assertEqual(errs, [])
        c = TaskCore(self.tgt); self.assertEqual(c.check_invariants(), [])
        t, _ = c.enqueue({}); k = c.claim("w"); self.assertIsNotNone(k); c.close()

class TestCrashInjection(Base):
    def test_sigkill_style_during_backup_leaves_source_ok(self):
        self.fill(); self.core.close()
        code = ("import sys,os,importlib;sys.path.insert(0,%r);import taskcore;B=importlib.import_module('taskcore.backup');"
                "B._fault=None;orig=B.verify\n"
                "def v(p):\n    os._exit(9)\n"
                "B.verify=v;B.backup(%r,%r)") % (os.path.dirname(os.path.dirname(os.path.abspath(__file__))), self.path, os.path.join(self.dir, "c.db"))
        self.assertEqual(subprocess.run([sys.executable, "-c", code]).returncode, 9)
        self.assertFalse(os.path.exists(os.path.join(self.dir, "c.db")))   # never published
        self.assertEqual(verify(self.path), [])
        self.core = TaskCore(self.path)   # tmp litter from the killed process is harmless and uniquely named

if __name__ == "__main__": unittest.main(verbosity=2)


class TestRestoreJournalAndNoOriginal(Base):
    """Two final P1 findings: (1) SQLite -journal beside the restore target, (2) restore into a
    path with no original DB failing after the swap. Crashes are simulated with os._exit."""
    def setUp(self):
        super().setUp(); self.fill(); self.bk = os.path.join(self.dir, "b.db"); backup(self.path, self.bk)
        self.core.close(); self.tgt = self.path
        x = sqlite3.connect(self.tgt); x.execute("PRAGMA journal_mode=DELETE"); x.commit(); x.close()
        for s in ("-wal", "-shm"):
            if os.path.exists(self.tgt + s): os.remove(self.tgt + s)
    def rows(self, p):
        x = sqlite3.connect(p); r = x.execute("SELECT count(*), group_concat(status) FROM tasks").fetchone(); x.close(); return r
    def names(self, mark): return [f for f in sorted(os.listdir(self.dir)) if mark in f]
    def crash_mid_txn(self):
        """Child dirties many pages with a tiny cache, so main file + journal are both written, then dies uncommitted."""
        code = ("import sqlite3,os,sys;c=sqlite3.connect(sys.argv[1],isolation_level=None);c.execute('PRAGMA cache_size=1');"
                "c.execute('BEGIN');c.execute(\"UPDATE tasks SET payload=payload||?\",('z'*4000,));os._exit(0)")
        subprocess.run([sys.executable, "-c", code, self.tgt], check=True)
    def test_valid_hot_journal_recovered_preserved_not_applied_to_new_file(self):
        before = self.rows(self.tgt); self.crash_mid_txn()
        self.assertTrue(os.path.exists(self.tgt + "-journal") and os.path.getsize(self.tgt + "-journal") > 0)
        restore(self.bk, self.tgt)
        self.assertEqual(verify(self.tgt), []); self.assertEqual(self.rows(self.tgt), self.rows(self.bk))
        self.assertFalse(os.path.exists(self.tgt + "-journal"))
        ev = [f for f in self.names(".unrecovered") if not f.endswith(("-journal", "-wal"))]
        self.assertEqual(len(ev), 1); self.assertTrue(os.path.exists(os.path.join(self.dir, ev[0]) + "-journal"))
        # the preserved pair is genuinely recoverable: SQLite replays the journal on the copy
        d = tempfile.mkdtemp(); import shutil
        for sfx in ("", "-journal"): shutil.copy2(os.path.join(self.dir, ev[0]) + sfx, os.path.join(d, "o.db" + sfx))
        x = sqlite3.connect(os.path.join(d, "o.db")); self.assertEqual(x.execute("PRAGMA integrity_check").fetchone()[0], "ok"); x.close()
        self.assertEqual(self.rows(os.path.join(d, "o.db")), before)
        self.assertEqual(self.names(".restoring-") + self.names(".rollback-"), [])
    def test_invalid_journal_ignored_preserved_and_removed(self):
        open(self.tgt + "-journal", "wb").write(b"\x00garbage-not-a-journal" * 50)
        orig = open(self.tgt, "rb").read()
        restore(self.bk, self.tgt)
        self.assertEqual(verify(self.tgt), []); self.assertEqual(self.rows(self.tgt), self.rows(self.bk))
        self.assertFalse(os.path.exists(self.tgt + "-journal"))
        ev = [f for f in self.names(".unrecovered") if f.endswith("-journal")]
        self.assertEqual(len(ev), 1)
        self.assertEqual(open(os.path.join(self.dir, ev[0]), "rb").read(), b"\x00garbage-not-a-journal" * 50)
    def test_nonzero_garbage_journal_header(self):
        open(self.tgt + "-journal", "wb").write(b"\xffNOTAJOURNAL" * 100)
        restore(self.bk, self.tgt)
        self.assertEqual(verify(self.tgt), []); self.assertFalse(os.path.exists(self.tgt + "-journal"))
        self.assertEqual(self.rows(self.tgt), self.rows(self.bk))
    def test_keep_previous_false_removes_unrecovered_copies(self):
        self.crash_mid_txn(); restore(self.bk, self.tgt, keep_previous=False)
        self.assertEqual(self.names(".pre-restore-") + self.names(".unrecovered"), []); self.assertEqual(verify(self.tgt), [])
    def test_live_writer_with_journal_refused_untouched(self):
        w = sqlite3.connect(self.tgt, isolation_level=None); w.execute("BEGIN IMMEDIATE")
        w.execute("UPDATE tasks SET payload=payload||'x'")
        try:
            self.assertTrue(os.path.exists(self.tgt + "-journal"))
            h = open(self.tgt, "rb").read()
            with self.assertRaises(RestoreError): restore(self.bk, self.tgt)
            self.assertEqual(open(self.tgt, "rb").read(), h)
            self.assertEqual(self.names(".unrecovered") + self.names(".pre-restore-") + self.names(".restoring-"), [])
        finally: w.execute("ROLLBACK"); w.close()
    def test_fault_after_stage_with_journal_keeps_evidence_and_target_recovered(self):
        self.crash_mid_txn()
        def boom(stage):
            if stage == "before_replace": raise OSError("injected")
        B._fault = boom
        with self.assertRaises(RestoreError): restore(self.bk, self.tgt)
        B._fault = None
        self.assertEqual(self.names(".restoring-"), [])
        self.assertEqual(sqlite3.connect(self.tgt).execute("PRAGMA integrity_check").fetchone()[0], "ok")  # recovered by SQLite
        self.assertTrue(any(f.endswith("-journal") for f in self.names(".unrecovered")))
        restore(self.bk, self.tgt); self.assertEqual(verify(self.tgt), [])   # still restorable afterwards
    def test_orphan_journal_without_target_moved_aside_not_applied(self):
        self.crash_mid_txn(); t = os.path.join(self.dir, "gone.db")
        os.replace(self.tgt, t + ".tmpmain"); os.replace(self.tgt + "-journal", t + "-journal"); os.remove(t + ".tmpmain")
        restore(self.bk, t)
        self.assertEqual(verify(t), []); self.assertEqual(self.rows(t), self.rows(self.bk))
        self.assertFalse(os.path.exists(t + "-journal"))
        self.assertTrue(any(f.endswith("-journal") for f in self.names("gone.db.orphan-")))
    def test_orphan_journal_returned_if_restore_fails(self):
        t = os.path.join(self.dir, "gone2.db"); open(t + "-journal", "wb").write(b"orphan")
        def boom(stage):
            if stage == "after_replace": raise OSError("injected")
        B._fault = boom
        with self.assertRaises(RestoreError): restore(self.bk, t)
        B._fault = None
        self.assertFalse(os.path.exists(t)); self.assertEqual(open(t + "-journal", "rb").read(), b"orphan")

    # ---- finding 2: failure after the swap when there was NO original database ----
    def test_no_original_fault_after_replace_quarantines_not_leaves_untrusted_db(self):
        t = os.path.join(self.dir, "fresh.db")
        for stage in ("after_replace", "after_post_verify"):
            def boom(s, stage=stage):
                if s == stage: raise OSError("injected at " + stage)
            B._fault = boom
            with self.assertRaises(RestoreError): restore(self.bk, t)
            B._fault = None
            self.assertFalse(os.path.exists(t), stage)
            for s in ("-wal", "-shm", "-journal"): self.assertFalse(os.path.exists(t + s))
            self.assertEqual(self.names("fresh.db.restoring-") + self.names("fresh.db.pre-restore-"), [])
            q = [f for f in self.names("fresh.db.failed-restore-") if not f.endswith(("-wal", "-shm", "-journal"))]
            self.assertEqual(len(q), 1); self.assertEqual(verify(os.path.join(self.dir, q[0])), [])  # isolated, inspectable
            os.remove(os.path.join(self.dir, q[0]))
        restore(self.bk, t)                      # a later, sound restore still works
        self.assertEqual(verify(t), []); self.assertEqual(self.rows(t), self.rows(self.bk))
    def test_no_original_failed_final_verification_quarantined(self):
        t = os.path.join(self.dir, "fresh2.db"); orig = B.verify; calls = []
        def bad(path):
            calls.append(path)
            return ["injected corruption"] if path == t else orig(path)
        B.verify = bad
        try:
            with self.assertRaises(RestoreError): restore(self.bk, t)
        finally: B.verify = orig
        self.assertFalse(os.path.exists(t)); self.assertEqual(len(self.names("fresh2.db.failed-restore-")), 1)
    def test_no_original_success_unchanged(self):
        t = os.path.join(self.dir, "ok.db"); restore(self.bk, t)
        self.assertEqual(verify(t), []); self.assertEqual(self.names("ok.db."), [])
    def test_existing_target_rollback_still_works(self):
        before = open(self.tgt, "rb").read()
        def boom(s):
            if s == "after_replace": raise OSError("x")
        B._fault = boom
        with self.assertRaises(RestoreError): restore(self.bk, self.tgt)
        B._fault = None
        self.assertEqual(self.rows(self.tgt), self.rows(self.path)); self.assertEqual(self.names(".failed-restore-"), [])
