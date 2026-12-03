"""Durable orchestration state, kept in the SAME SQLite database file as TaskCore.

Why the same file: the task state machine, its audit log and the orchestration
records must survive or fail together as far as is practical, and the operator
gets one file to back up (taskcore.backup already verifies it). Orchestration
never writes to TaskCore's tables and TaskCore never reads ours, so the two
layers stay separate; the file is shared, the ownership is not.

Durability model / crash windows
--------------------------------
TaskCore owns task state. Orchestration records are a durable *projection* plus
the facts TaskCore cannot hold (priority, dependencies, acceptance criteria,
assignment history, verification evidence). A single crash can therefore leave
the two slightly out of step (e.g. the claim committed but the assignment row
did not). ``Orchestrator._reconcile()`` repairs every such window on restart:
TaskCore always wins, and a running task with no assignment is adopted rather
than lost. Nothing is silently dropped.

Append-only audit: ``orch_events`` and ``orch_verifications`` reject UPDATE and
DELETE with triggers, exactly like TaskCore's ``events`` table.
"""
import json
import os
import sqlite3
import threading
import time

from . import models

SCHEMA = """
CREATE TABLE IF NOT EXISTS orch_meta(
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS orch_tasks(
  task_id TEXT PRIMARY KEY,
  priority INTEGER NOT NULL DEFAULT 0,
  requires TEXT NOT NULL DEFAULT '[]',
  depends_on TEXT NOT NULL DEFAULT '[]',
  acceptance TEXT,
  deadline REAL,
  attempt_timeout REAL,
  heartbeat_timeout REAL,
  progress_timeout REAL,
  on_verification_failure TEXT NOT NULL DEFAULT 'retry',
  max_verification_failures INTEGER,
  idem_key TEXT,
  backoff_until REAL,
  retry_delay REAL,
  last_failure_kind TEXT,
  last_failure_at REAL,
  verification_status TEXT NOT NULL DEFAULT 'none',
  verification_failures INTEGER NOT NULL DEFAULT 0,
  last_progress_at REAL,
  last_assignment_id TEXT,
  dispatched_count INTEGER NOT NULL DEFAULT 0,
  banned_workers TEXT NOT NULL DEFAULT '[]',
  created_at REAL NOT NULL,
  updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS orch_workers(
  worker_id TEXT PRIMARY KEY,
  capabilities TEXT NOT NULL DEFAULT '[]',
  max_concurrency INTEGER NOT NULL DEFAULT 1,
  status TEXT NOT NULL DEFAULT 'online',
  instance_id TEXT,
  registered_at REAL NOT NULL,
  last_heartbeat_at REAL,
  last_assigned_at REAL,
  consecutive_failures INTEGER NOT NULL DEFAULT 0,
  total_successes INTEGER NOT NULL DEFAULT 0,
  total_failures INTEGER NOT NULL DEFAULT 0,
  note TEXT,
  updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS orch_assignments(
  assignment_id TEXT PRIMARY KEY,
  task_id TEXT NOT NULL,
  worker_id TEXT NOT NULL,
  attempt INTEGER,
  attempt_id TEXT,
  fence INTEGER,
  state TEXT NOT NULL,
  outcome TEXT,
  failure_kind TEXT,
  error TEXT,
  evidence TEXT,
  pid INTEGER,
  adopted INTEGER NOT NULL DEFAULT 0,
  started_at REAL NOT NULL,
  heartbeat_at REAL,
  finished_at REAL,
  deadline REAL,
  updated_at REAL NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_orch_one_live_assignment
  ON orch_assignments(task_id) WHERE state IN ('reserved','active','execution_done','verifying');
CREATE INDEX IF NOT EXISTS idx_orch_assign_task ON orch_assignments(task_id, started_at);
CREATE INDEX IF NOT EXISTS idx_orch_assign_state ON orch_assignments(state);
CREATE INDEX IF NOT EXISTS idx_orch_assign_worker ON orch_assignments(worker_id, state);
CREATE TABLE IF NOT EXISTS orch_verifications(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  task_id TEXT NOT NULL,
  assignment_id TEXT NOT NULL,
  attempt INTEGER,
  verifier TEXT NOT NULL,
  passed INTEGER NOT NULL,
  reasons TEXT NOT NULL DEFAULT '[]',
  evidence TEXT,
  result_digest TEXT,
  started_at REAL NOT NULL,
  finished_at REAL NOT NULL
);
-- Single-row ownership lease: at most one live orchestrator owns this database.
-- Acquisition is a BEGIN IMMEDIATE check-and-set, so two instances racing on the
-- same file cannot both win; expiry lets a successor take over after a crash.
CREATE TABLE IF NOT EXISTS orch_owner(
  id INTEGER PRIMARY KEY CHECK (id = 1),
  instance_id TEXT NOT NULL,
  token TEXT NOT NULL,
  acquired_at REAL NOT NULL,
  heartbeat_at REAL NOT NULL,
  expires_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS orch_events(
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  ts REAL NOT NULL,
  type TEXT NOT NULL,
  task_id TEXT,
  worker_id TEXT,
  assignment_id TEXT,
  detail TEXT
);
CREATE TRIGGER IF NOT EXISTS orch_events_no_update BEFORE UPDATE ON orch_events
BEGIN SELECT RAISE(ABORT,'orch_events is append-only'); END;
CREATE TRIGGER IF NOT EXISTS orch_events_no_delete BEFORE DELETE ON orch_events
BEGIN SELECT RAISE(ABORT,'orch_events is append-only'); END;
CREATE TRIGGER IF NOT EXISTS orch_verifications_no_update BEFORE UPDATE ON orch_verifications
BEGIN SELECT RAISE(ABORT,'orch_verifications is append-only'); END;
CREATE TRIGGER IF NOT EXISTS orch_verifications_no_delete BEFORE DELETE ON orch_verifications
BEGIN SELECT RAISE(ABORT,'orch_verifications is append-only'); END;
CREATE INDEX IF NOT EXISTS idx_orch_events_task ON orch_events(task_id, seq);
CREATE INDEX IF NOT EXISTS idx_orch_events_type ON orch_events(type, seq);
CREATE INDEX IF NOT EXISTS idx_orch_tasks_backoff ON orch_tasks(backoff_until);
CREATE INDEX IF NOT EXISTS idx_orch_verif_task ON orch_verifications(task_id, id);
"""

TASK_FIELDS = frozenset({
    "priority", "requires", "depends_on", "acceptance", "deadline", "attempt_timeout",
    "heartbeat_timeout", "progress_timeout", "on_verification_failure",
    "max_verification_failures", "idem_key", "backoff_until", "retry_delay",
    "last_failure_kind", "last_failure_at", "verification_status", "verification_failures",
    "last_progress_at", "last_assignment_id", "dispatched_count", "banned_workers",
    "updated_at",
})
WORKER_FIELDS = frozenset({
    "capabilities", "max_concurrency", "status", "instance_id", "last_heartbeat_at",
    "last_assigned_at", "consecutive_failures", "total_successes", "total_failures",
    "note", "updated_at",
})
ASSIGNMENT_FIELDS = frozenset({
    "worker_id", "attempt", "attempt_id", "fence", "state", "outcome", "failure_kind",
    "error", "evidence", "pid", "adopted", "heartbeat_at", "finished_at", "deadline",
    "updated_at",
})


class StoreError(Exception):
    pass


class DuplicateActiveAssignment(StoreError):
    pass


class OwnershipConflict(StoreError):
    """The database is owned by a different, still-live orchestrator instance."""

    def __init__(self, holder, expires_at):
        self.holder = holder
        self.expires_at = expires_at
        super().__init__("database is owned by live orchestrator %r (ownership lease "
                         "expires at %.3f)" % (holder, expires_at))


class FencingError(StoreError):
    """A write was refused by the ownership fence inside the write transaction.

    Raised when this process no longer holds the live ownership lease (another
    orchestrator took it over, or our own lease expired) but attempted to write
    orchestration state anyway. The check runs inside the same BEGIN IMMEDIATE
    transaction as the write, so a stale orchestrator cannot slip a write
    between a passed ownership check and the write itself."""

    def __init__(self, instance_id):
        self.instance_id = instance_id
        super().__init__("write refused: instance %r does not hold the live ownership "
                         "lease (fenced out)" % (instance_id,))


class OrchestrationStore:
    """One SQLite database, one connection per thread (same model as TaskCore)."""

    def __init__(self, path, clock):
        if not path or path == ":memory:" or str(path).startswith("file:"):
            raise StoreError("path must be a real filesystem path")
        self.path = os.fspath(path)
        self.clock = clock
        self._local = threading.local()
        self._lock = threading.Lock()
        self._conns = []
        self._closed = False
        self._pid = os.getpid()
        # Write fence: while set, every mutating transaction validates the
        # orch_owner row against these (instance_id, token) credentials inside
        # the transaction itself. Set when this process acquires the ownership
        # lease, refreshed when it re-acquires, and deliberately KEPT (stale)
        # after the lease is lost: that is what makes a fenced-out orchestrator
        # unable to write. None before the first acquisition, where the
        # orchestrator's _ensure_owner entry-point checks gate every write.
        self._fence = None
        self.db  # create schema eagerly on this thread

    # -- write fence ----------------------------------------------------
    @property
    def fence(self):
        """Current (instance_id, token) write-fence credentials, or None."""
        return self._fence

    def enable_fence(self, instance_id, token):
        self._fence = (instance_id, token)

    def disable_fence(self):
        self._fence = None

    def _check_fence(self, conn=None):
        """Validate the fence against the live owner row. Runs INSIDE the
        caller's write transaction: the check and the write commit or roll
        back together, closing the race between validation and write."""
        fence = self._fence
        if fence is None or getattr(self._local, "fence_bypass", False):
            return
        instance_id, token = fence
        row = (conn or self.db).execute(
            "SELECT instance_id, token, expires_at FROM orch_owner WHERE id=1").fetchone()
        if (row is None or row["instance_id"] != instance_id
                or row["token"] != token or row["expires_at"] <= time.time()):
            raise FencingError(instance_id)

    @property
    def db(self):
        if os.getpid() != self._pid:
            raise StoreError("OrchestrationStore is not fork-safe")
        c = getattr(self._local, "conn", None)
        if c is not None:
            if self._closed:
                raise StoreError("store is closed")
            return c
        with self._lock:
            if self._closed:
                raise StoreError("store is closed")
            self._reap_locked()
            c = sqlite3.connect(self.path, isolation_level=None, timeout=30,
                                check_same_thread=False)
            try:
                c.row_factory = sqlite3.Row
                c.execute("PRAGMA busy_timeout=30000")
                c.execute("PRAGMA journal_mode=WAL")
                c.execute("PRAGMA synchronous=FULL")
                c.executescript(SCHEMA)
            except BaseException:
                c.close()
                raise
            self._conns.append((threading.current_thread(), c))
        self._local.conn = c
        return c

    def _reap_locked(self):
        keep = []
        for th, c in self._conns:
            if th.is_alive():
                keep.append((th, c))
            else:
                try:
                    c.close()
                except Exception:
                    pass
        self._conns = keep

    def close(self):
        with self._lock:
            self._closed = True
            conns, self._conns = self._conns, []
        for _, c in conns:
            try:
                c.close()
            except Exception:
                pass
        self._local = threading.local()

    # -- transactions ---------------------------------------------------
    def tx(self):
        return _Tx(self)

    def _exec(self, sql, params=()):
        return self.db.execute(sql, params)

    # -- meta -----------------------------------------------------------
    def meta_get(self, key, default=None):
        r = self._exec("SELECT value FROM orch_meta WHERE key=?", (key,)).fetchone()
        return default if r is None else r["value"]

    def meta_set(self, key, value):
        with self.tx():
            self._exec("INSERT INTO orch_meta(key,value) VALUES(?,?) "
                       "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, str(value)))

    # -- single-orchestrator ownership ------------------------------------
    def owner_get(self):
        r = self._exec("SELECT * FROM orch_owner WHERE id=1").fetchone()
        return None if r is None else dict(r)

    def _owner_tx(self):
        """Transaction for the ownership primitives themselves, which by
        definition manage the row the fence checks and must not be fenced."""
        self._local.fence_bypass = True
        try:
            return _OwnerTx(self)
        except BaseException:
            self._local.fence_bypass = False
            raise

    def owner_acquire(self, instance_id, token, ttl):
        """Atomically take or keep ownership. One transaction: check-and-set.

        Succeeds when there is no owner row, the row already carries THIS exact
        token, or its lease has expired (the previous owner crashed without
        releasing). Raises OwnershipConflict whenever a live lease is held by
        anyone else - identity is the token, never the instance_id: a second
        orchestrator that merely reuses a live owner's instance_id is refused
        exactly like any other contender. The acquisition and its audit record
        commit together.

        Timestamps are wall time (time.time), never the orchestrator's clock:
        ownership is about real liveness across processes, and a fake/replay
        clock must not be able to make a live owner look dead.
        """
        now = time.time()
        with self._owner_tx():
            row = self._exec("SELECT * FROM orch_owner WHERE id=1").fetchone()
            if row is not None and row["token"] != token and row["expires_at"] > now:
                raise OwnershipConflict(row["instance_id"], row["expires_at"])
            previous = None if row is None or row["token"] == token else {
                "instance_id": row["instance_id"], "expires_at": row["expires_at"]}
            self._exec("INSERT INTO orch_owner(id,instance_id,token,acquired_at,"
                       "heartbeat_at,expires_at) VALUES(1,?,?,?,?,?) "
                       "ON CONFLICT(id) DO UPDATE SET instance_id=excluded.instance_id,"
                       "token=excluded.token, acquired_at=excluded.acquired_at,"
                       "heartbeat_at=excluded.heartbeat_at, expires_at=excluded.expires_at",
                       (instance_id, token, now, now, now + ttl))
            self._exec("INSERT INTO orch_events(ts,type,detail) VALUES(?,?,?)",
                       (now, "ownership_acquired",
                        json.dumps({"instance_id": instance_id, "ttl": ttl,
                                    "previous": previous}, sort_keys=True)))
            return previous

    def owner_heartbeat(self, instance_id, token, ttl):
        """Renew our own live lease. Returns False if the row is no longer ours."""
        now = time.time()
        with self._owner_tx():
            row = self._exec("SELECT * FROM orch_owner WHERE id=1").fetchone()
            if row is None or row["instance_id"] != instance_id or row["token"] != token:
                return False
            self._exec("UPDATE orch_owner SET heartbeat_at=?, expires_at=? WHERE id=1",
                       (now, now + ttl))
            return True

    def owner_release(self, instance_id, token):
        """Give up ownership on shutdown. Only our own token can release our row."""
        with self._owner_tx():
            cur = self._exec("DELETE FROM orch_owner WHERE id=1 AND instance_id=? AND token=?",
                             (instance_id, token))
            if cur.rowcount:
                self._exec("INSERT INTO orch_events(ts,type,detail) VALUES(?,?,?)",
                           (time.time(), "ownership_released",
                            json.dumps({"instance_id": instance_id}, sort_keys=True)))
                return True
            return False

    # -- task metadata --------------------------------------------------
    def put_task(self, spec, now=None):
        now = self.clock() if now is None else now
        row = spec.to_row(now)
        cols = ", ".join(row)
        ph = ", ".join("?" for _ in row)
        with self.tx():
            self._exec("INSERT INTO orch_tasks(%s) VALUES(%s) "
                       "ON CONFLICT(task_id) DO NOTHING" % (cols, ph), tuple(row.values()))
        return self.get_task(spec.task_id)

    def get_task(self, task_id):
        r = self._exec("SELECT * FROM orch_tasks WHERE task_id=?", (task_id,)).fetchone()
        return None if r is None else dict(r)

    def all_tasks(self):
        return [dict(r) for r in self._exec("SELECT * FROM orch_tasks ORDER BY created_at, task_id")]

    def task_ids(self):
        return [r["task_id"] for r in self._exec("SELECT task_id FROM orch_tasks")]

    def update_task(self, task_id, **fields):
        bad = set(fields) - TASK_FIELDS
        if bad:
            raise StoreError("unknown orch_tasks fields: %s" % sorted(bad))
        if not fields:
            return
        fields.setdefault("updated_at", self.clock())
        q = ", ".join("%s=?" % k for k in fields)
        with self.tx():
            self._exec("UPDATE orch_tasks SET %s WHERE task_id=?" % q,
                       (*fields.values(), task_id))

    def ban_worker(self, task_id, worker_id):
        with self.tx():
            r = self._exec("SELECT banned_workers FROM orch_tasks WHERE task_id=?", (task_id,)).fetchone()
            if r is None:
                return
            banned = json.loads(r["banned_workers"])
            if worker_id not in banned:
                banned.append(worker_id)
                self._exec("UPDATE orch_tasks SET banned_workers=?, updated_at=? WHERE task_id=?",
                           (json.dumps(banned), self.clock(), task_id))

    # -- workers --------------------------------------------------------
    def put_worker(self, spec, now=None):
        now = self.clock() if now is None else now
        row = spec.to_row(now)
        cols = ", ".join(row)
        ph = ", ".join("?" for _ in row)
        with self.tx():
            self._exec("INSERT INTO orch_workers(%s) VALUES(%s) "
                       "ON CONFLICT(worker_id) DO UPDATE SET "
                       "capabilities=excluded.capabilities, max_concurrency=excluded.max_concurrency, "
                       "status=excluded.status, instance_id=excluded.instance_id, "
                       "last_heartbeat_at=excluded.last_heartbeat_at, note=excluded.note, "
                       "updated_at=excluded.updated_at" % (cols, ph), tuple(row.values()))
        return self.get_worker(spec.worker_id)

    def get_worker(self, worker_id):
        r = self._exec("SELECT * FROM orch_workers WHERE worker_id=?", (worker_id,)).fetchone()
        return None if r is None else dict(r)

    def list_workers(self, include_removed=False):
        q = "SELECT * FROM orch_workers"
        if not include_removed:
            q += " WHERE status != 'removed'"
        return [dict(r) for r in self._exec(q + " ORDER BY worker_id")]

    def update_worker(self, worker_id, **fields):
        bad = set(fields) - WORKER_FIELDS
        if bad:
            raise StoreError("unknown orch_workers fields: %s" % sorted(bad))
        if not fields:
            return
        fields.setdefault("updated_at", self.clock())
        q = ", ".join("%s=?" % k for k in fields)
        with self.tx():
            self._exec("UPDATE orch_workers SET %s WHERE worker_id=?" % q,
                       (*fields.values(), worker_id))

    def mark_instance_workers_offline(self, instance_id):
        """Workers registered by another orchestrator process are not runnable here."""
        out = []
        with self.tx():
            rows = self._exec("SELECT worker_id FROM orch_workers WHERE status != 'removed' "
                              "AND (instance_id IS NULL OR instance_id != ?)", (instance_id,)).fetchall()
            for r in rows:
                out.append(r["worker_id"])
                self._exec("UPDATE orch_workers SET status='offline', updated_at=? WHERE worker_id=?",
                           (self.clock(), r["worker_id"]))
        return out

    # -- assignments ----------------------------------------------------
    def create_assignment(self, assignment_id, task_id, worker_id, now=None, state="reserved",
                          attempt=None, attempt_id=None, fence=None, deadline=None):
        now = self.clock() if now is None else now
        try:
            with self.tx():
                self._exec(
                    "INSERT INTO orch_assignments(assignment_id,task_id,worker_id,attempt,attempt_id,"
                    "fence,state,started_at,heartbeat_at,deadline,updated_at) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                    (assignment_id, task_id, worker_id, attempt, attempt_id, fence, state,
                     now, now, deadline, now))
                # The creation itself is an audit fact: without it the log cannot
                # explain an assignment's initial state, and a reservation that never
                # transitioned (the crash window _reconcile repairs) would look forged.
                self._exec(
                    "INSERT INTO orch_events(ts,type,task_id,worker_id,assignment_id,detail)"
                    " VALUES(?,?,?,?,?,?)",
                    (now, "assignment", task_id, worker_id, assignment_id,
                     json.dumps({"assignment_id": assignment_id, "from": None, "to": state,
                                 "reason": "created", "attempt": attempt, "fence": fence},
                                sort_keys=True)))
        except sqlite3.IntegrityError as e:
            raise DuplicateActiveAssignment("task %s already has a live assignment (%s)" % (task_id, e))
        return self.get_assignment(assignment_id)

    def get_assignment(self, assignment_id):
        r = self._exec("SELECT * FROM orch_assignments WHERE assignment_id=?",
                       (assignment_id,)).fetchone()
        return None if r is None else dict(r)

    def update_assignment(self, assignment_id, **fields):
        bad = set(fields) - ASSIGNMENT_FIELDS
        if bad:
            raise StoreError("unknown orch_assignments fields: %s" % sorted(bad))
        if not fields:
            return
        fields.setdefault("updated_at", self.clock())
        q = ", ".join("%s=?" % k for k in fields)
        with self.tx():
            self._exec("UPDATE orch_assignments SET %s WHERE assignment_id=?" % q,
                       (*fields.values(), assignment_id))

    def live_assignments(self):
        return [dict(r) for r in self._exec(
            "SELECT * FROM orch_assignments WHERE state IN "
            "('reserved','active','execution_done','verifying') ORDER BY started_at, assignment_id")]

    def all_assignments(self):
        return [dict(r) for r in self._exec(
            "SELECT * FROM orch_assignments ORDER BY started_at, rowid")]

    def assignment_transition(self, assignment_id, to_state, reason="", **fields):
        """Move an assignment to `to_state` and append the audit event in one transaction.

        The current state is re-read inside the transaction, so a concurrent change is
        detected (StoreError) instead of being silently overwritten. Illegal
        transitions are refused, which is what makes the audit log replayable.
        """
        bad = set(fields) - ASSIGNMENT_FIELDS
        if bad:
            raise StoreError("unknown orch_assignments fields: %s" % sorted(bad))
        with self.tx():
            row = self._exec("SELECT * FROM orch_assignments WHERE assignment_id=?",
                             (assignment_id,)).fetchone()
            if row is None:
                raise StoreError("unknown assignment %r" % (assignment_id,))
            frm = row["state"]
            allowed = models.ASSIGNMENT_TRANSITIONS.get(frm)
            if allowed is None:
                raise StoreError("assignment %s is already terminal (%s)" % (assignment_id, frm))
            if to_state not in allowed:
                raise StoreError("illegal assignment transition %s -> %s (%s)"
                                 % (frm, to_state, assignment_id))
            now = self.clock()
            cols = dict(fields)
            cols["state"] = to_state
            cols["updated_at"] = now
            if to_state in models.ASSIGNMENT_TERMINAL and "finished_at" not in cols:
                cols["finished_at"] = now
            q = ", ".join("%s=?" % k for k in cols)
            self._exec("UPDATE orch_assignments SET %s WHERE assignment_id=?" % q,
                       (*cols.values(), assignment_id))
            detail = {"assignment_id": assignment_id, "from": frm, "to": to_state,
                      "reason": reason}
            for k in ("attempt", "fence", "outcome", "failure_kind", "worker_id"):
                if k in cols and cols[k] is not None:
                    detail[k] = cols[k]
            self._exec("INSERT INTO orch_events(ts,type,task_id,worker_id,assignment_id,detail)"
                       " VALUES(?,?,?,?,?,?)",
                       (now, "assignment", row["task_id"], cols.get("worker_id", row["worker_id"]),
                        assignment_id, json.dumps(detail, sort_keys=True, default=str)))
        return self.get_assignment(assignment_id)

    def assignments_for(self, task_id):
        return [dict(r) for r in self._exec(
            "SELECT * FROM orch_assignments WHERE task_id=? ORDER BY started_at, rowid", (task_id,))]

    def last_assignment(self, task_id):
        r = self._exec("SELECT * FROM orch_assignments WHERE task_id=? ORDER BY started_at DESC, rowid DESC "
                       "LIMIT 1", (task_id,)).fetchone()
        return None if r is None else dict(r)

    def assignments_for_worker(self, worker_id, live_only=False):
        q = "SELECT * FROM orch_assignments WHERE worker_id=?"
        if live_only:
            q += " AND state IN ('reserved','active','execution_done','verifying')"
        return [dict(r) for r in self._exec(q + " ORDER BY started_at", (worker_id,))]

    def live_loads(self):
        loads = {}
        for r in self._exec("SELECT worker_id, count(*) n FROM orch_assignments WHERE state IN "
                            "('reserved','active','execution_done','verifying') GROUP BY worker_id"):
            loads[r["worker_id"]] = r["n"]
        return loads

    # -- verification ---------------------------------------------------
    def record_verification(self, task_id, assignment_id, attempt, verifier, passed, reasons,
                            evidence, digest, started_at, finished_at):
        with self.tx():
            cur = self._exec(
                "INSERT INTO orch_verifications(task_id,assignment_id,attempt,verifier,passed,reasons,"
                "evidence,result_digest,started_at,finished_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
                (task_id, assignment_id, attempt, verifier, 1 if passed else 0,
                 json.dumps(list(reasons), sort_keys=True),
                 json.dumps(evidence or {}, sort_keys=True, default=str), digest,
                 started_at, finished_at))
            return cur.lastrowid

    def verifications_for(self, task_id):
        return [dict(r) for r in self._exec(
            "SELECT * FROM orch_verifications WHERE task_id=? ORDER BY id", (task_id,))]

    def all_verifications(self):
        return [dict(r) for r in self._exec("SELECT * FROM orch_verifications ORDER BY id")]

    # -- audit ----------------------------------------------------------
    def event(self, type_, task_id=None, worker_id=None, assignment_id=None, detail=None, ts=None):
        with self.tx():
            cur = self._exec(
                "INSERT INTO orch_events(ts,type,task_id,worker_id,assignment_id,detail) "
                "VALUES(?,?,?,?,?,?)",
                (self.clock() if ts is None else ts, type_, task_id, worker_id, assignment_id,
                 None if detail is None else json.dumps(detail, sort_keys=True, default=str)))
            return cur.lastrowid

    def events(self, task_id=None, since_seq=0, limit=None, type_=None):
        q = "SELECT * FROM orch_events WHERE seq > ?"
        p = [since_seq]
        if task_id is not None:
            q += " AND task_id=?"; p.append(task_id)
        if type_ is not None:
            q += " AND type=?"; p.append(type_)
        q += " ORDER BY seq"
        if limit:
            q += " LIMIT %d" % int(limit)
        return [dict(r) for r in self._exec(q, tuple(p))]

    def event_count(self):
        return self._exec("SELECT count(*) n FROM orch_events").fetchone()["n"]


class _Tx:
    def __init__(self, store):
        self.store = store
        self.depth = 0

    def __enter__(self):
        if getattr(self.store._local, "in_tx", False):
            raise StoreError("nested store transaction (would deadlock on the write lock)")
        self.store._local.in_tx = True
        try:
            self.store.db.execute("BEGIN IMMEDIATE")
            # Ownership fence: with the write lock already held, prove this
            # process still owns the database before any write can happen.
            self.store._check_fence()
        except BaseException:
            try:
                self.store.db.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            self.store._local.in_tx = False
            raise
        return self

    def __exit__(self, et, ev, tb):
        try:
            if et is None:
                try:
                    self.store.db.execute("COMMIT")
                except BaseException:
                    try:
                        self.store.db.execute("ROLLBACK")
                    except sqlite3.Error:
                        pass
                    raise
            else:
                try:
                    self.store.db.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
        finally:
            self.store._local.in_tx = False
        return False


class _OwnerTx(_Tx):
    """_Tx variant used by the ownership primitives: the fence bypass set by
    OrchestrationStore._owner_tx lasts exactly as long as the transaction."""

    def __exit__(self, et, ev, tb):
        try:
            return super().__exit__(et, ev, tb)
        finally:
            self.store._local.fence_bypass = False
