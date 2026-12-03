"""P1 task core: SQLite, strict state machine, append-only audit log,
lease + attempt id + fencing token, idempotent enqueue. stdlib only."""
import json, math, os, re, sqlite3, threading, time, uuid

# THREADING MODEL (supported, tested):
#  * One TaskCore may be shared by many threads. Each thread transparently gets
#    its own sqlite3 connection (threading.local); a connection is never used by
#    a thread other than its creator. close() closes every connection the
#    instance opened. Connections of threads that have exited are closed lazily
#    the next time any thread opens a connection, or by close().
#  * Many TaskCore instances / processes may open the same file; SQLite file
#    locking + BEGIN IMMEDIATE serialise writers (single host, local filesystem).
#  * A TaskCore is NOT fork-safe: a child process must create a new TaskCore.
#  * Network filesystems and multi-host access are unsupported and untested.
#  * TaskCore does no authentication. attempt_id+fence are bearer tokens; see
#    _check_attempt for the optional `worker` ownership check.

STATES = ("queued", "running", "completed", "failed", "cancelled")
TERMINAL = {"completed", "failed", "cancelled"}
# (from, to) pairs that are legal. Everything else is refused.
TRANSITIONS = {
    ("queued", "running"),      # claim
    ("running", "running"),     # heartbeat (lease extension, same attempt)
    ("running", "completed"),   # complete
    ("running", "queued"),      # fail with retries left / lease expiry recovery
    ("running", "failed"),      # fail with no retries left / lease expiry exhausted
    ("queued", "cancelled"),
    ("running", "cancelled"),
}

SCHEMA = """
CREATE TABLE IF NOT EXISTS tasks(
  id TEXT PRIMARY KEY,
  idem_key TEXT UNIQUE,
  payload TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('queued','running','completed','failed','cancelled')),
  attempts INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 3,
  fence INTEGER NOT NULL DEFAULT 0,
  attempt_id TEXT,
  lease_owner TEXT,
  lease_expires REAL,
  result TEXT,
  error TEXT,
  created_at REAL NOT NULL,
  updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS events(
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  task_id TEXT NOT NULL,
  type TEXT NOT NULL,
  from_state TEXT,
  to_state TEXT,
  attempt_id TEXT,
  fence INTEGER,
  actor TEXT,
  detail TEXT,
  ts REAL NOT NULL
);
CREATE TRIGGER IF NOT EXISTS events_no_update BEFORE UPDATE ON events
BEGIN SELECT RAISE(ABORT,'events is append-only'); END;
CREATE TRIGGER IF NOT EXISTS events_no_delete BEFORE DELETE ON events
BEGIN SELECT RAISE(ABORT,'events is append-only'); END;
CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks(status, created_at);
"""


class TaskError(Exception): pass
class IllegalTransition(TaskError): pass
class StaleAttempt(TaskError): pass
class NotFound(TaskError): pass
class ValidationError(TaskError, ValueError): pass
class Closed(TaskError): pass
class FencingError(TaskError): pass  # write refused by the caller-supplied write fence (P2)

_ID_RE = re.compile(r"^[A-Za-z0-9_.:\-]{1,128}$")
MAX_ATTEMPTS_LIMIT = 1000


def _str(name, v, maxlen=256, allow_empty=False):
    if not isinstance(v, str) or (not v and not allow_empty) or len(v) > maxlen or "\x00" in v:
        raise ValidationError(f"{name} must be a{'' if allow_empty else ' non-empty'} str (<= {maxlen} chars, no NUL)")
    return v


def _int(name, v, lo=None, hi=None):
    if isinstance(v, bool) or not isinstance(v, int) or (lo is not None and v < lo) or (hi is not None and v > hi):
        raise ValidationError(f"{name} must be an int in [{lo}, {hi}]")
    return v


def _json(name, v):
    try:
        return json.dumps(v, sort_keys=True, allow_nan=False)
    except (TypeError, ValueError) as e:
        raise ValidationError(f"{name} must be JSON-serialisable (no NaN/Infinity): {e}")


class TaskCore:
    def __init__(self, path, clock=time.time, lease_seconds=30.0, write_fence=None):
        if isinstance(lease_seconds, bool) or not isinstance(lease_seconds, (int, float)) \
                or not math.isfinite(lease_seconds) or lease_seconds <= 0:
            raise ValidationError("lease_seconds must be a finite number > 0")
        if not callable(clock):
            raise ValidationError("clock must be callable")
        if write_fence is not None and not callable(write_fence):
            raise ValidationError("write_fence must be callable")
        # Optional caller-supplied fence, invoked with this thread's connection
        # at the start of every write transaction (after BEGIN IMMEDIATE): if it
        # raises, the transaction rolls back before any write. The P2
        # orchestrator uses it to bind every TaskCore write to the live
        # ownership lease, closing the race between ownership check and write.
        self._write_fence = write_fence
        self.path = os.fspath(path)
        if not self.path or self.path == ":memory:" or self.path.startswith("file:"):
            raise ValidationError("path must be a real filesystem path (in-memory/URI unsupported: "
                                  "per-thread connections would not share data)")
        self.clock = clock
        self.lease_seconds = lease_seconds
        self._crash_hook = None  # test seam: called between row update and event write
        self._local = threading.local()
        self._lock = threading.Lock()
        self._conns = []          # [(thread, connection)] guarded by _lock
        self._closed = False
        self._pid = os.getpid()
        self.db  # open this thread's connection now (creates schema, fails fast)

    @property
    def db(self):
        """This thread's own connection (never shared across threads)."""
        if os.getpid() != self._pid:
            raise TaskError("TaskCore is not fork-safe: create a new TaskCore in the child process")
        c = getattr(self._local, "conn", None)
        if c is not None:
            if self._closed:
                raise Closed("TaskCore is closed")
            return c
        with self._lock:
            if self._closed:
                raise Closed("TaskCore is closed")
            self._reap_dead_locked()
            c = sqlite3.connect(self.path, isolation_level=None, timeout=30,
                                check_same_thread=False)  # only so close()/reaping may close it; use stays single-thread
            try:
                c.row_factory = sqlite3.Row
                c.execute("PRAGMA busy_timeout=30000")
                c.execute("PRAGMA journal_mode=WAL")
                c.execute("PRAGMA synchronous=FULL")
                c.execute("PRAGMA foreign_keys=ON")
                c.executescript(SCHEMA)
            except BaseException:
                c.close(); raise
            self._conns.append((threading.current_thread(), c))
        self._local.conn = c
        return c

    def _reap_dead_locked(self):
        keep = []
        for th, c in self._conns:
            if th.is_alive(): keep.append((th, c))
            else:
                try: c.close()
                except Exception: pass
        self._conns = keep

    def close(self):
        """Close every connection this instance opened. Idempotent. Callers must
        stop using the core in other threads first (their next call raises Closed)."""
        with self._lock:
            self._closed = True
            conns, self._conns = self._conns, []
        for _, c in conns:
            try: c.close()
            except Exception: pass
        self._local = threading.local()

    # ---- internals
    def _tx(self):
        return _Tx(self.db, self._write_fence)

    def __enter__(self): return self
    def __exit__(self, *a): self.close()

    def _event(self, task_id, type_, frm, to, attempt_id, fence, actor, detail=None):
        self.db.execute(
            "INSERT INTO events(task_id,type,from_state,to_state,attempt_id,fence,actor,detail,ts)"
            " VALUES(?,?,?,?,?,?,?,?,?)",
            (task_id, type_, frm, to, attempt_id, fence, actor,
             None if detail is None else json.dumps(detail, sort_keys=True), self.clock()))

    def _row(self, task_id):
        r = self.db.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
        if r is None:
            raise NotFound(task_id)
        return r

    def _move(self, row, to, type_, actor, sets, detail=None):
        """Single choke point for every state change: validate, update, audit."""
        frm = row["status"]
        if (frm, to) not in TRANSITIONS:
            raise IllegalTransition(f"{frm} -> {to}")
        cols = dict(sets)
        cols["status"] = to
        cols["updated_at"] = self.clock()
        q = ", ".join(f"{k}=?" for k in cols)
        self.db.execute(f"UPDATE tasks SET {q} WHERE id=?", (*cols.values(), row["id"]))
        if self._crash_hook:
            self._crash_hook(type_)
        fence = cols.get("fence", row["fence"])
        att = cols["attempt_id"] if "attempt_id" in cols else row["attempt_id"]
        self._event(row["id"], type_, frm, to, att, fence, actor, detail)

    def _check_attempt(self, row, attempt_id, fence, worker=None):
        """attempt_id+fence are bearer tokens: TaskCore cannot tell WHO presents them.
        If `worker` is given it must equal the lease owner, which stops a worker that
        merely learned another's ids from acting AS ITSELF on that attempt. It is not
        authentication: a caller can lie about `worker`. Real enforcement (identity
        binding of workers to names) belongs in the future Broker/API layer."""
        _str("attempt_id", attempt_id); _int("fence", fence, 0)
        if worker is not None:
            _str("worker", worker)
        if row["status"] != "running":
            raise StaleAttempt(f"task is {row['status']}, not running")
        if row["attempt_id"] != attempt_id or row["fence"] != fence:
            raise StaleAttempt("attempt/fence mismatch (superseded)")
        if row["lease_expires"] is not None and row["lease_expires"] <= self.clock():
            raise StaleAttempt("lease expired")
        if worker is not None and row["lease_owner"] != worker:
            raise StaleAttempt("attempt belongs to a different worker")

    # ---- operations
    def enqueue(self, payload, idem_key=None, max_attempts=3, task_id=None):
        """Returns (task_id, created). Same idem_key -> same task, created=False."""
        _int("max_attempts", max_attempts, 1, MAX_ATTEMPTS_LIMIT)
        if idem_key is not None: _str("idem_key", idem_key, 255)
        if task_id is not None and (not isinstance(task_id, str) or not _ID_RE.match(task_id)):
            raise ValidationError("task_id must match [A-Za-z0-9_.:-]{1,128}")
        payload_json = _json("payload", payload)
        with self._tx():
            if idem_key is not None:
                r = self.db.execute("SELECT id FROM tasks WHERE idem_key=?", (idem_key,)).fetchone()
                if r:
                    return r["id"], False
            tid = task_id or "t_" + uuid.uuid4().hex[:16]
            if task_id is not None and self.db.execute("SELECT 1 FROM tasks WHERE id=?", (tid,)).fetchone():
                raise ValidationError(f"task_id already exists: {tid}")
            now = self.clock()
            self.db.execute(
                "INSERT INTO tasks(id,idem_key,payload,status,max_attempts,created_at,updated_at)"
                " VALUES(?,?,?,'queued',?,?,?)",
                (tid, idem_key, payload_json, max_attempts, now, now))
            self._event(tid, "enqueued", None, "queued", None, 0, "system",
                        {"idem_key": idem_key})
            return tid, True

    def claim(self, worker, task_id=None):
        """Atomically claim a queued task. Returns dict or None.

        Without `task_id` the oldest queued task is claimed (P1 behaviour, unchanged).
        With `task_id` that specific task is claimed if (and only if) it is still
        queued - added for P2 so the scheduler can honour priority, dependencies and
        capability matching instead of FIFO order. The claim itself is the same
        atomic, fenced transition either way.
        """
        _str("worker", worker)
        if task_id is not None:
            _str("task_id", task_id)
        with self._tx():
            if task_id is None:
                row = self.db.execute(
                    "SELECT * FROM tasks WHERE status='queued' ORDER BY created_at, rowid LIMIT 1").fetchone()
            else:
                row = self.db.execute(
                    "SELECT * FROM tasks WHERE id=? AND status='queued'", (task_id,)).fetchone()
            if row is None:
                return None
            attempt_id = "a_" + uuid.uuid4().hex
            fence = row["fence"] + 1
            self._move(row, "running", "claimed", worker, {
                "attempts": row["attempts"] + 1, "fence": fence, "attempt_id": attempt_id,
                "lease_owner": worker, "lease_expires": self.clock() + self.lease_seconds})
            return {"task_id": row["id"], "attempt_id": attempt_id, "fence": fence,
                    "payload": json.loads(row["payload"]), "attempt": row["attempts"] + 1}

    def heartbeat(self, task_id, attempt_id, fence, worker=None):
        _str("task_id", task_id)
        with self._tx():
            row = self._row(task_id)
            self._check_attempt(row, attempt_id, fence, worker)
            self._move(row, "running", "heartbeat", worker or row["lease_owner"],
                       {"lease_expires": self.clock() + self.lease_seconds})

    def complete(self, task_id, attempt_id, fence, result=None, worker=None):
        _str("task_id", task_id)
        result_json = _json("result", result)
        with self._tx():
            row = self._row(task_id)
            self._check_attempt(row, attempt_id, fence, worker)
            self._move(row, "completed", "completed", worker or row["lease_owner"],
                       {"result": result_json, "lease_expires": None,
                        "lease_owner": None})

    def fail(self, task_id, attempt_id, fence, error="", worker=None, retry=None):
        """Fail an attempt. `retry=None` keeps P1 behaviour (retry while attempts
        remain); `retry=False` forces a terminal failure for errors the caller knows
        are permanent (a bad input, a failed verification policy, a dependency that
        cannot succeed). A retry is still bounded by max_attempts."""
        _str("task_id", task_id)
        if retry is not None and not isinstance(retry, bool):
            raise ValidationError("retry must be True, False or None")
        with self._tx():
            row = self._row(task_id)
            self._check_attempt(row, attempt_id, fence, worker)
            retry = row["attempts"] < row["max_attempts"] if retry is None else retry
            # The attempt budget is authoritative: a caller asking for a retry on the
            # last attempt gets a terminal failure, never a task that is queued again
            # and then claimed past max_attempts (attempts > max breaks the invariant).
            if retry and row["attempts"] >= row["max_attempts"]:
                retry = False
            self._move(row, "queued" if retry else "failed", "failed", worker or row["lease_owner"],
                       {"error": str(error), "lease_expires": None, "lease_owner": None},
                       {"will_retry": retry})

    def cancel(self, task_id, reason="", actor="system"):
        _str("task_id", task_id); _str("actor", actor)
        if not isinstance(reason, str): raise ValidationError("reason must be str")
        with self._tx():
            row = self._row(task_id)
            self._move(row, "cancelled", "cancelled", actor,
                       {"lease_expires": None, "lease_owner": None, "attempt_id": None}, {"reason": reason})

    def recover_expired(self):
        """Requeue (or fail if attempts exhausted) running tasks whose lease expired."""
        out = []
        with self._tx():
            rows = self.db.execute(
                "SELECT * FROM tasks WHERE status='running' AND lease_expires<=?",
                (self.clock(),)).fetchall()
            for row in rows:
                retry = row["attempts"] < row["max_attempts"]
                self._move(row, "queued" if retry else "failed", "lease_expired", "recovery",
                           {"lease_expires": None, "lease_owner": None,
                            "error": "lease expired"}, {"will_retry": retry,
                            "old_attempt": row["attempt_id"]})
                out.append(row["id"])
        return out

    # ---- reads / integrity
    def get(self, task_id):
        _str("task_id", task_id)
        return dict(self._row(task_id))

    def counts(self):
        return {r["status"]: r["n"] for r in self.db.execute(
            "SELECT status, count(*) n FROM tasks GROUP BY status")}

    def events(self, task_id=None):
        q = "SELECT * FROM events" + (" WHERE task_id=?" if task_id else "") + " ORDER BY seq"
        return [dict(r) for r in self.db.execute(q, (task_id,) if task_id else ())]

    def check_invariants(self):
        """Returns list of violations (empty = healthy). Replays the audit log."""
        return check_connection(self.db)


def check_connection(db):
    """Audit-log replay + row-level invariants on any open connection (read-only use)."""
    bad = []
    last = {}
    ev = lambda: [dict(r) for r in db.execute("SELECT * FROM events ORDER BY seq")]
    maxfence = {}
    for e in ev():
        t = e["task_id"]
        if e["type"] == "enqueued":
            if t in last: bad.append(f"{t}: enqueued twice")
            last[t] = "queued"; continue
        if t not in last:
            bad.append(f"{t}: event seq {e['seq']} before enqueue")
        if last.get(t) != e["from_state"]:
            bad.append(f"{t}: log gap {last.get(t)} != {e['from_state']} at seq {e['seq']}")
        if (e["from_state"], e["to_state"]) not in TRANSITIONS:
            bad.append(f"{t}: illegal logged transition seq {e['seq']}")
        if e["fence"] is not None:
            if e["fence"] < maxfence.get(t, 0): bad.append(f"{t}: fence went backwards at seq {e['seq']}")
            maxfence[t] = e["fence"]
        last[t] = e["to_state"]
    present = set()
    for r in db.execute("SELECT * FROM tasks"):
        i = r["id"]; present.add(i)
        if last.get(i) != r["status"]:
            bad.append(f"{i}: row {r['status']} != log {last.get(i)}")
        if r["status"] == "running":
            if r["attempt_id"] is None or r["lease_owner"] is None or r["lease_expires"] is None:
                bad.append(f"{i}: running without attempt/lease")
        elif r["lease_owner"] is not None or r["lease_expires"] is not None:
            bad.append(f"{i}: {r['status']} still holds a lease")
        if r["attempts"] > r["max_attempts"]: bad.append(f"{i}: attempts {r['attempts']} > max {r['max_attempts']}")
        if r["fence"] != r["attempts"]: bad.append(f"{i}: fence {r['fence']} != attempts {r['attempts']}")
        if r["fence"] < maxfence.get(i, 0): bad.append(f"{i}: row fence behind log")
    for t in sorted(set(last) - present):
        bad.append(f"{t}: in audit log but row missing")
    for r in db.execute(
            "SELECT task_id,count(*) n FROM events WHERE type='completed' GROUP BY task_id HAVING n>1"):
        bad.append(f"{r['task_id']}: completed {r['n']} times")
    return bad


class _Tx:
    def __init__(self, db, fence=None): self.db, self.fence = db, fence
    def __enter__(self):
        self.db.execute("BEGIN IMMEDIATE")
        if self.fence is not None:
            try:
                self.fence(self.db)
            except BaseException:
                try: self.db.execute("ROLLBACK")
                except sqlite3.Error: pass
                raise
        return self
    def __exit__(self, et, ev, tb):
        if et is None:
            try: self.db.execute("COMMIT")
            except BaseException:
                try: self.db.execute("ROLLBACK")
                except sqlite3.Error: pass
                raise
        else:
            try: self.db.execute("ROLLBACK")
            except sqlite3.Error: pass
        return False
