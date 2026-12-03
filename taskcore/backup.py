"""Backup / verify / restore for a TaskCore SQLite file. stdlib only.

Guarantees (and their limits):
 * verify() never copies a live DB file. It opens the source read-only and takes a
   SQLite-consistent snapshot with the online backup API into an in-memory DB, then
   runs PRAGMA integrity_check + the audit-log/row invariants on that snapshot. No
   temp files, so concurrent verifications cannot collide.
 * backup() writes to a unique temp file next to the destination, verifies it, fsyncs
   and publishes it with an atomic no-overwrite link (rename fallback with an
   existence check). It never overwrites an existing destination.
 * restore() requires the TARGET TO BE QUIESCENT (no other connection/process using
   it). That is checked best-effort (exclusive write lock probe) but cannot be proven:
   idle readers in other processes are invisible to SQLite. Violating it is undefined.
   The replacement of the main DB file is a single os.replace (atomic on POSIX, same
   filesystem, since staging lives in the target's directory). The -wal/-shm sidecars
   are handled in separate steps, so the WHOLE restore is NOT one atomic operation;
   the original is preserved as <target>.pre-restore-<id>* for manual recovery.
 * Crash/power-loss behaviour was only simulated (fault injection, os._exit), never
   tested with a real power cut or filesystem fault.
"""
import os, sqlite3, uuid

from .core import check_connection

_fault = None   # test seam: callable(stage) may raise to simulate failure at a stage
REQUIRED = {"tasks", "events"}


class RestoreError(Exception): pass


def _f(stage):
    if _fault: _fault(stage)


def _fsync_dir(path):
    try:
        fd = os.open(os.path.dirname(os.path.abspath(path)) or ".", os.O_RDONLY)
        try: os.fsync(fd)
        finally: os.close(fd)
    except OSError:
        pass


def _fsync_file(path):
    fd = os.open(path, os.O_RDONLY)
    try: os.fsync(fd)
    finally: os.close(fd)


def _rm(p):
    try: os.remove(p)
    except FileNotFoundError: pass


def verify(path):
    """Integrity check + invariant replay on a consistent snapshot. Returns list of problems."""
    path = os.fspath(path)
    if not os.path.isfile(path):
        return ["not a file: %s" % path]
    snap = None
    src = None
    probs = []
    try:
        src = sqlite3.connect("file:%s?mode=ro" % path.replace("?", "%3f").replace("#", "%23"),
                              uri=True, timeout=30)
        snap = sqlite3.connect(":memory:")
        snap.row_factory = sqlite3.Row
        src.backup(snap)               # consistent snapshot, safe against concurrent writers
        r = snap.execute("PRAGMA integrity_check").fetchone()[0]
        if r != "ok":
            return ["integrity_check: " + r]
        names = {x[0] for x in snap.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if not REQUIRED <= names:
            return ["missing tables: %s" % sorted(REQUIRED - names)]
        probs += check_connection(snap)
    except sqlite3.Error as e:
        probs.append("sqlite error: %s" % e)
    finally:
        for c in (snap, src):
            if c is not None:
                try: c.close()
                except Exception: pass
    return probs


def _snapshot_to(src_path, dest_path, ro=True):
    """SQLite-consistent copy src -> dest file (dest must not exist). Result is a
    single self-contained file (journal_mode=DELETE, no sidecars)."""
    uri = "file:%s?mode=ro" % src_path.replace("?", "%3f").replace("#", "%23") if ro else src_path
    s = sqlite3.connect(uri, uri=ro, timeout=30)
    d = sqlite3.connect(dest_path)
    try:
        s.backup(d)
        d.execute("PRAGMA journal_mode=DELETE")
    finally:
        d.close(); s.close()
    for sfx in ("-wal", "-shm", "-journal"):
        _rm(dest_path + sfx)
    _fsync_file(dest_path)


def _publish_no_overwrite(tmp, dest):
    try:
        os.link(tmp, dest)           # atomic; fails with FileExistsError if dest exists
    except FileExistsError:
        raise
    except OSError:                  # filesystem without hard links
        if os.path.exists(dest): raise FileExistsError(dest)
        os.rename(tmp, dest); return
    os.remove(tmp)


def backup(src_path, dest_path):
    """Online-consistent backup via the sqlite backup API; verified before publishing.
    Never overwrites dest_path. Safe to run against a live DB and concurrently."""
    src_path, dest_path = os.fspath(src_path), os.fspath(dest_path)
    if not os.path.isfile(src_path): raise FileNotFoundError(src_path)
    if os.path.exists(dest_path): raise FileExistsError(dest_path)
    if os.path.exists(src_path) and os.path.exists(dest_path) and os.path.samefile(src_path, dest_path):
        raise ValueError("source and destination are the same file")
    tmp = "%s.tmp-%s" % (dest_path, uuid.uuid4().hex)
    try:
        _snapshot_to(src_path, tmp, ro=False)
        p = verify(tmp)
        if p: raise RuntimeError("backup failed verification: %s" % p)
        _publish_no_overwrite(tmp, dest_path)
        _fsync_dir(dest_path)
    finally:
        for sfx in ("", "-wal", "-shm", "-journal"):
            _rm(tmp + sfx)           # only OUR unique tmp name
    return dest_path


def _probe_quiescent(target):
    """Best effort: take the write lock, fold any WAL into the main file.
    Raises RestoreError if the target is in use or unreadable."""
    c = sqlite3.connect(target, isolation_level=None, timeout=0.5)
    try:
        try:
            c.execute("BEGIN EXCLUSIVE")
            c.execute("ROLLBACK")
            r = c.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
            if r and r[0] != 0:
                raise RestoreError("target has active readers/writers (checkpoint busy): not quiescent")
        except sqlite3.OperationalError as e:
            raise RestoreError("target is not quiescent or not usable: %s" % e)
        except sqlite3.DatabaseError as e:
            return "unreadable: %s" % e     # corrupt target: restore may proceed (it is the point)
    finally:
        try: c.close()
        except Exception: pass
    return None


def restore(backup_path, target_path, keep_previous=True):
    """Staged restore. Order: verify backup -> (preserve unrecovered journal evidence,
    quiesce probe) -> stage snapshot in the target's directory under a unique name ->
    verify staging -> preserve original (main + sidecars) under unique pre-restore
    names -> clear sidecars -> os.replace(staging, target) -> verify target.
    Post-replace failure: if a target existed, the original is rolled back; if none
    existed, the unverified new file is QUARANTINED as <target>.failed-restore-<id>
    (never left at the target path). Returns target_path. Raises RestoreError on any
    failure.

    SQLite sidecars (the target must be quiescent; see module doc):
     * -wal / -shm: the probe checkpoints the WAL into the main file; leftovers are
       removed before the swap so they can never be applied to the new file.
     * -journal (rollback journal): a HOT journal is the only record needed to undo a
       crashed transaction in the main file, and it must be replayed by SQLite itself
       against the file it belongs to. Copying/deleting it by hand is wrong, and
       leaving it beside a replaced main file would make SQLite roll the OLD pages
       into the NEW database. So: (1) the target + journal (+wal) are first copied to
       <target>.pre-restore-<id>.unrecovered* (opening that copy lets SQLite replay
       the journal); (2) the probe's exclusive lock makes SQLite recover the target
       in place (a valid journal is replayed, an invalid one ignored); (3) any journal
       still present afterwards is stale, already preserved, and removed; a journal
       that appears only after the probe means someone is using the DB -> refuse.
       A -journal/-wal/-shm beside a MISSING target is an orphan: it is moved aside to
       <target>.orphan-<id>* (not deleted) so it cannot hit the new file, and moved
       back if the restore fails."""
    import shutil
    backup_path, target_path = os.fspath(backup_path), os.fspath(target_path)
    if os.path.exists(target_path) and os.path.exists(backup_path) and os.path.samefile(backup_path, target_path):
        raise RestoreError("backup and target are the same file")
    p = verify(backup_path)
    if p: raise RuntimeError("refusing to restore bad backup: %s" % p)
    _f("after_verify_backup")
    uid = uuid.uuid4().hex
    staging = "%s.restoring-%s" % (target_path, uid)
    pre = "%s.pre-restore-%s" % (target_path, uid)
    unrec = pre + ".unrecovered"
    orphan = "%s.orphan-%s" % (target_path, uid)
    quarantine = "%s.failed-restore-%s" % (target_path, uid)
    preserved = []        # sidecar suffixes copied to pre
    unrec_done = []       # suffixes copied to unrec
    orphaned = []         # suffixes moved to orphan
    replaced = False
    existed = os.path.exists(target_path)
    had_journal = False
    try:
        if existed:
            had_journal = os.path.exists(target_path + "-journal")
            if had_journal:
                for sfx in ("", "-journal", "-wal"):
                    if os.path.exists(target_path + sfx):
                        shutil.copy2(target_path + sfx, unrec + sfx); unrec_done.append(sfx)
                for sfx in unrec_done: _fsync_file(unrec + sfx)
            try:
                _probe_quiescent(target_path)
            except BaseException:
                for sfx in unrec_done: _rm(unrec + sfx)    # target untouched/unchanged: copies redundant
                unrec_done = []
                raise
        _f("after_probe")
        if existed and not had_journal and os.path.exists(target_path + "-journal"):
            raise RestoreError("a -journal appeared during restore: target is in use, not quiescent")
        _snapshot_to(backup_path, staging, ro=True)
        _f("after_stage")
        sp = verify(staging)
        if sp: raise RestoreError("staging copy failed verification: %s" % sp)
        _f("after_verify_staging")
        if existed:
            for sfx in ("", "-wal", "-shm"):
                if os.path.exists(target_path + sfx):
                    shutil.copy2(target_path + sfx, pre + sfx)   # copy: original stays untouched
                    preserved.append(sfx)
            for sfx in preserved: _fsync_file(pre + sfx)
        _f("after_preserve")
        if existed:
            for sfx in ("-wal", "-shm", "-journal"):   # stale sidecars must never be applied to the new file
                if os.path.exists(target_path + sfx):
                    os.remove(target_path + sfx)
        else:
            for sfx in ("-journal", "-wal", "-shm"):   # orphans: move aside, never delete
                if os.path.exists(target_path + sfx):
                    os.replace(target_path + sfx, orphan + sfx); orphaned.append(sfx)
        _f("before_replace")
        os.replace(staging, target_path)
        replaced = True
        _fsync_dir(target_path)
        _f("after_replace")
        tp = verify(target_path)
        if tp: raise RestoreError("restored target failed verification: %s" % tp)
        _f("after_post_verify")
    except BaseException as e:
        if replaced and existed and "" in preserved:
            try:   # roll the original back
                rb = "%s.rollback-%s" % (target_path, uid)
                shutil.copy2(pre, rb); os.replace(rb, target_path)
                for sfx in ("-wal", "-shm"):
                    if sfx in preserved: shutil.copy2(pre + sfx, target_path + sfx)
            except Exception as e2:
                raise RestoreError("restore failed (%r) AND rollback failed (%r); original kept at %s"
                                   % (e, e2, pre)) from e
        elif replaced and not existed:
            # No original to roll back to: never leave an unverified DB at the target path.
            try:
                os.replace(target_path, quarantine)
                for sfx in ("-wal", "-shm", "-journal"):
                    if os.path.exists(target_path + sfx): os.replace(target_path + sfx, quarantine + sfx)
            except Exception as e2:
                try: _rm(target_path)
                except Exception: pass
                if os.path.exists(target_path):
                    raise RestoreError("restore failed (%r) AND the unverified file could not be removed "
                                       "from %s (%r): do not use it" % (e, target_path, e2)) from e
        if not existed and not os.path.exists(target_path):
            for sfx in orphaned:              # put orphans back exactly where they were
                try: os.replace(orphan + sfx, target_path + sfx)
                except OSError: pass
        _rm(staging)
        if not preserved or not replaced:
            for sfx in preserved: _rm(pre + sfx)   # nothing replaced: our own copies are redundant
        if isinstance(e, RestoreError): raise
        raise RestoreError("restore failed, original target preserved: %r" % (e,)) from e
    if not keep_previous:
        for sfx in preserved: _rm(pre + sfx)
        for sfx in unrec_done: _rm(unrec + sfx)
        for sfx in orphaned: _rm(orphan + sfx)
    return target_path
