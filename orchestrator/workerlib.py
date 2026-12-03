"""Helper for out-of-process workers (the ProcessRunner protocol).

A worker program is any executable that:
  * receives the path of a JSON spec file as argv[1],
  * may write/touch spec["heartbeat_file"] to prove it is alive,
  * writes spec["result_file"] with {"ok": true, "result": ...} or
    {"ok": false, "error": "...", "kind": "retryable|permanent|..."} before exit,
  * exits 0 on success. A non-zero exit is treated as a crash even if the file
    claims success.

Usage:

    from orchestrator.workerlib import main

    def work(payload, spec):
        return {"sum": sum(payload["items"])}

    if __name__ == "__main__":
        raise SystemExit(main(work))

The spec contains no database path, no credentials and no orchestrator state -
only the payload, the attempt identity and three paths inside the attempt's own
scratch directory.
"""
import hashlib
import hmac
import json
import os
import sys
import threading
import time

# Default bound on a result payload; a spec may carry max_result_bytes to override
# it. The runner enforces its own cap on the read side as well, so an oversize
# result is always rejected as malformed_output, never stored.
MAX_RESULT_BYTES = 8000000


def mac(doc, key):
    """HMAC-SHA256 over a JSON document, excluding its own "mac" field."""
    if isinstance(key, str):
        key = key.encode()
    body = {k: v for k, v in doc.items() if k != "mac"}
    blob = json.dumps(body, sort_keys=True, default=str, separators=(",", ":")).encode()
    return hmac.new(key, blob, hashlib.sha256).hexdigest()


def sign(doc, key):
    """Return the document with its mac set."""
    out = dict(doc)
    out.pop("mac", None)
    out["mac"] = mac(out, key)
    return out


def verify(doc, key):
    """True only when the document carries a mac that matches its content."""
    if not isinstance(doc, dict) or not isinstance(doc.get("mac"), str):
        return False
    return hmac.compare_digest(doc["mac"], mac(doc, key))


def load_spec(argv=None):
    argv = sys.argv if argv is None else argv
    if len(argv) < 2:
        raise SystemExit("usage: worker <spec.json>")
    with open(argv[1]) as f:
        return json.load(f)


def _atomic_write(path, obj):
    tmp = "%s.tmp-%d" % (path, os.getpid())
    with open(tmp, "w") as f:
        json.dump(obj, f, sort_keys=True, default=str)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def write_result(spec, result, auth_key=None):
    doc = {"ok": True, "result": result}
    if auth_key:
        doc = sign(doc, auth_key)
    _atomic_write(spec["result_file"], doc)


def write_error(spec, error, kind="retryable"):
    _atomic_write(spec["result_file"], {"ok": False, "error": str(error), "kind": kind})


def heartbeat(spec):
    """Prove liveness. The reader only uses the file's mtime, so the file holds a
    single line: overwrite instead of appending, or the file would grow by one
    line per interval for the whole lifetime of a long worker."""
    path = spec.get("heartbeat_file")
    if not path:
        return
    with open(path, "w") as f:
        f.write("%.6f\n" % time.time())


class HeartbeatThread:
    """Writes a heartbeat line every `interval` seconds until stopped."""

    def __init__(self, spec, interval=None):
        self.spec = spec
        self.interval = float(interval or spec.get("heartbeat_interval") or 0.5)
        self._stop = threading.Event()
        self._t = None

    def start(self):
        def loop():
            while not self._stop.wait(self.interval):
                try:
                    heartbeat(self.spec)
                except OSError:
                    return
        self._t = threading.Thread(target=loop, daemon=True)
        self._t.start()
        try:
            heartbeat(self.spec)
        except OSError:
            pass
        return self

    def stop(self):
        self._stop.set()

    def __enter__(self):
        return self.start()

    def __exit__(self, *a):
        self.stop()


def _classify(exc):
    """Default failure kind for an exception. Kept in sync with
    orchestrator.policy.classify_exception so a worker raises the same kind
    whether it runs in-process (ThreadRunner) or as a process (ProcessRunner).
    An exception may override this with its own `kind` attribute."""
    if isinstance(exc, TimeoutError):
        return "timeout"
    if isinstance(exc, (MemoryError, KeyboardInterrupt, SystemExit)):
        return "internal_error"
    if isinstance(exc, OSError):
        return "worker_crash"
    return "retryable"


def main(fn, argv=None, auth_key=None):
    """Run fn(payload, spec) and translate its outcome into the result protocol.

    The original failure kind always reaches the result file: an explicit
    `kind` attribute on the exception wins, otherwise the same classification
    the in-process runner uses is applied. A result that cannot be serialised
    (or exceeds the attempt's max_result_bytes) is reported as malformed_output
    instead of dying with a traceback that the runner would read as a crash.
    """
    spec = load_spec(argv)
    if auth_key and not verify(spec, auth_key):
        # The spec names the paths this program writes to. An unsigned or altered spec
        # is not something to act on: refuse before running anything.
        write_error(spec, "spec mac mismatch", kind="permanent")
        return 1
    hb = HeartbeatThread(spec).start()
    try:
        result = fn(spec.get("payload"), spec)
    except BaseException as e:  # noqa: BLE001 - report, do not crash silently
        kind = getattr(e, "kind", None) or _classify(e)
        write_error(spec, repr(e), kind)
        return 1
    finally:
        hb.stop()
    try:
        # strict: the result must be storable as-is; no default=str coercion,
        # which would silently turn objects into their repr strings
        blob = json.dumps(result, sort_keys=True, allow_nan=False)
    except (TypeError, ValueError) as e:
        write_error(spec, "result is not JSON-serialisable: %r" % (e,), kind="malformed_output")
        return 1
    limit = spec.get("max_result_bytes")
    try:
        limit = MAX_RESULT_BYTES if limit is None else int(limit)
    except (TypeError, ValueError):
        limit = MAX_RESULT_BYTES
    if limit > 0 and len(blob) > limit:
        write_error(spec, "result of %d bytes exceeds limit %d" % (len(blob), limit),
                    kind="malformed_output")
        return 1
    write_result(spec, result, auth_key=auth_key)
    return 0
