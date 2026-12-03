"""Execution backends ("runners") and the attempt context they operate on.

A runner knows *how* to execute one attempt; the orchestrator knows *when* and
*whether the result counts*. Two backends ship here:

* ThreadRunner  - runs a Python callable in this process. Fast, used for
                  concurrency tests and trusted in-process workers. A thread
                  cannot be force-killed, so a timed-out thread worker keeps
                  running until it returns; its late result is rejected by the
                  attempt fence (at-least-once semantics, see the P1 report).
* ProcessRunner - runs a separate OS process (own process group) with a JSON
                  spec/result protocol and a heartbeat file. It can be killed,
                  it can crash, it can hang, and it never receives the database
                  path or any orchestrator credential - only the task payload
                  and three file paths in its own scratch directory.

Both are interchangeable: the orchestrator only uses the Runner interface.
"""
import json
import os
import signal
import subprocess
import sys
import threading
import time

from . import models, workerlib, policy

# HOME is deliberately absent: inheriting it handed every worker the operator's
# dotfiles, ~/.ssh, ~/.config/gh and anything else living in the real home. A worker
# that needs a home gets its own workdir instead (see ProcessRunner._worker_env).
DEFAULT_ENV_ALLOW = ("PATH", "LANG", "LC_ALL", "TZ", "TMPDIR", "PYTHONPATH",
                     "PYTHONHASHSEED")

# Bounded artifacts: a chatty or stuck worker must not fill the disk. Logs are
# tail-capped while the worker runs and again at cleanup; result files above the
# cap are rejected as malformed_output (workerlib enforces the same cap before
# writing, so a cooperative worker reports a structured error instead).
DEFAULT_MAX_LOG_BYTES = 1000000
DEFAULT_MAX_RESULT_BYTES = 8000000


class WorkerSecretError(RuntimeError):
    """A configured secret could not be read at dispatch. `kind` is permanent: a missing
    secret file is a configuration fault, not something a retry can fix."""

    kind = "permanent"


class WorkerTask:
    """What an in-process worker function receives."""

    __slots__ = ("task_id", "attempt", "payload", "deadline", "spec", "workdir", "_ctx")

    def __init__(self, ctx):
        self._ctx = ctx
        self.task_id = ctx.task_id
        self.attempt = ctx.attempt
        self.payload = ctx.payload
        self.deadline = ctx.deadline
        self.spec = ctx.spec
        self.workdir = ctx.workdir

    def heartbeat(self, note=None):
        self._ctx.heartbeat(note)

    def progress(self, note=None):
        self._ctx.progress(note)

    def remaining(self):
        if self.deadline is None:
            return None
        return max(0.0, self.deadline - self._ctx.clock())


class AttemptContext:
    """Everything about one in-flight attempt. Owned by the orchestrator."""

    __slots__ = ("task_id", "assignment_id", "worker_id", "attempt", "attempt_id", "fence",
                 "spec", "payload", "workdir", "started_at", "deadline", "clock",
                 "last_heartbeat_at", "last_progress_at", "progress_notes", "outcome",
                 "finished_at", "killed", "pid", "proc", "thread", "runner", "on_finish",
                 "stdout_path", "stderr_path", "spec_path", "result_path", "heartbeat_path",
                 "detached")

    def __init__(self, *, task_id, assignment_id, worker_id, attempt, attempt_id, fence, spec,
                 payload, workdir, started_at, deadline=None, clock=time.time, on_finish=None):
        self.task_id = task_id
        self.assignment_id = assignment_id
        self.worker_id = worker_id
        self.attempt = attempt
        self.attempt_id = attempt_id
        self.fence = fence
        self.spec = spec
        self.payload = payload
        self.workdir = workdir
        self.started_at = started_at
        self.deadline = deadline
        self.clock = clock
        self.last_heartbeat_at = started_at
        self.last_progress_at = started_at
        self.progress_notes = []
        self.outcome = None
        self.finished_at = None
        self.killed = False
        self.pid = None
        self.proc = None
        self.thread = None
        self.runner = None
        self.on_finish = on_finish
        self.detached = False
        self.stdout_path = os.path.join(workdir, "stdout.log") if workdir else None
        self.stderr_path = os.path.join(workdir, "stderr.log") if workdir else None
        self.spec_path = os.path.join(workdir, "spec.json") if workdir else None
        self.result_path = os.path.join(workdir, "result.json") if workdir else None
        self.heartbeat_path = os.path.join(workdir, "heartbeat") if workdir else None

    # -- worker-facing progress ---------------------------------------
    def heartbeat(self, note=None):
        now = self.clock()
        self.last_heartbeat_at = now
        if note is not None:
            self.progress(note)

    def progress(self, note=None):
        now = self.clock()
        self.last_heartbeat_at = now
        self.last_progress_at = now
        if note is not None:
            self.progress_notes.append((now, str(note)[:200]))
            del self.progress_notes[:-20]

    def set_outcome(self, outcome):
        if self.outcome is None:
            self.outcome = outcome
            self.finished_at = self.clock()
        if self.on_finish:
            self.on_finish(self)

    @property
    def finished(self):
        return self.outcome is not None

    def task(self):
        return WorkerTask(self)


class Runner:
    """Execution backend interface."""

    name = "base"

    def start(self, ctx):
        raise NotImplementedError

    def poll(self, ctx):
        """Return None while running, or a RunOutcome once finished."""
        raise NotImplementedError

    def kill(self, ctx):
        raise NotImplementedError

    def is_alive(self, ctx):
        return False

    def cleanup(self, ctx):
        pass

    def detach(self, ctx):
        """Stop supervising the attempt WITHOUT touching it.

        The attempt keeps running and keeps every file it needs. After detach
        this runner must never kill the attempt or delete its artifacts, and
        cleanup(ctx) becomes a no-op. Backends that cannot outlive the
        orchestrator (threads) keep the default: nothing to release.
        """
        ctx.detached = True


class ThreadRunner(Runner):
    name = "thread"

    def __init__(self, fn):
        if not callable(fn):
            raise TypeError("ThreadRunner needs a callable")
        self.fn = fn

    def start(self, ctx):
        ctx.runner = self
        t = threading.Thread(target=self._run, args=(ctx,), daemon=True,
                             name="worker-%s-%s" % (ctx.worker_id, ctx.task_id))
        ctx.thread = t
        t.start()

    def _run(self, ctx):
        try:
            out = self.fn(ctx.task())
        except BaseException as e:  # noqa: BLE001 - a worker crash is data, not a bug here
            kind = getattr(e, "kind", None) or policy.classify_exception(e)
            ctx.set_outcome(models.RunOutcome("failed", error=repr(e), kind=kind,
                                              evidence={"exception": type(e).__name__}))
            return
        if isinstance(out, models.RunOutcome):
            ctx.set_outcome(out)
        else:
            ctx.set_outcome(models.RunOutcome("succeeded", result=out))

    def poll(self, ctx):
        return ctx.outcome

    def kill(self, ctx):
        # Python threads cannot be interrupted. Mark it; the fence protects the task.
        ctx.killed = True

    def is_alive(self, ctx):
        return ctx.outcome is None and ctx.thread is not None and ctx.thread.is_alive()


class ProcessRunner(Runner):
    """Runs `command + [spec_path]` in a new process group."""

    name = "process"

    def __init__(self, command, *, env_allow=None, keep_artifacts=False, heartbeat_grace=0.0,
                 max_log_bytes=DEFAULT_MAX_LOG_BYTES, max_result_bytes=DEFAULT_MAX_RESULT_BYTES,
                 auth_key=None, secrets=None, on_secret=None):
        if isinstance(command, str) or not command:
            raise TypeError("command must be a non-empty list")
        self.command = [str(c) for c in command]
        self.env_allow = tuple(DEFAULT_ENV_ALLOW if env_allow is None else env_allow)
        self.keep_artifacts = keep_artifacts
        self.heartbeat_grace = float(heartbeat_grace)
        self.max_log_bytes = int(max_log_bytes)
        self.max_result_bytes = int(max_result_bytes)
        self.auth_key = auth_key.encode() if isinstance(auth_key, str) else auth_key
        # name -> path of a file holding the value. Read at dispatch, handed to the child
        # in its environment only: never in the spec, never in a log, never in a payload.
        self.secrets = dict(secrets or {})
        self.on_secret = on_secret
        self._files = {}

    def _env(self):
        env = {k: os.environ[k] for k in self.env_allow if k in os.environ}
        env["PYTHONUNBUFFERED"] = "1"
        return env

    def _read_secret(self, name, path):
        """The value of one secret, from its file, at dispatch time.

        A secret is read when it is needed rather than when the service started, so a
        rotated value is picked up by the next task without a restart, and the value
        exists only in this process and in the child's environment."""
        try:
            with open(path, "r") as f:
                value = f.read().strip()
        except OSError as e:
            raise WorkerSecretError("secret %r could not be read from %s: %s" % (name, path, e))
        if not value:
            raise WorkerSecretError("secret %r is empty in %s" % (name, path))
        if self.on_secret:
            self.on_secret(value)
        return value

    def _worker_env(self, ctx):
        """The environment one worker gets: allowlisted, with HOME pointed at the
        worker's own workdir so tools that need a home have a writable one that
        holds nothing of the operator's."""
        env = self._env()
        for name, path in sorted(self.secrets.items()):
            env[name] = self._read_secret(name, path)
        if self.auth_key:
            # The worker verifies the spec and signs its result with this; it is handed
            # over in the environment, never in the spec the payload could influence.
            env["ORCH_WORKER_KEY"] = self.auth_key.decode()
        if ctx.workdir:
            env.setdefault("HOME", ctx.workdir)
        return env

    def start(self, ctx):
        os.makedirs(ctx.workdir, exist_ok=True)
        spec = {
            "task_id": ctx.task_id,
            "attempt": ctx.attempt,
            "worker_id": ctx.worker_id,
            "payload": ctx.payload,
            "deadline": ctx.deadline,
            "dir": ctx.workdir,
            "spec_file": ctx.spec_path,
            "result_file": ctx.result_path,
            "heartbeat_file": ctx.heartbeat_path,
            "heartbeat_interval": 0.2,
            "max_result_bytes": self.max_result_bytes,
            "priority": ctx.spec.priority,
        }
        if self.auth_key:
            spec = workerlib.sign(spec, self.auth_key)
        with open(ctx.spec_path, "w") as f:
            json.dump(spec, f, sort_keys=True, default=str)
        out = open(ctx.stdout_path, "wb")
        err = open(ctx.stderr_path, "wb")
        self._files[ctx.assignment_id] = (out, err)
        ctx.runner = self
        ctx.proc = subprocess.Popen(
            self.command + [ctx.spec_path], cwd=ctx.workdir, env=self._worker_env(ctx),
            stdin=subprocess.DEVNULL, stdout=out, stderr=err, start_new_session=True)
        ctx.pid = ctx.proc.pid

    def _cap_log(self, path):
        """Keep a log file under max_log_bytes by keeping its tail.

        The child holds its own fd to the old inode and keeps writing there; the
        path is replaced with the tail plus a marker, so readers always see a
        bounded file and the orphaned inode is freed when the worker exits.
        """
        if not path or self.max_log_bytes <= 0:
            return
        try:
            size = os.path.getsize(path)
        except OSError:
            return
        if size <= self.max_log_bytes:
            return
        keep = max(1024, self.max_log_bytes // 2)
        try:
            with open(path, "rb") as f:
                f.seek(-keep, os.SEEK_END)
                tail = f.read()
            tmp = "%s.cap-%d" % (path, os.getpid())
            with open(tmp, "wb") as f:
                f.write(b"... [log truncated: exceeded %d bytes, kept last %d]\n"
                        % (self.max_log_bytes, len(tail)))
                f.write(tail)
            os.replace(tmp, path)
        except OSError:
            pass

    def _cap_logs(self, ctx):
        self._cap_log(ctx.stdout_path)
        self._cap_log(ctx.stderr_path)

    def _read_result(self, ctx, rc):
        ev = {"exit_code": rc, "command": self.command}
        try:
            with open(ctx.stderr_path, "rb") as f:
                f.seek(0, os.SEEK_END)
                size = f.tell()
                f.seek(max(0, size - 4000))
                ev["stderr_tail"] = f.read().decode("utf-8", "replace")
        except OSError:
            pass
        if not os.path.exists(ctx.result_path):
            return models.RunOutcome("failed", error="worker exited %r without a result file" % rc,
                                     kind="worker_crash", evidence=ev, exit_code=rc)
        try:
            rsize = os.path.getsize(ctx.result_path)
        except OSError:
            rsize = 0
        if self.max_result_bytes > 0 and rsize > self.max_result_bytes:
            ev["result_bytes"] = rsize
            return models.RunOutcome(
                "failed",
                error="result file of %d bytes exceeds limit %d" % (rsize, self.max_result_bytes),
                kind="malformed_output", evidence=ev, exit_code=rc)
        try:
            with open(ctx.result_path) as f:
                payload = json.load(f)
        except (OSError, ValueError) as e:
            return models.RunOutcome("failed", error="malformed result file: %r" % (e,),
                                     kind="malformed_output", evidence=ev, exit_code=rc)
        if self.auth_key and not workerlib.verify(payload, self.auth_key):
            return models.RunOutcome("failed", error="result mac mismatch",
                                     kind="permanent", evidence=ev, exit_code=rc)
        if not isinstance(payload, dict) or "ok" not in payload:
            return models.RunOutcome("failed", error="result file has no 'ok' field",
                                     kind="malformed_output", evidence=ev, exit_code=rc)
        if payload.get("ok") is True:
            if rc != 0:
                # A non-zero exit means the worker did not finish cleanly. Its claim of
                # success is not trusted.
                return models.RunOutcome("failed",
                                         error="worker claimed success but exited %r" % rc,
                                         kind="worker_crash", evidence=ev, exit_code=rc)
            return models.RunOutcome("succeeded", result=payload.get("result"),
                                     evidence=ev, exit_code=rc)
        return models.RunOutcome("failed", error=str(payload.get("error") or "worker reported failure"),
                                 kind=models.normalize_kind(payload.get("kind")),
                                 evidence=ev, exit_code=rc)

    def poll(self, ctx):
        if ctx.proc is None:
            return models.RunOutcome("failed", error="process was never started", kind="dispatch_error")
        rc = ctx.proc.poll()
        if rc is None:
            # heartbeat file: mtime is a real-clock signal, so process workers need a
            # real clock (the default). Fake-clock tests use ScriptedRunner/ThreadRunner.
            try:
                st = os.stat(ctx.heartbeat_path)
                if st.st_mtime > ctx.last_heartbeat_at:
                    ctx.last_heartbeat_at = st.st_mtime
            except OSError:
                pass
            self._cap_logs(ctx)
            return None
        self._cap_logs(ctx)
        try:
            ctx.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            pass
        return self._read_result(ctx, rc)

    def kill(self, ctx):
        ctx.killed = True
        p = ctx.proc
        if p is None:
            return
        try:
            os.killpg(os.getpgid(p.pid), signal.SIGKILL)
        except (ProcessLookupError, PermissionError, OSError):
            try:
                p.kill()
            except OSError:
                pass
        try:
            p.wait(timeout=5)
        except subprocess.TimeoutExpired:
            pass

    def is_alive(self, ctx):
        return ctx.proc is not None and ctx.proc.poll() is None

    def detach(self, ctx):
        """Release only the parent's own duplicate log descriptors.

        The child owns independent descriptors for stdout/stderr, so closing ours
        cannot affect it. The workdir (spec, heartbeat, result, logs) and the
        process itself are left strictly alone; the Popen handle is dropped from
        our bookkeeping only.
        """
        ctx.detached = True
        for f in self._files.pop(ctx.assignment_id, ()):
            try:
                f.close()
            except OSError:
                pass

    def cleanup(self, ctx):
        if ctx.detached:
            return  # a detached worker owns its workdir: never delete under it
        for f in self._files.pop(ctx.assignment_id, ()):
            try:
                f.close()
            except OSError:
                pass
        if not self.keep_artifacts and ctx.workdir and os.path.isdir(ctx.workdir):
            try:
                for name in os.listdir(ctx.workdir):
                    if name in ("stdout.log", "stderr.log"):
                        continue  # keep small logs for post-mortem; capped by _cap_logs
                    os.remove(os.path.join(ctx.workdir, name))
            except OSError:
                pass


class ScriptedRunner(Runner):
    """Deterministic runner for tests: the test decides when and how the attempt ends."""

    name = "scripted"

    def __init__(self):
        self.started = []
        self.killed = []

    def start(self, ctx):
        ctx.runner = self
        self.started.append(ctx)

    def poll(self, ctx):
        return ctx.outcome

    def finish(self, ctx, result):
        ctx.set_outcome(models.RunOutcome("succeeded", result=result))

    def fail(self, ctx, error="boom", kind="retryable"):
        ctx.set_outcome(models.RunOutcome("failed", error=error, kind=kind))

    def kill(self, ctx):
        self.killed.append(ctx)
        ctx.killed = True

    def is_alive(self, ctx):
        return ctx.outcome is None
