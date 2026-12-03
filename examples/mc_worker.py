"""A process worker that hands one step to Mission Control's agent fleet.

Mission Control owns the fleet: ``agents.conf`` lists the CLI agents and their daily
quotas, and ``router.sh`` picks one for a task type, refuses when the type has no agent
left for the day, and passes the agent's own exit code back. This program is the
orchestrator's side of that: one step in, one router call out, and the router's choice
kept in the result so the audit trail names the agent that actually did the work.

Two failures the router reports are not ordinary crashes and must not be retried like
one:

    "no agent left for <type> (daily quotas used)"  -> kind "quota" (a quota floor
                                                        applies, see policy.py)
    usage error (exit 2)                            -> kind "permanent"

Usage (ProcessRunner appends the spec path, so it comes last):

    python3 examples/mc_worker.py --router /path/mission-control/router.sh --type quick <spec.json>

Service config:

    "extra_workers": [{
        "id": "mc-quick", "capabilities": ["cli"],
        "command": ["python3", "examples/mc_worker.py",
                    "--router", "/opt/mission-control/router.sh", "--type", "quick"],
        "env_allow": ["PATH", "HOME", "TMPDIR", "GEMINI_API_KEY"]
    }]
"""
import os
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
sys.path.insert(0, HERE)
from orchestrator.workerlib import HeartbeatThread, main  # noqa: E402
from cli_worker import task_text  # noqa: E402

DEFAULT_TIMEOUT = 900.0
TASK_TYPES = ("quick", "code", "long", "review", "docs", "research")
_NO_AGENT = "no agent left"


class RouterRefused(Exception):
    """The router declined the task. `kind` decides how the orchestrator treats it."""

    def __init__(self, message, kind):
        super().__init__(message)
        self.kind = kind


def parse_args(argv):
    """['mc_worker.py', '--router', PATH, '--type', quick, spec.json] -> (router, type, spec)."""
    router, task_type, rest = None, "quick", []
    i = 1
    while i < len(argv):
        a = argv[i]
        if a == "--router":
            i += 1
            router = argv[i] if i < len(argv) else None
        elif a == "--type":
            i += 1
            task_type = argv[i] if i < len(argv) else ""
        else:
            rest.append(a)
        i += 1
    if not router:
        raise SystemExit("usage: mc_worker.py --router PATH [--type TYPE] <spec.json>")
    if task_type not in TASK_TYPES:
        raise SystemExit("mc_worker.py: --type must be one of %s" % ", ".join(TASK_TYPES))
    if not rest:
        raise SystemExit("mc_worker.py: no spec path")
    return router, task_type, rest[-1]


def routing_line(stdout):
    """The router prints `route <type> -> <agent> (quota u/c)`; return {'agent','type'} or None."""
    for line in (stdout or "").splitlines():
        line = line.strip()
        if not line.startswith("route "):
            continue
        head, _, tail = line[len("route "):].partition(" -> ")
        agent = tail.split(" ", 1)[0].strip() if tail else ""
        if head.strip() and agent:
            return {"type": head.strip(), "agent": agent}
    return None


def skipped_agents(stdout):
    """Agents the router passed over because their daily quota was used up."""
    out = []
    for line in (stdout or "").splitlines():
        line = line.strip()
        if line.startswith("skip "):
            name = line[len("skip "):].split(" ", 1)[0].strip()
            if name and name not in out:
                out.append(name)
    return out


def answer_text(stdout):
    """What the agent said: the router's own bookkeeping lines are not part of it."""
    keep = []
    for line in (stdout or "").splitlines():
        s = line.strip()
        if s.startswith("route ") or s.startswith("skip ") or s.startswith("+ "):
            continue
        keep.append(line)
    return "\n".join(keep).strip()


def work(payload, spec, router, task_type):
    prompt = task_text(payload)
    if not prompt.strip():
        raise ValueError("payload has no prompt")
    if not os.path.exists(router):
        raise RouterRefused("Mission Control router not found at %s" % router, "worker_unavailable")
    timeout = float((payload or {}).get("cli_timeout") or DEFAULT_TIMEOUT)
    d = tempfile.mkdtemp(prefix="mcworker-")
    beat = HeartbeatThread(spec, interval=max(0.5, min(30.0, timeout / 10.0)))
    beat.start()
    try:
        p = subprocess.run(["bash", router, task_type, prompt], cwd=d, capture_output=True,
                           text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        raise RouterRefused("router timed out after %.0fs" % timeout, "timeout")
    finally:
        beat.stop()
    out, err = p.stdout or "", (p.stderr or "").strip()
    if p.returncode == 2:
        raise RouterRefused("router usage error: %s" % (err or out)[:400], "permanent")
    if p.returncode != 0 and _NO_AGENT in out:
        raise RouterRefused("Mission Control has no agent left for %r: %s"
                            % (task_type, out.strip()[:300]), "quota")
    if p.returncode != 0:
        raise RouterRefused("router exit %s: %s" % (p.returncode, (err or out)[:400]), "retryable")
    route = routing_line(out) or {}
    return {"answer": answer_text(out)[-4000:], "agent": route.get("agent"),
            "type": route.get("type") or task_type, "skipped": skipped_agents(out),
            "dir": d, "exit": p.returncode, "stderr": err[-800:]}


if __name__ == "__main__":
    _router, _type, _spec = parse_args(sys.argv)
    raise SystemExit(main(lambda payload, spec: work(payload, spec, _router, _type),
                          argv=[sys.argv[0], _spec],
                          auth_key=os.environ.get("ORCH_WORKER_KEY") or None))
