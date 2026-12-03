"""Local operator CLI for the P2 orchestrator.

    python3 -m orchestrator.cli --db /path/state.db submit --payload '{"items":[1,2,3]}' \
        --requires math --priority 5 --acceptance '{"verifier":"schema","required":["sum"],"types":{"sum":"number"}}'
    python3 -m orchestrator.cli --db /path/state.db status --json
    python3 -m orchestrator.cli --db /path/state.db explain --task t_xxx
    python3 -m orchestrator.cli --db /path/state.db run --workers workers.json --until-idle
    python3 -m orchestrator.cli --db /path/state.db cancel --task t_xxx

A workers file is JSON: {"workers":[{"id":"w1","capabilities":["math"],
"max_concurrency":1,"command":["python3","/abs/worker.py"]}]}
Everything is local: no network, no accounts, no deployment.
"""
import argparse
import json
import os
import sys
import time

from .orchestrator import Orchestrator, OwnershipError
from .policy import RetryPolicy
from .verification import VerificationEngine
from .workers import ProcessRunner


def _load_json_arg(text, what):
    try:
        return json.loads(text)
    except ValueError as e:
        raise SystemExit("%s must be JSON: %s" % (what, e))


def cmd_submit(args):
    orch = Orchestrator(args.db, lease_seconds=args.lease_seconds)
    try:
        payload = _load_json_arg(args.payload, "--payload")
        acceptance = _load_json_arg(args.acceptance, "--acceptance") if args.acceptance else None
        deadline = time.time() + args.deadline_in if args.deadline_in else None
        res = orch.submit(payload, priority=args.priority,
                          requires=args.requires or (), depends_on=args.depends_on or (),
                          acceptance=acceptance, deadline=deadline,
                          attempt_timeout=args.attempt_timeout, max_attempts=args.max_attempts,
                          idem_key=args.idem_key, on_verification_failure=args.on_verification_failure)
        print(json.dumps({"task_id": res.task_id, "created": res.created}))
        return 0
    finally:
        orch.close(graceful=False)


def cmd_status(args):
    # Status is read-only: it must not reconcile, recover leases or change
    # worker state. It opens the database without recovery and reports what it
    # finds, including work another orchestrator may be running right now.
    orch = Orchestrator(args.db, lease_seconds=args.lease_seconds)
    try:
        orch.start(recover=False)
        if args.task:
            print(json.dumps(orch.explain(args.task), indent=2, sort_keys=True, default=str))
        elif args.json:
            print(json.dumps(orch.status(), indent=2, sort_keys=True, default=str))
        else:
            print(orch.report())
        return 0
    finally:
        orch.close(graceful=False)


def cmd_cancel(args):
    orch = Orchestrator(args.db, lease_seconds=args.lease_seconds)
    try:
        # No recovery: cancelling is a targeted write to one task. It still needs
        # the ownership lease: while another orchestrator owns this database, the
        # cancel is refused (exit 2) instead of mutating state behind the owner's
        # back. With no live owner this instance acquires the lease and cancels
        # directly.
        orch.start(recover=False)
        try:
            ok = orch.cancel(args.task, reason=args.reason)
        except OwnershipError as e:
            print(json.dumps({"cancelled": False, "task_id": args.task,
                              "error": str(e)}))
            return 2
        print(json.dumps({"cancelled": ok, "task_id": args.task}))
        return 0 if ok else 1
    finally:
        orch.close(graceful=False)


def _load_workers(orch, path):
    with open(path) as f:
        spec = json.load(f)
    entries = spec["workers"] if isinstance(spec, dict) else spec
    n = 0
    for w in entries:
        runner = None
        if w.get("command"):
            runner = ProcessRunner(w["command"], env_allow=w.get("env_allow"))
        orch.register_worker(w["id"], capabilities=w.get("capabilities", ()),
                             max_concurrency=w.get("max_concurrency", 1), runner=runner,
                             metadata=w.get("metadata"))
        n += 1
    return n


def cmd_run(args):
    kwargs = {}
    if args.lease_seconds:
        kwargs["lease_seconds"] = args.lease_seconds
    if args.max_inflight:
        kwargs["max_inflight"] = args.max_inflight
    if args.stall_timeout:
        kwargs["stall_timeout"] = args.stall_timeout
    if args.attempt_timeout:
        kwargs["default_attempt_timeout"] = args.attempt_timeout
    if args.backoff_base is not None:
        kwargs["retry_policy"] = RetryPolicy(base=args.backoff_base, max_delay=args.backoff_max)
    if getattr(args, "allow_spec_command_verifier", False):
        kwargs["allow_spec_command_verifier"] = True
    eng = None
    if args.verifier_command or getattr(args, "verifier_prose_model", None):
        eng = VerificationEngine()
    if args.verifier_command:
        from .verification import CommandVerifier
        eng.register(CommandVerifier(args.verifier_command, timeout=args.verifier_timeout))
    if getattr(args, "verifier_prose_model", None):
        # Opt-in twice: this flag, and a spec whose acceptance names "prose". A run
        # that does neither spends no model quota on verification.
        from .modelclient import GeminiModelClient
        from .verification import ProseVerifier
        eng.register(ProseVerifier(GeminiModelClient(model=args.verifier_prose_model)))
    if eng is not None:
        kwargs["verification"] = eng
    orch = Orchestrator(args.db, **kwargs)
    # Shutdown policy: bounded inspection runs (--once/--max-ticks/--duration)
    # default to "leave" so they never kill in-flight work or burn its attempts
    # just by sampling the loop; long-running modes default to "graceful"
    # (kill + retryable failure, immediately requeued). --shutdown overrides.
    bounded = bool(args.once or args.max_ticks or args.duration)
    if args.shutdown == "auto":
        shutdown = "leave" if bounded else "graceful"
    else:
        shutdown = args.shutdown
    try:
        orch.start()
        if args.workers:
            _load_workers(orch, args.workers)
        ticks = 0
        start = time.time()
        while True:
            orch.tick()
            ticks += 1
            if args.max_ticks and ticks >= args.max_ticks:
                break
            if args.until_idle and (not orch.pending() or not orch.progress_possible()):
                break
            if args.duration and time.time() - start >= args.duration:
                break
            if args.once:
                break
            time.sleep(args.interval)
        print(json.dumps({"ticks": ticks, "shutdown": shutdown,
                          "status": orch.status()["tasks"],
                          "invariants": orch.check_invariants()}, default=str))
        return 0
    finally:
        orch.close(inflight={"graceful": "fail", "kill": "kill", "leave": "leave"}[shutdown])


def main(argv=None):
    p = argparse.ArgumentParser(prog="orchestrator", description="local P2 orchestrator")
    p.add_argument("--db", required=True, help="SQLite state file (shared with TaskCore)")
    p.add_argument("--lease-seconds", type=float, default=30.0)
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("submit", help="enqueue a task")
    s.add_argument("--payload", default="{}")
    s.add_argument("--priority", type=int, default=0)
    s.add_argument("--requires", nargs="*")
    s.add_argument("--depends-on", nargs="*")
    s.add_argument("--acceptance")
    s.add_argument("--max-attempts", type=int, default=3)
    s.add_argument("--attempt-timeout", type=float)
    s.add_argument("--deadline-in", type=float, help="seconds from now")
    s.add_argument("--idem-key")
    s.add_argument("--on-verification-failure", default="retry",
                   choices=["retry", "reassign", "fail"])
    s.set_defaults(func=cmd_submit)

    s = sub.add_parser("status", help="show orchestration status")
    s.add_argument("--json", action="store_true")
    s.add_argument("--task")
    s.set_defaults(func=cmd_status)

    s = sub.add_parser("cancel", help="cancel a task")
    s.add_argument("--task", required=True)
    s.add_argument("--reason", default="cancelled from CLI")
    s.set_defaults(func=cmd_cancel)

    s = sub.add_parser("run", help="run the orchestrator loop")
    s.add_argument("--workers", help="JSON file describing workers")
    s.add_argument("--until-idle", action="store_true")
    s.add_argument("--max-ticks", type=int)
    s.add_argument("--duration", type=float)
    s.add_argument("--interval", type=float, default=0.05)
    s.add_argument("--once", action="store_true")
    s.add_argument("--max-inflight", type=int)
    s.add_argument("--stall-timeout", type=float,
                   help="seconds without worker progress before a stall is recorded "
                        "(sets the default progress timeout)")
    s.add_argument("--attempt-timeout", type=float)
    s.add_argument("--backoff-base", type=float)
    s.add_argument("--backoff-max", type=float, default=60.0)
    s.add_argument("--verifier-command", nargs="+")
    s.add_argument("--verifier-prose-model", metavar="MODEL",
                   help="enable the model-backed prose check for specs whose acceptance "
                        "names verifier='prose', using this free-tier model name "
                        "(e.g. gemini-3.1-flash-lite). Off by default.")
    s.add_argument("--allow-spec-command-verifier", action="store_true",
                   help="run acceptance.verifier='command' argv taken from a task spec; "
                        "off by default because any submitter could then choose the program")
    s.add_argument("--verifier-timeout", type=float, default=30.0)
    s.add_argument("--shutdown", default="auto",
                   choices=["auto", "graceful", "kill", "leave"],
                   help="in-flight policy at exit: graceful = kill + requeue, kill = kill "
                        "only, leave = detach untouched (default: auto - leave for "
                        "--once/--max-ticks/--duration, graceful otherwise)")
    s.set_defaults(func=cmd_run)

    args = p.parse_args(argv)
    try:
        return args.func(args)
    except OwnershipError as e:
        print("refused: %s" % e, file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
