"""Fails with a retryable error the first `fail_first` times, then succeeds."""
import json, os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
from orchestrator.workerlib import main

def work(payload, spec):
    path = payload["counter"]
    n = 0
    if os.path.exists(path):
        try:
            n = int(open(path).read().strip() or 0)
        except ValueError:
            n = 0
    n += 1
    with open(path, "w") as f:
        f.write(str(n))
    if n <= payload.get("fail_first", 1):
        raise RuntimeError("transient failure %d" % n)
    return {"sum": sum(payload["items"]), "attempt": n}

if __name__ == "__main__":
    raise SystemExit(main(work))
