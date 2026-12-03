"""First attempt claims a wrong answer, later attempts report the true sum."""
import json, os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
from orchestrator.workerlib import main

def bump(path):
    n = 0
    if os.path.exists(path):
        try:
            n = int(open(path).read().strip() or 0)
        except ValueError:
            n = 0
    n += 1
    with open(path, "w") as f:
        f.write(str(n))
    return n

def work(payload, spec):
    n = bump(payload["counter"])
    if n == 1:
        return {"sum": 999}
    return {"sum": sum(payload["items"])}

if __name__ == "__main__":
    raise SystemExit(main(work))
