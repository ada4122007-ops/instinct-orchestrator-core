"""Sleeps (while heartbeating) then succeeds: used for concurrency tests."""
import os, sys, time
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
from orchestrator.workerlib import main

def work(payload, spec):
    time.sleep(payload.get("sleep", 0.05))
    return {"i": payload.get("i")}

if __name__ == "__main__":
    raise SystemExit(main(work))
