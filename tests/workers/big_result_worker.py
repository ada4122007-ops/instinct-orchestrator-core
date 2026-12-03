"""Returns a result bigger than the attempt's max_result_bytes."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
from orchestrator.workerlib import main

def work(payload, spec):
    return {"blob": "x" * int(payload.get("size", 50000))}

if __name__ == "__main__":
    raise SystemExit(main(work))
