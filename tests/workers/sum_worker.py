"""Computes the sum of payload['items'] and reports it. Exits 0."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
from orchestrator.workerlib import main

def work(payload, spec):
    return {"sum": sum(payload["items"]), "n": len(payload["items"])}

if __name__ == "__main__":
    raise SystemExit(main(work))
