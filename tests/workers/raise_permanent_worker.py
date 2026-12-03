"""Raises an exception carrying kind='permanent': no retry may follow."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
from orchestrator.workerlib import main

class BadInput(Exception):
    kind = "permanent"

def work(payload, spec):
    raise BadInput("input is unfixable")

if __name__ == "__main__":
    raise SystemExit(main(work))
