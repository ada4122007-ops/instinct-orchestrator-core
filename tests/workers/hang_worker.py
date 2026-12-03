"""Sleeps without ever writing a heartbeat: used for timeout / heartbeat-loss tests."""
import json, sys, time
spec = json.load(open(sys.argv[1]))
time.sleep(spec["payload"].get("sleep", 60))
