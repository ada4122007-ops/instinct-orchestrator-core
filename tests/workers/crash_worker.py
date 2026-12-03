"""Dies immediately without writing a result: a worker process crash."""
import os, sys
spec = sys.argv[1]
os._exit(7)
