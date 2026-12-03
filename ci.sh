#!/bin/sh
# Offline CI: the same command the GitHub workflow runs. Stdlib only, no network.
set -eu
cd "$(dirname "$0")"
PY=${PYTHON:-python3}
"$PY" -m unittest discover tests
