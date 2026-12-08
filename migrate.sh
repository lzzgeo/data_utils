#!/bin/sh
set -eu
lab_root=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
if [ -n "${PYTHON:-}" ]; then
    lab_python=$PYTHON
elif [ -x "$lab_root/.venv/bin/python" ]; then
    lab_python=$lab_root/.venv/bin/python
else
    lab_python=python3
fi
exec "$lab_python" "$lab_root/ora2mysql.py" "$@"
