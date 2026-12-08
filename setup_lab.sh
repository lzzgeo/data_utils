#!/bin/sh
set -eu
lab_root=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
lab_python=${PYTHON:-python3}
if ! "$lab_python" -c 'import sys; sys.exit(0 if sys.version_info >= (3,11) else 2)'; then
    echo 'Requer Python 3.11+; selecione o interpretador com PYTHON=/caminho/python3.12.' >&2
    exit 2
fi
if [ "$#" -gt 1 ]; then
    echo 'Uso: sh setup_lab.sh [diretorio-wheelhouse]' >&2
    exit 2
fi
if [ "$#" -eq 1 ] && [ ! -d "$1" ]; then
    echo 'Diretorio de wheels inexistente.' >&2
    exit 2
fi
if [ ! -x "$lab_root/.venv/bin/python" ]; then
    "$lab_python" -m venv "$lab_root/.venv"
fi
if [ "$#" -gt 0 ]; then
    "$lab_root/.venv/bin/python" -m pip install --disable-pip-version-check --no-index --find-links "$1" -r "$lab_root/requirements-lab.lock"
else
    "$lab_root/.venv/bin/python" -m pip install --disable-pip-version-check -r "$lab_root/requirements-lab.lock"
fi
exec "$lab_root/.venv/bin/python" "$lab_root/lab.py" doctor --output "$lab_root/lab-results/runtime.json"
