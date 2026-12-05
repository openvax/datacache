#!/usr/bin/env bash
set -euo pipefail

PYTHON="${PYTHON:-python}"
PYTHON_EXE="$("${PYTHON}" -c 'import sys; print(sys.executable)')"

"${PYTHON_EXE}" -m ruff check datacache/ tests/ examples/ "$@"
"${PYTHON_EXE}" -m ty check --error-on-warning --python "${PYTHON_EXE}" datacache
