#!/bin/sh
# Ehsan Network v0.1 launcher. POSIX sh; Linux, macOS, Android/Termux.
set -eu
cd "$(dirname "$0")"
if command -v python3 >/dev/null 2>&1; then
    PYTHON=python3
elif command -v python >/dev/null 2>&1; then
    PYTHON=python
else
    echo "error: Python 3.9+ is required" >&2
    exit 1
fi
exec "$PYTHON" -m src.main "$@"
