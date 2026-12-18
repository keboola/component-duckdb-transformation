#!/bin/sh
# Lint once, then run the tests once per DuckDB venv in the test image, so every supported DuckDB
# version is tested. The functional test runs only once: it already routes the component through
# every version itself. Keeps going after a failing version and lists every failing one.
set -u

VENV_BASE=${VENV_BASE:-/code/.venvs}
failed=""
functional=""

for venv in "$VENV_BASE"/duckdb-*; do
    if [ ! -x "$venv/bin/python" ]; then
        echo "No DuckDB venv found in $VENV_BASE (run this script in the test image)"
        exit 1
    fi
    if [ -z "$functional" ]; then
        "$venv/bin/ruff" check . && "$venv/bin/ruff" format --check . || exit 1
    fi
    version=${venv##*/duckdb-}
    echo "=== DuckDB $version"
    "$venv/bin/python" -m pytest tests/ --tb=short -q $functional || failed="$failed $version"
    functional="--ignore=tests/test_functional.py"
done

if [ -n "$failed" ]; then
    echo "Tests failed on DuckDB:$failed"
    exit 1
fi
echo "Tests passed on every DuckDB version"
