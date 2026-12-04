#!/bin/bash
# PostToolUse: ruff on edited .py; fast tests after editing src/.
input=$(cat)
path=$(printf '%s' "$input" | /usr/bin/python3 -c 'import sys,json; d=json.load(sys.stdin); print(d.get("tool_input",{}).get("file_path",""))')
case "$path" in *.py) ;; *) exit 0;; esac
root="${CLAUDE_PROJECT_DIR:-$(pwd)}"
cd "$root" || exit 0
out=$(uv run --quiet ruff check --fix "$path" 2>&1); rc=$?
if [ $rc -ne 0 ]; then echo "ruff found problems in $path:" >&2; echo "$out" | tail -20 >&2; exit 2; fi
case "$path" in
  "$root"/src/*|src/*)
    out=$(uv run --quiet pytest -x -q 2>&1); rc=$?
    if [ $rc -ne 0 ] && [ $rc -ne 5 ]; then echo "fast tests failed after editing $path:" >&2; echo "$out" | tail -25 >&2; exit 2; fi;;
esac
exit 0
