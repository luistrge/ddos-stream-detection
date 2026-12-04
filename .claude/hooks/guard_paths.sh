#!/bin/bash
# PreToolUse: block writes to read-only areas (raw data, graded paper, reference PDFs).
input=$(cat)
path=$(printf '%s' "$input" | /usr/bin/python3 -c 'import sys,json; d=json.load(sys.stdin); ti=d.get("tool_input",{}); print(ti.get("file_path") or ti.get("notebook_path") or "")')
[ -z "$path" ] && exit 0
root="${CLAUDE_PROJECT_DIR:-$(pwd)}"
case "$path" in
  "$root"/data/raw/*|data/raw/*|"$root"/paper/entrega2/*|paper/entrega2/*|"$root"/refs/*|refs/*)
    echo "BLOCKED: $path is read-only (data/raw, paper/entrega2, refs are protected)." >&2
    exit 2;;
esac
exit 0
