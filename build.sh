#!/bin/sh
set -eu
output=${1:?Usage: ./build.sh OUTPUT}
case "$output" in /*) ;; *) output="$PWD/$output";; esac
cd "$(dirname "$0")"
source_dir=$(mktemp -d)
trap 'rm -rf "$source_dir"' EXIT
cp -R jobharbour "$source_dir/"
find "$source_dir" -type d -name __pycache__ -prune -exec rm -rf {} +
printf '%s\n' 'from jobharbour.__main__ import main' 'raise SystemExit(main())' > "$source_dir/__main__.py"
python3 -m zipapp "$source_dir" --python '/usr/bin/env python3' --output "$output"
