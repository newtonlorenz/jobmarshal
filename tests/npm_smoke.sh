#!/bin/sh
set -eu
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
version=$(node -p "require('./package.json').version")
archive=$(npm pack --silent --pack-destination "$work")
npm install --ignore-scripts --no-audit --no-fund --prefix "$work" "$work/$archive"
cli="$work/node_modules/.bin/jobmarshal"
test "$("$cli" --version)" = "$version"
"$cli" --config examples/config.json check
test -s "$work/node_modules/jobmarshal/jobmarshal/web/index.html"
test ! -d "$work/node_modules/jobmarshal/examples/__pycache__"
(cd "$work/node_modules/jobmarshal" && python3 -B -m examples.demo >/dev/null)
# A reviewer can reproduce the single-file release from the installed package.
./build.sh "$work/source.pyz"
TZ=Pacific/Auckland sh "$work/node_modules/jobmarshal/build.sh" "$work/installed.pyz"
cmp "$work/source.pyz" "$work/installed.pyz"
test "$("$work/installed.pyz" --version)" = "$version"
"$work/installed.pyz" calendar --help >/dev/null
python3 - "$work/installed.pyz" <<'PY'
from importlib.resources import files
import sys
sys.path.insert(0, sys.argv[1])
for name in ("index.html", "triage.js", "app.js", "style.css"):
    assert files("jobmarshal").joinpath("web").joinpath(name).read_bytes()
PY
