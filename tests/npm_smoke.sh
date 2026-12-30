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
