#!/bin/sh
set -eu
output=${1:?Usage: ./build.sh OUTPUT}
case "$output" in /*) ;; *) output="$PWD/$output";; esac
cd "$(dirname "$0")"
python3 - "$output" <<'PY'
from pathlib import Path
import os
import sys
import tempfile
import zipfile

# Match the npm and Python packages. Ignore caches and editor files.
package = Path("jobmarshal")
files = sorted(package.glob("*.py")) + sorted((package / "web").glob("*"))
target = Path(sys.argv[1])
with tempfile.NamedTemporaryFile(dir=target.parent, delete=False) as output:
    temporary = Path(output.name)
try:
    with temporary.open("wb") as stream:
        stream.write(b"#!/usr/bin/env python3\n")
        with zipfile.ZipFile(stream, "w") as archive:
            def add(name, data):
                # Fixed ZIP epoch, Unix permissions and uncompressed bytes.
                entry = zipfile.ZipInfo(name, (1980, 1, 1, 0, 0, 0))
                entry.create_system = 3
                entry.external_attr = 0o100644 << 16
                archive.writestr(entry, data)

            add("__main__.py", b"from jobmarshal.__main__ import main\nraise SystemExit(main())\n")
            for path in files:
                if path.name.startswith(".") or path.suffix not in (".py", ".js", ".css", ".html"):
                    continue
                if path.is_symlink() or not path.is_file():
                    raise ValueError(f"Expected regular package file: {path}")
                add(path.as_posix(), path.read_bytes())
    temporary.chmod(0o755)
    os.replace(temporary, target)
finally:
    temporary.unlink(missing_ok=True)
PY
