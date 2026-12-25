#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Recompile every adapter's requirements-test.txt from its requirements-test.in (uv, every hash).

    python3 tools/refresh_pins.py [adapter ...]

Edit the versions in requirements-test.in first (and the "built and tested against" comment in
the adapter's pyproject.toml), then run adapters/run_tests.py on the result.
"""

import pathlib
import subprocess
import sys

ADAPTERS = pathlib.Path(__file__).resolve().parent.parent / "adapters"
if sys.argv[1:2] in (["-h"], ["--help"]):
    print(__doc__, file=sys.stderr)
    sys.exit(0)
names = sys.argv[1:] or sorted(p.parent.name for p in ADAPTERS.glob("*/requirements-test.in"))
for name in names:
    d = ADAPTERS / name
    if not (d / "requirements-test.in").is_file():
        available = ", ".join(sorted(p.parent.name for p in ADAPTERS.glob("*/requirements-test.in")))
        print(f"refresh_pins: unknown adapter {name!r} (available: {available})", file=sys.stderr)
        sys.exit(2)
    print(f"== {name}", flush=True)
    subprocess.run(
        [
            "uv",
            "pip",
            "compile",
            "--universal",
            "--python-version",
            "3.11",
            "--generate-hashes",
            "-q",
            "requirements-test.in",
            "-o",
            "requirements-test.txt",
        ],
        cwd=d,
        check=True,
    )
