#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Fail when a package of this repository is not built or not published by release.yml.

Every directory with a pyproject.toml is a package. It must be in the Build step's list of
directories (or be the DL/I binding, which has its own step) and its project name in the pypi job's
matrix. A package that is not shipped says so with a `# not-published` comment line in its
pyproject.toml (the test-only project of the Mem0-compatible API tests, for example).
(langchain-oliviadb was in neither list for 0.6.0.)
"""

import re
import sys
from pathlib import Path

import tomllib

root = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parent.parent
workflow = (root / ".github/workflows/release.yml").read_text()
joined = re.sub(r"\\\n\s*", " ", workflow)
loops = " ".join(re.findall(r"for d in (.*?); do", joined))
built = set(re.findall(r"(?:oliviadb-client|adapters/[a-z0-9-]+)", loops))
built |= set(re.findall(r"^\s*have=\$\(sed .*? (\S+)/pyproject\.toml\)", workflow, re.M))
published = set(re.findall(r"project:\s*([A-Za-z0-9_.-]+)", workflow))
bad = []
for pyproject in sorted(root.rglob("pyproject.toml")):
    rel = pyproject.parent.relative_to(root).as_posix()
    if any(p in ("node_modules", ".venv", ".venvs", "target") or p.startswith(".venv") for p in pyproject.parts):
        continue
    text = pyproject.read_text()
    if "# not-published" in text:
        continue
    name = tomllib.loads(text)["project"]["name"]
    if rel not in built:
        bad.append(f"{rel} ({name}) is not built by release.yml")
    if name not in published:
        bad.append(f"{rel} ({name}) is not in the pypi job's matrix")
if bad:
    sys.exit("release.yml misses packages:\n  " + "\n  ".join(bad))
print("every package is built and published by release.yml")
