# SPDX-License-Identifier: Apache-2.0
"""Every `pip install <project>` in a README names a project this repository publishes on PyPI
(`publish: true` in the `pypi` job of .github/workflows/release.yml). A README that tells users
to pip-install a project that is only on the GitHub Release sends them to a 404 on PyPI.

usage: python3 tools/check_install_docs.py   (exit 1 naming each wrong line)
"""

import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent


def published() -> tuple[set[str], set[str]]:
    wf = (ROOT / ".github/workflows/release.yml").read_text()
    rows = re.findall(r"\{project: ([\w.-]+), environment: [\w-]+, publish: (true|false)\}", wf)
    return {p for p, v in rows if v == "true"}, {p for p, _ in rows}


def main() -> int:
    yes, ours = published()
    if not yes:
        print("check_install_docs: no projects found in release.yml")
        return 1
    bad = []
    for md in sorted(ROOT.rglob("*.md")):
        if any(part.startswith(".") for part in md.relative_to(ROOT).parts):
            continue
        for n, line in enumerate(md.read_text().splitlines(), 1):
            for m in re.finditer(r"pip install\s+(.+)", line):
                for tok in re.findall(
                    r"""['"]?([A-Za-z0-9][A-Za-z0-9_.-]*(?:\[[^\]]+\])?(?:[=<>!~]=?[^\s'"`]+)?)['"]?""", m.group(1)
                ):
                    name = re.split(r"[=<>!~\[ ]", tok)[0]
                    if name in ours and name not in yes:
                        bad.append(
                            f"{md.relative_to(ROOT)}:{n}: `pip install {name}`, but {name} is not published on PyPI"
                        )
    for b in bad:
        print(b)
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
