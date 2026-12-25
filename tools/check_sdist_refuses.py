# SPDX-License-Identifier: Apache-2.0
"""Where no wheel fits, pip builds the sdist. For a package that is its native library this must fail
and say why, not install a package without it (OliviaDB/oliviadb#943).

Usage: check_sdist_refuses.py PYTHON-WITH-PIP PACKAGE-DIR...
"""

import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def refuses(python: str, package: str) -> bool:
    with tempfile.TemporaryDirectory() as tmp:
        source = Path(tmp) / "source"
        shutil.copytree(ROOT / package, source, ignore=shutil.ignore_patterns("*.so", "*.dylib", "build", "*.egg-info"))
        command = [python, "-m", "pip", "wheel", "-q", "--disable-pip-version-check", "--no-deps"]
        done = subprocess.run([*command, "-w", f"{tmp}/out", str(source)], capture_output=True, text=True)
        said = done.stdout + done.stderr
        if done.returncode != 0 and f"{package} has no wheel for this platform" in said:
            print(f"{package}: a build without the library is refused")
            return True
        print(f"{package}: a build without the library did not stop with the message (exit {done.returncode}):\n{said}")
        return False


if __name__ == "__main__":
    results = [refuses(sys.argv[1], package) for package in sys.argv[2:]]
    sys.exit(0 if all(results) else 1)
