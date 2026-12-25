# SPDX-License-Identifier: Apache-2.0
"""A wheel of oliviadb-dli carries the native library: without one there is nothing to build.

pip falls back to the sdist where no published wheel fits (an older glibc, another platform). Building
that would install a package without its library, so it stops and says why (OliviaDB/oliviadb#943).
Whoever has built the library installs the Python code alone with ``OLIVIADB_DLI_WITHOUT_LIBRARY=1``.
tools/dli_wheels.py puts the library in src/oliviadb_dli/lib/ before it builds a wheel and sets the
platform tag. A wheel with the library is a platform wheel (``Root-Is-Purelib: false``), so that an
installer puts it with the other native packages (OliviaDB/oliviadb#946). The rest of the metadata is
in pyproject.toml."""

import os
import sys
from pathlib import Path

from setuptools import Distribution, setup
from setuptools.command.bdist_wheel import bdist_wheel

PACKAGE = Path(__file__).resolve().parent / "src" / "oliviadb_dli"


def has_library() -> bool:
    return any(next(PACKAGE.glob(f"**/*.{ext}"), None) is not None for ext in ("so", "dylib"))


class Binary(Distribution):
    def has_ext_modules(self) -> bool:
        return has_library()


class WheelWithLibrary(bdist_wheel):
    def run(self) -> None:
        if not has_library() and os.environ.get("OLIVIADB_DLI_WITHOUT_LIBRARY") != "1":
            sys.exit(
                "oliviadb-dli has no wheel for this platform. Wheels exist for Linux x86_64 and aarch64 "
                "with glibc 2.28 or later and for macOS arm64 and x86_64, none for musl (Alpine). On musl, use a "
                "glibc-based image (Debian, Ubuntu, UBI), or run the OliviaDB server (container image "
                "ghcr.io/oliviadb/oliviadb) and reach it with a network client. Elsewhere, build the library from "
                "https://github.com/OliviaDB/oliviadb (cargo build --release -p oliviadb-dli-lib), install "
                "with OLIVIADB_DLI_WITHOUT_LIBRARY=1 set and point OLIVIADB_DLI_LIB at the file."
            )
        super().run()


setup(distclass=Binary, cmdclass={"bdist_wheel": WheelWithLibrary})
