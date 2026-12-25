# SPDX-License-Identifier: Apache-2.0
"""A wheel of oliviadb-embedded is the native library: without one there is nothing to build.

pip falls back to the sdist where no published wheel fits (an older glibc, another platform). Building
that would install a package without its library, so it stops and says why (OliviaDB/oliviadb#943).
tools/embedded_wheels.py puts the library in src/oliviadb/_native/ before it builds a wheel. A wheel
with the library is a platform wheel (``Root-Is-Purelib: false``), so that an installer puts it with
the other native packages (OliviaDB/oliviadb#946); the tool sets the platform tag. The rest of the
metadata is in pyproject.toml."""

import pathlib
import sys

from setuptools import Distribution, setup
from setuptools.command.bdist_wheel import bdist_wheel

NATIVE = pathlib.Path(__file__).resolve().parent / "src" / "oliviadb" / "_native"


class Binary(Distribution):
    def has_ext_modules(self) -> bool:
        package = pathlib.Path(__file__).parent / "src" / "oliviadb"
        return any(next(package.glob(f"**/*.{ext}"), None) is not None for ext in ("so", "dylib"))


class WheelWithLibrary(bdist_wheel):
    def run(self) -> None:
        if not any(NATIVE.glob("*oliviadb_embedded_ffi.*")):
            sys.exit(
                "oliviadb-embedded has no wheel for this platform. Wheels exist for Linux x86_64 and aarch64 "
                "with glibc 2.28 or later and for macOS arm64 and x86_64, none for musl (Alpine). On musl, use a "
                "glibc-based image (Debian, Ubuntu, UBI), or run the OliviaDB server (container image "
                "ghcr.io/oliviadb/oliviadb) and reach it with a network client. Elsewhere, build the library from "
                "https://github.com/OliviaDB/oliviadb (cargo build --release -p oliviadb-embedded-ffi), install "
                "`oliviadb` alone and set OLIVIADB_EMBEDDED_LIB to the file."
            )
        super().run()


setup(distclass=Binary, cmdclass={"bdist_wheel": WheelWithLibrary})
