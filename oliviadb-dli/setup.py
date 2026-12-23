# SPDX-License-Identifier: Apache-2.0
"""A wheel that carries the native library is a platform wheel (``Root-Is-Purelib: false``), so that an
installer puts it with the other native packages (OliviaDB/oliviadb#946). The rest of the metadata is in
pyproject.toml; tools/dli_wheels.py sets the platform tag."""

from pathlib import Path

from setuptools import Distribution, setup


class Binary(Distribution):
    def has_ext_modules(self) -> bool:
        package = Path(__file__).parent / "src" / "oliviadb_dli"
        return any(next(package.glob(f"**/*.{ext}"), None) is not None for ext in ("so", "dylib"))


setup(distclass=Binary)
