# SPDX-License-Identifier: Apache-2.0
"""pytest fixtures for tests against a real OliviaDB: ``oliviadb_container`` and ``oliviadb_server``.

The plugin is registered with pytest when the ``oliviadb`` package is installed (the ``pytest11``
entry point); ``pytest -p no:oliviadb`` turns it off. Both fixtures are session-scoped and stop the
server at the end of the session.

* ``oliviadb_container``: an ``OliviaDbContainer`` of the image named by ``OLIVIADB_IMAGE``. The test is
  skipped when the variable is not set or Docker is missing.
* ``oliviadb_server``: an ``OliviaDbServer`` (the ``oliviadb-server`` binary in ``OLIVIADB_SERVER_BIN``
  as a process, no Docker). The test is skipped when the variable is not set.

The constructor arguments (``schema``, ``keys``, ``name``, ``port_range``, ...) come from the session
fixtures ``oliviadb_container_options`` and ``oliviadb_server_options``, which return ``{}``; override
them in your ``conftest.py``::

    @pytest.fixture(scope="session")
    def oliviadb_container_options():
        return {"schema": "ledger.olv", "keys": {"teller": {}}}
"""

# pytest is not a dependency of the client and has no stubs in the strict lint environment; the
# plugin is loaded only by pytest itself (entry point pytest11).
# mypy: disable-error-code="import-not-found,untyped-decorator,misc"

from __future__ import annotations

import os
import shutil
from collections.abc import Iterator
from typing import Any

import pytest

from .testing import OliviaDbContainer, OliviaDbServer


@pytest.fixture(scope="session")
def oliviadb_container_options() -> dict[str, Any]:
    """Arguments of ``OliviaDbContainer`` beyond the image (override in a ``conftest.py``)."""
    return {}


@pytest.fixture(scope="session")
def oliviadb_server_options() -> dict[str, Any]:
    """Arguments of ``OliviaDbServer`` (override in a ``conftest.py``)."""
    return {}


@pytest.fixture(scope="session")
def oliviadb_container(oliviadb_container_options: dict[str, Any]) -> Iterator[OliviaDbContainer]:
    """Session-scoped pytest fixture yielding a started :class:`~oliviadb.testing.OliviaDbContainer`.

    Reads the image from ``OLIVIADB_IMAGE`` and skips the test when the variable is unset or
    ``docker`` is unavailable. Override :func:`oliviadb_container_options` to pass constructor
    options.
    """
    image = os.environ.get("OLIVIADB_IMAGE", "")
    if not image:
        pytest.skip("OLIVIADB_IMAGE is not set")
    if shutil.which("docker") is None:
        pytest.skip("docker is not on the path")
    with OliviaDbContainer(image, **oliviadb_container_options) as container:
        yield container


@pytest.fixture(scope="session")
def oliviadb_server(oliviadb_server_options: dict[str, Any]) -> Iterator[OliviaDbServer]:
    """Session-scoped pytest fixture yielding a started :class:`~oliviadb.testing.OliviaDbServer`.

    Uses ``binary`` from :func:`oliviadb_server_options` or ``OLIVIADB_SERVER_BIN`` and skips the
    test when neither is configured.
    """
    if "binary" not in oliviadb_server_options and not os.environ.get("OLIVIADB_SERVER_BIN"):
        pytest.skip("OLIVIADB_SERVER_BIN is not set")
    with OliviaDbServer(**oliviadb_server_options) as server:
        yield server
