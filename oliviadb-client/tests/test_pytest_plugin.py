# SPDX-License-Identifier: Apache-2.0
"""oliviadb.pytest_plugin (OliviaDB/oliviadb#119): the fixtures skip without their environment, the
entry point is declared, and ``oliviadb_server`` runs a real server when the binary is given. Needs
pytest; skipped without it."""

from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

try:
    import pytest  # noqa: F401

    HAVE_PYTEST = True
except ImportError:
    HAVE_PYTEST = False

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = str(ROOT.parent / "tools" / "sdk.olv")
SERVER_BIN = os.environ.get("OLIVIADB_SERVER_BIN", "")


def run_pytest(source: str, **env: str) -> subprocess.CompletedProcess[str]:
    with tempfile.TemporaryDirectory() as d:
        Path(d, "test_it.py").write_text(textwrap.dedent(source))
        e = {k: v for k, v in os.environ.items() if k not in ("OLIVIADB_IMAGE", "OLIVIADB_SERVER_BIN")}
        e.update(env)
        e["PYTHONPATH"] = str(ROOT / "src")
        # Load the plugin by the explicit -p only: with the package installed, its pytest11 entry point would
        # register it a second time ("Plugin already registered under a different name").
        e["PYTEST_DISABLE_PLUGIN_AUTOLOAD"] = "1"
        return subprocess.run(
            [sys.executable, "-m", "pytest", "-p", "oliviadb.pytest_plugin", "-p", "no:cacheprovider", "-rs", "-q", d],
            capture_output=True,
            text=True,
            env=e,
            cwd=d,
        )


class EntryPoint(unittest.TestCase):
    def test_the_package_registers_the_plugin_with_pytest(self) -> None:
        text = (ROOT / "pyproject.toml").read_text()
        self.assertIn('[project.entry-points.pytest11]\noliviadb = "oliviadb.pytest_plugin"', text)


@unittest.skipUnless(HAVE_PYTEST, "pytest is not installed")
class Fixtures(unittest.TestCase):
    def test_the_fixtures_skip_without_their_environment(self) -> None:
        r = run_pytest(
            """
            def test_container(oliviadb_container): raise AssertionError("not skipped")
            def test_server(oliviadb_server): raise AssertionError("not skipped")
            """
        )
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("2 skipped", r.stdout)
        self.assertIn("OLIVIADB_IMAGE is not set", r.stdout)
        self.assertIn("OLIVIADB_SERVER_BIN is not set", r.stdout)

    @unittest.skipUnless(SERVER_BIN, "OLIVIADB_SERVER_BIN not set")
    def test_the_server_fixture_runs_a_server_with_the_options_of_the_conftest(self) -> None:
        r = run_pytest(
            f"""
            import asyncio, pytest

            @pytest.fixture(scope="session")
            def oliviadb_server_options():
                return {{
                    "name": "olv-plugin-it", "port_range": (21300, 21400), "schema": {SCHEMA!r},
                    "principal": "sdk-agent",
                }}

            def test_server(oliviadb_server):
                assert 21300 <= oliviadb_server.native_port < 21400
                with oliviadb_server.http() as http:
                    assert http.request("GET", "/v1/aggregates/Shelf?limit=10", None)["nodes"] == []

            def test_async(oliviadb_server):
                async def go():
                    c = await oliviadb_server.connect_async()
                    try:
                        await c.get("/Shelf", {{}})
                    finally:
                        await c.aclose()
                asyncio.run(go())
            """,
            OLIVIADB_SERVER_BIN=SERVER_BIN,
        )
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("2 passed", r.stdout)
