# SPDX-License-Identifier: Apache-2.0
"""Every published distribution of this repository links its change notes in its project URLs
(PyPI shows the `Changelog` entry), so a user who upgrades finds what changed."""

import pathlib
import unittest

import tomllib

ROOT = pathlib.Path(__file__).resolve().parent.parent
# oliviadb-mem0-compat-tests is a test project, never published.
PROJECTS = [
    p
    for p in sorted(ROOT.glob("*/pyproject.toml")) + sorted(ROOT.glob("adapters/*/pyproject.toml"))
    if "mem0-compat" not in str(p)
]


class ProjectUrls(unittest.TestCase):
    def test_every_distribution_has_a_changelog_url(self) -> None:
        self.assertGreaterEqual(len(PROJECTS), 8)
        for path in PROJECTS:
            urls = tomllib.loads(path.read_text())["project"].get("urls", {})
            self.assertTrue(
                urls.get("Changelog", "").startswith("https://github.com/OliviaDB/"), f"{path}: no Changelog URL"
            )

    def test_dli_wheel_points_at_the_core_release_notes(self) -> None:
        # The DL/I behaviour of a wheel is the native library's: its notes are the core's releases.
        urls = tomllib.loads((ROOT / "oliviadb-dli/pyproject.toml").read_text())["project"]["urls"]
        self.assertEqual(urls["Changelog"], "https://github.com/OliviaDB/oliviadb/releases")


if __name__ == "__main__":
    unittest.main()
