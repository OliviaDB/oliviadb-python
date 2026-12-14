# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#167: crewai and openai-agents require different majors of `openai`; the
docs say to install them apart."""

import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DOCS = ["adapters/crewai/README.md", "adapters/openai-agents/README.md", "docs/adapters.md"]


class InstallApart(unittest.TestCase):
    def test_the_conflict_is_documented(self):
        for d in DOCS:
            text = " ".join((ROOT / d).read_text().split())
            self.assertIn("openai<3", text, d)
            self.assertIn("openai>=3", text, d)

    def test_the_pins_still_conflict(self):
        # When the pins stop conflicting, this test and the notes go.
        for name, want in (("crewai", "crewai>=1.15,<2"), ("openai-agents", "openai-agents>=0.26,<0.27")):
            self.assertIn(want, (ROOT / "adapters" / name / "pyproject.toml").read_text())


if __name__ == "__main__":
    unittest.main()
