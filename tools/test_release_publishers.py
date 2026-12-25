# SPDX-License-Identifier: Apache-2.0
"""release.yml asks PyPI for every publisher before anything is published
(tools/pypi_publisher_check.sh), with curl replaced by a script."""

import os
import re
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FAKE = """#!/bin/sh
case "$*" in
  *audience=pypi*) echo '{"value": "id-token"}' ;;
  *mint-token*) cat >/dev/null; printf '%s' "$ANSWER" ;;
esac
"""


def check(answer: str, url: str = "https://runner.invalid/token?x=1") -> subprocess.CompletedProcess:
    with tempfile.TemporaryDirectory() as d:
        curl = Path(d, "curl")
        curl.write_text(FAKE)
        curl.chmod(0o755)
        env = {
            **os.environ,
            "PATH": f"{d}:{os.environ['PATH']}",
            "ANSWER": answer,
            "ACTIONS_ID_TOKEN_REQUEST_URL": url,
            "ACTIONS_ID_TOKEN_REQUEST_TOKEN": "t",
        }
        return subprocess.run(
            ["sh", str(ROOT / "tools/pypi_publisher_check.sh"), "oliviadb-x"], env=env, capture_output=True, text=True
        )


def matrix(job: str, workflow: str) -> list[str]:
    body = re.search(rf"^  {job}:\n(.*?)(?=^  [a-z-]+:\n|\Z)", workflow, re.M | re.S).group(1)
    return re.findall(r"^\s+- (\{project:.*\})$", body, re.M)


class Publishers(unittest.TestCase):
    def test_a_publisher_that_exists(self):
        r = check('{"success": true, "token": "pypi-secret"}')
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertNotIn("pypi-secret", r.stdout + r.stderr)

    def test_a_missing_publisher(self):
        r = check('{"errors": [{"code": "invalid-publisher", "description": "d"}]}')
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("::error::oliviadb-x", r.stdout)
        self.assertIn("invalid-publisher", r.stderr)

    def test_no_oidc_in_the_job(self):
        r = check("{}", url="")
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("id-token", r.stdout)

    def test_every_published_project_is_asked_before_the_build(self):
        workflow = (ROOT / ".github/workflows/release.yml").read_text()
        self.assertEqual(matrix("publishers", workflow), matrix("pypi", workflow))
        self.assertGreater(len(matrix("pypi", workflow)), 10)
        self.assertRegex(workflow, r"(?m)^  build:\n    needs: publishers$")


if __name__ == "__main__":
    unittest.main()
