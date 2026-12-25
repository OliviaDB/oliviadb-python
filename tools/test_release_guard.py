# SPDX-License-Identifier: Apache-2.0
"""The release publishes only what a release tag names, and only what the core's release built."""

import os
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = (ROOT / ".github/workflows/release.yml").read_text()


class ReleaseWorkflowTest(unittest.TestCase):
    def test_no_ref_typed_at_dispatch_is_checked_out_or_published(self):
        self.assertNotIn("inputs.tag", WORKFLOW)

    def test_every_run_is_of_a_tag_on_main(self):
        gate = WORKFLOW[WORKFLOW.index("\n  ci-green:") : WORKFLOW.index("The ci run of this commit on main succeeded")]
        self.assertIn("refs/tags/v[0-9]*", gate)
        self.assertIn("compare/main...$GITHUB_SHA", gate)
        self.assertNotIn("if:", gate, "the guard is for a run by hand too")


class CoreArchivesTest(unittest.TestCase):
    def test_an_archive_without_the_cores_attestation_is_not_unpacked(self):
        for script in ["dli_wheels.py", "embedded_wheels.py"]:
            with self.subTest(script=script), tempfile.TemporaryDirectory() as t:
                t = Path(t)
                # A gh that downloads an archive with a matching SHA256SUMS, and knows no attestation.
                (t / "gh").write_text("""#!/bin/sh
echo "$*" >> "$LOG"
[ "$1" = attestation ] && exit 1
while [ $# -gt 0 ]; do case $1 in --dir) d=$2 ;; --pattern) p=$2 ;; esac; shift; done
case $p in
SHA256SUMS) h=$(echo not-a-tar | shasum -a 256 | cut -d" " -f1)
  for a in x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu aarch64-apple-darwin x86_64-apple-darwin; do
    echo "$h  ./oliviadb-$TAG-$a.tar.gz"
  done > "$d/$p" ;;
*) echo not-a-tar > "$d/$p" ;;
esac
""")
                (t / "gh").chmod(0o700)
                env = {**os.environ, "PATH": f"{t}:{os.environ['PATH']}", "LOG": str(t / "log")}
                package = "oliviadb-dli" if script.startswith("dli") else "oliviadb-embedded"
                v = re.search(r'^version = "(.+)"', (ROOT / package / "pyproject.toml").read_text(), re.M)[1]
                env["TAG"] = f"v{v}"
                command = [sys.executable, str(ROOT / "tools" / script), v, str(t / "out")]
                r = subprocess.run(command, env=env, capture_output=True, text=True, timeout=60)
                self.assertNotEqual(r.returncode, 0)
                self.assertNotIn("tarfile", r.stderr, "the archive was opened")
                self.assertIn("attestation verify", (t / "log").read_text(), r.stderr)
                self.assertIn(f"--source-ref refs/tags/v{v}", (t / "log").read_text())
