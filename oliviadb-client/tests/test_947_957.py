# SPDX-License-Identifier: Apache-2.0
"""Regression tests for #947 (CLI tool usage/version checks, schema plan label) and #957
(non-retryable error on a permanently closed NativeClient naming ReconnectingNativeClient)."""

from __future__ import annotations

import pathlib
import subprocess
import sys
import tempfile
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "oliviadb-client" / "src"))

from oliviadb import ConnectionClosedError, UnavailableError  # noqa: E402
from oliviadb.dsl import _Resume  # noqa: E402
from oliviadb.native import _Closed, _lost  # noqa: E402


class ToolsCli947(unittest.TestCase):
    def test_tools_give_usage_without_traceback(self) -> None:
        cases = [
            (["tools/dli_wheels.py"], 2),
            (["tools/embedded_wheels.py", "--help"], 0),
            (["tools/spawn-server.py", "/tmp/unused", "--max-frame"], 2),
            (["tools/refresh_pins.py", "nosuch-adapter-xyz"], 2),
        ]
        for args, want in cases:
            r = subprocess.run([sys.executable, *args], cwd=ROOT, capture_output=True, text=True)
            self.assertEqual(r.returncode, want, f"{args}: {r.stdout} {r.stderr}")
            self.assertNotIn("Traceback", r.stderr, f"{args}: {r.stderr}")

    def test_wheel_builders_refuse_version_mismatch(self) -> None:
        with tempfile.TemporaryDirectory() as out:
            for script in ("tools/dli_wheels.py", "tools/embedded_wheels.py"):
                r = subprocess.run([sys.executable, script, "99.99.99", out], cwd=ROOT, capture_output=True, text=True)
                self.assertNotEqual(r.returncode, 0, script)
                self.assertIn("does not match", r.stderr, script)


class ClosedConnection957(unittest.TestCase):
    def test_a_request_on_an_ended_connection_is_not_retryable_and_names_reconnecting_client(self) -> None:
        err = _lost(_Closed("reset by peer", False), mutating=False)
        self.assertIsInstance(err, ConnectionClosedError)
        self.assertFalse(err.retryable, str(err))
        self.assertIn("ReconnectingNativeClient", str(err))

    def test_a_read_whose_answer_was_lost_is_retryable(self) -> None:
        # spec transport-errors.md 3: a read with no answer is "unavailable, retryable yes".
        err = _lost(_Closed("reset by peer", True), mutating=False)
        self.assertIsInstance(err, UnavailableError)
        self.assertTrue(err.retryable, str(err))

    def test_a_change_stream_still_resumes_after_a_lost_connection(self) -> None:
        state = _Resume("p1")
        self.assertGreater(state.cut_off(_lost(_Closed("reset by peer", True), mutating=False)), 0)


if __name__ == "__main__":
    unittest.main()
