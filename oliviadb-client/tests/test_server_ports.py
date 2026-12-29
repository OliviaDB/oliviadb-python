# SPDX-License-Identifier: Apache-2.0
"""``OliviaDbServer`` tries other ports when a chosen one is taken before the server binds it. The server
here is a script that always says so."""

import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from oliviadb.testing import OliviaDbServer


@unittest.skipIf(os.name == "nt", "the stand-in server is a shell script")
class ServerPortsTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.runs = os.path.join(self.dir.name, "runs")
        self.binary = os.path.join(self.dir.name, "server")
        with open(self.binary, "w") as f:
            f.write(f"#!/bin/sh\necho run >> '{self.runs}'\necho 'fatal: Address already in use'\nexit 1\n")
        os.chmod(self.binary, 0o755)

    def started(self):
        with open(self.runs) as f:
            return len(f.readlines())

    def test_chosen_ports_are_tried_three_times(self):
        with self.assertRaisesRegex(RuntimeError, "Address already in use"):
            OliviaDbServer(self.binary).start()
        self.assertEqual(self.started(), 3)

    def test_a_range_of_two_ports_fails_at_once(self):
        with self.assertRaisesRegex(RuntimeError, "the range 29990-29991 you gave is in use"):
            OliviaDbServer(self.binary, port_range=(29990, 29991)).start()
        self.assertEqual(self.started(), 1)


if __name__ == "__main__":
    unittest.main()
