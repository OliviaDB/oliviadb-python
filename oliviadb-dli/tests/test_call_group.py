# SPDX-License-Identifier: Apache-2.0
"""Calls grouped in one request (C ABI 17 to 19: Program.call_group, call_group_sync and
call_reads; spec ``dli-programs.md`` 3.6 to 3.8), through a DL/I server: the statuses and data
are the DL/I rules of ISRT (II: the key exists, Messages and Codes, Volume 4, "DL/I status
codes"), GU (GE: segment not found) and of a program's own backout, the same as the calls
made one by one. In process there is no server: every call is refused before anything runs.

Needs the library (OLIVIADB_DLI_LIB or the wheel's copy) and, for the grouped calls, the test
server (tools/test-server.sh). Skipped, said so, unless OLIVIADB_REQUIRE_DLI=1."""

from __future__ import annotations

import os
import shutil
import tempfile
import unittest
from collections.abc import Iterator
from contextlib import contextmanager

import oliviadb_dli as dli
from test_basic import DBD, FIXTURES, PSBA, library

PSB2 = (FIXTURES / "read2psb.psb").read_text()
CUST = b"CUST     "


def row(text: str) -> bytearray:
    """A CUST segment: the 20 bytes of its image."""
    return bytearray(text.strip().ljust(20).encode())


class CallGroup(unittest.TestCase):
    def setUp(self) -> None:
        self.lib = library()
        self.dir = tempfile.mkdtemp(prefix="oliviadb-dli-py-group-")
        self.addCleanup(shutil.rmtree, self.dir, True)

    @contextmanager
    def server(self) -> Iterator[dli.System]:
        addr = os.environ.get("OLIVIADB_DLI_TEST_SERVER")
        if not addr:
            if os.environ.get("OLIVIADB_REQUIRE_DLI") == "1":
                self.fail("OLIVIADB_REQUIRE_DLI=1 but OLIVIADB_DLI_TEST_SERVER is not set")
            self.skipTest("SKIPPED: OLIVIADB_DLI_TEST_SERVER is not set (a DL/I server)")
        key, ca = os.environ["OLIVIADB_API_KEY"], os.environ.get("OLIVIADB_CA_FILE")
        with self.lib.connect(addr, key=key, ca_file=ca, server_name="localhost") as sys_:
            sys_.define(DBD)
            sys_.define(PSBA)
            sys_.define(PSB2)
            yield sys_

    @staticmethod
    def gu(prog: dli.Program, key: str) -> str:
        ssa = dli.Ssa("CUST").qual("CUSTNO", "=", key.encode()).build()
        return str(prog.call(1, "GU", bytearray(20), [ssa]))

    def test_refused_in_process(self) -> None:
        with self.lib.open(os.path.join(self.dir, "store")) as sys_:
            sys_.define(DBD)
            sys_.define(PSBA)
            sys_.define(PSB2)
            prog = sys_.schedule("READPSB", dli.Runtime.ASCII_BE)
            with self.assertRaisesRegex(dli.LibraryError, "requires a DL/I server"):
                prog.call_group(1, [("ISRT", [row("G00001ONE           "), bytearray(CUST)])])
            with self.assertRaisesRegex(dli.LibraryError, "DL/I server"):
                prog.call_group_sync(1, [("ISRT", [row("G00001ONE           "), bytearray(CUST)])])
            prog.abort()
            two = sys_.schedule("READ2PSB", dli.Runtime.ASCII_BE)
            with self.assertRaisesRegex(dli.LibraryError, "DL/I server"):
                two.call_reads(
                    [(1, "GU", [bytearray(20), bytearray(CUST)]), (2, "GU", [bytearray(20), bytearray(CUST)])]
                )
            two.abort()

    def test_arguments_are_checked(self) -> None:
        with self.lib.open(os.path.join(self.dir, "store")) as sys_:
            sys_.define(DBD)
            sys_.define(PSBA)
            sys_.define(PSB2)
            prog = sys_.schedule("READPSB", dli.Runtime.ASCII_BE)
            with self.assertRaises(dli.ArgumentError):
                prog.call_group(1, [])
            with self.assertRaises(dli.ArgumentError):
                prog.call_group(0, [("ISRT", [bytearray(20)])])
            with self.assertRaises(dli.ArgumentError):
                prog.call_group(1, [("ISRT", [])])
            with self.assertRaises(dli.ArgumentError):
                prog.call_group(1, [("TOOLONG", [bytearray(20)])])
            with self.assertRaises(dli.ArgumentError):
                prog.call_reads([(1, "GU", [bytearray(20)])])
            prog.abort()

    def test_a_group_and_a_group_with_a_commit_point(self) -> None:
        with self.server() as sys_:
            prog = sys_.schedule("READPSB", dli.Runtime.ASCII_BE)
            # Two inserts in one request; nothing is committed, a backout takes both away.
            st = prog.call_group(
                1,
                [
                    ("ISRT", [row("G00001ONE           "), bytearray(CUST)]),
                    ("ISRT", [row("G00002TWO           "), bytearray(CUST)]),
                ],
            )
            self.assertEqual(st, ["  ", "  "])
            self.assertEqual(self.gu(prog, "G00002"), "  ")
            prog.backout()
            self.assertEqual(self.gu(prog, "G00001"), "GE")
            # A duplicate key (II) stops the group: one result for the one call that ran after
            # the first insert, and the members after it did not run.
            st = prog.call_group(
                1,
                [
                    ("ISRT", [row("G00003THREE         "), bytearray(CUST)]),
                    ("ISRT", [row("G00003AGAIN         "), bytearray(CUST)]),
                    ("ISRT", [row("G00004FOUR          "), bytearray(CUST)]),
                ],
            )
            self.assertEqual(st, ["  ", "II"])
            prog.backout()
            # With a commit point: every member blank, committed; a backout keeps them.
            st, committed = prog.call_group_sync(
                1,
                [
                    ("ISRT", [row("G00005FIVE          "), bytearray(CUST)]),
                    ("ISRT", [row("G00006SIX           "), bytearray(CUST)]),
                ],
            )
            self.assertEqual(st, ["  ", "  "])
            self.assertTrue(committed)
            prog.backout()
            self.assertEqual(self.gu(prog, "G00005"), "  ")
            self.assertEqual(self.gu(prog, "G00006"), "  ")
            # A member that stops the group: nothing is committed, the program decides.
            st, committed = prog.call_group_sync(
                1,
                [
                    ("ISRT", [row("G00007SEVEN        "), bytearray(CUST)]),
                    ("ISRT", [row("G00005AGAIN        "), bytearray(CUST)]),
                ],
            )
            self.assertEqual(st, ["  ", "II"])
            self.assertFalse(committed)
            prog.backout()
            self.assertEqual(self.gu(prog, "G00007"), "GE")
            prog.terminate()

    def test_independent_reads_in_one_request(self) -> None:
        with self.server() as sys_:
            w = sys_.schedule("READPSB", dli.Runtime.ASCII_BE)
            st, committed = w.call_group_sync(
                1,
                [
                    ("ISRT", [row("R00001ONE           "), bytearray(CUST)]),
                    ("ISRT", [row("R00002TWO           "), bytearray(CUST)]),
                ],
            )
            self.assertTrue(committed)
            w.terminate()
            prog = sys_.schedule("READ2PSB", dli.Runtime.ASCII_BE)
            a, b = bytearray(20), bytearray(20)
            qa = dli.Ssa("CUST").qual("CUSTNO", "=", b"R00001").build()
            qb = dli.Ssa("CUST").qual("CUSTNO", "=", b"R00002").build()
            st = prog.call_reads([(1, "GU", [a, bytearray(qa)]), (2, "GU", [b, bytearray(qb)])])
            self.assertEqual(st, ["  ", "  "])
            self.assertEqual(bytes(a), b"R00001ONE           ")
            self.assertEqual(bytes(b), b"R00002TWO           ")
            self.assertEqual(prog.pcb(1).segment_name.strip(), b"CUST")
            self.assertEqual(prog.pcb(2).segment_name.strip(), b"CUST")
            # A member that fails (GE for a missing key) stops no other.
            qz = dli.Ssa("CUST").qual("CUSTNO", "=", b"Z99999").build()
            c = bytearray(20)
            st = prog.call_reads([(1, "GU", [bytearray(20), bytearray(qz)]), (2, "GU", [c, bytearray(qa)])])
            self.assertEqual(st, ["GE", "  "])
            self.assertEqual(bytes(c), b"R00001ONE           ")
            # The refusals before anything runs: a PCB twice, a get hold, one member.
            with self.assertRaises(dli.LibraryError):
                prog.call_reads([(1, "GU", [bytearray(20), bytearray(qa)]), (1, "GU", [bytearray(20), bytearray(qa)])])
            with self.assertRaises(dli.LibraryError):
                prog.call_reads([(1, "GHU", [bytearray(20), bytearray(qa)]), (2, "GU", [bytearray(20), bytearray(qa)])])
            prog.terminate()


if __name__ == "__main__":
    unittest.main()
