# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#366: replace the whole content of a database in one call (C ABI 20,
``oliviadb_replace_records``), check it first, and read it back in hierarchic sequence.

The expected statuses and bytes are the DL/I ones (Application Programming APIs, GU/GN; the
sequence field of the DBD gives the keys); the all-or-nothing rule is the core's
``System::replace_records`` (tests/replace.rs there).

Needs the library (see test_basic.py); skipped, said so, without a library that has C ABI 20,
unless OLIVIADB_REQUIRE_DLI=1."""

from __future__ import annotations

import pathlib
import shutil
import tempfile
import unittest

import oliviadb_dli as dli
from test_basic import DBD, PSBA, PSBL, library

FIXTURES = pathlib.Path(__file__).resolve().parents[2] / "tools" / "dli"


def cust(n: int) -> tuple[str, bytes]:
    return ("CUST", f"C{n:05d}NAME{n:06d}".encode().ljust(20))


def acct(n: int, a: int) -> tuple[str, bytes]:
    return ("ACCT", f"A{a:03d}".encode() + bytes([0, 1, 0x23, 0x4C]) + b" " * 4)


def content(n: int) -> list[tuple[str, bytes]]:
    return [r for i in range(1, n + 1) for r in (cust(i), acct(i, 1), acct(i, 2))]


class ReplaceRecords(unittest.TestCase):
    def setUp(self) -> None:
        self.lib = library()
        if not self.lib._records:
            if __import__("os").environ.get("OLIVIADB_REQUIRE_DLI") == "1":
                self.fail(f"{self.lib.path} has C ABI {self.lib.abi_version()}; replace_records needs 20")
            self.skipTest(f"SKIPPED: {self.lib.path} has C ABI {self.lib.abi_version()}, replace_records needs 20")
        self.dir = tempfile.mkdtemp(prefix="oliviadb-dli-py-")
        self.addCleanup(shutil.rmtree, self.dir, True)

    def open(self) -> dli.System:
        sys_ = self.lib.open(self.dir)
        self.addCleanup(sys_.close)
        sys_.define(DBD)
        sys_.define(PSBL)
        sys_.define(PSBA)
        return sys_

    def keys_through_calls(self, sys_: dli.System) -> list[bytes]:
        """Every CUST by GN, in sequence, through a new program."""
        p = sys_.schedule("READPSB", dli.Runtime.ASCII_BE)
        out = []
        io = bytearray(20)
        while p.call(1, "GN", io, [dli.Ssa("CUST").build()]).blank:
            out.append(bytes(io[:6]))
        p.terminate()
        return out

    def test_replace_then_read_back(self) -> None:
        sys_ = self.open()
        self.assertEqual(sys_.replace_records("BANKDB", content(5), dli.Runtime.ASCII_BE), 15)
        self.assertEqual(self.keys_through_calls(sys_), [f"C{i:05d}".encode() for i in range(1, 6)])
        self.assertEqual(sys_.export_records("BANKDB"), content(5))
        # Replacing is not adding: the old segments go, the new ones stay.
        self.assertEqual(sys_.replace_records("BANKDB", content(2)), 6)
        self.assertEqual(self.keys_through_calls(sys_), [b"C00001", b"C00002"])
        self.assertEqual(sys_.replace_records("BANKDB", []), 0)
        self.assertEqual(sys_.export_records("BANKDB"), [])

    def test_invalid_input_changes_nothing(self) -> None:
        sys_ = self.open()
        sys_.replace_records("BANKDB", content(3))
        before = sys_.export_records("BANKDB")
        # Two roots with one unique key (the load's LC, Messages and Codes, Volume 4); the error
        # says what is wrong and nothing is written.
        for bad in (
            [cust(1), cust(1)],
            [acct(1, 1)],  # a dependent without its parent
            [("NOSUCH", b"x" * 20)],
        ):
            with self.assertRaises(dli.LibraryError, msg=str(bad)):
                sys_.replace_records("BANKDB", bad)
            with self.assertRaises(dli.LibraryError, msg=str(bad)):
                sys_.check_records("BANKDB", bad)
            self.assertEqual(sys_.export_records("BANKDB"), before, "the old content stays")
        with self.assertRaises(dli.LibraryError):
            sys_.replace_records("NOSUCHDB", content(1))

    def test_check_writes_nothing(self) -> None:
        sys_ = self.open()
        sys_.replace_records("BANKDB", content(2))
        self.assertEqual(sys_.check_records("BANKDB", content(7)), 21)
        self.assertEqual(sys_.export_records("BANKDB"), content(2))

    def test_a_scheduled_program_sees_the_new_content_on_its_next_call(self) -> None:
        sys_ = self.open()
        sys_.replace_records("BANKDB", content(3))
        p = sys_.schedule("READPSB", dli.Runtime.ASCII_BE)
        io = bytearray(20)
        q = dli.Ssa("CUST").qual("CUSTNO", "=", b"C00001").build()
        self.assertTrue(p.call(1, "GU", io, [q]).blank)
        # Another unit of work sets the database to a different content while p is scheduled.
        sys_.replace_records("BANKDB", [cust(7), acct(7, 1)])
        self.assertEqual(p.call(1, "GU", io, [q]), "GE")
        self.assertTrue(p.call(1, "GU", io, [dli.Ssa("CUST").qual("CUSTNO", "=", b"C00007").build()]).blank)
        self.assertEqual(bytes(io[:6]), b"C00007")
        p.terminate()

    def test_a_program_can_go_on_inserting_after_a_replace(self) -> None:
        sys_ = self.open()
        sys_.replace_records("BANKDB", content(2))
        p = sys_.schedule("LOADPSB", dli.Runtime.ASCII_BE)
        self.assertTrue(p.call(1, "ISRT", bytearray(cust(9)[1]), [dli.Ssa("CUST").build()]).blank)
        p.terminate()
        self.assertEqual(
            [r[1][:6] for r in sys_.export_records("BANKDB") if r[0] == "CUST"], [b"C00001", b"C00002", b"C00009"]
        )


if __name__ == "__main__":
    unittest.main()
