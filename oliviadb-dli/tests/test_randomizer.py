# SPDX-License-Identifier: Apache-2.0
"""HDAM databases and their randomizing module (C ABI 15, oliviadb_register_olvhash1). IMS places
the roots of an HDAM database with the module its DBD names in RMNAME= (IMS Database
Administration, "Determining which randomizing module to use (HDAM and PHDAM only)"); the
library includes no vendor module, so a database whose module is not registered is refused,
naming it, and System.register_olvhash1 is the explicit choice of OliviaDB's own module.

Needs the library (OLIVIADB_DLI_LIB or the wheel's copy) at C ABI 15 or later; skipped, said so,
otherwise, unless OLIVIADB_REQUIRE_DLI=1."""

from __future__ import annotations

import shutil
import tempfile
import unittest

import oliviadb_dli as dli
from test_basic import library

DBD = """         DBD   NAME=HDB,ACCESS=(HDAM,VSAM),RMNAME=(DFSHDC40,2,5)
         SEGM  NAME=ROOT,PARENT=0,BYTES=12
         FIELD NAME=(RK,SEQ,U),BYTES=4,START=1,TYPE=C
"""
PSB = """         PCB   TYPE=DB,DBDNAME=HDB,PROCOPT=A,KEYLEN=4
         SENSEG NAME=ROOT,PARENT=0
         PSBGEN LANG=COBOL,PSBNAME=HPSB
"""


class Randomizer(unittest.TestCase):
    def setUp(self) -> None:
        self.lib = library()
        if self.lib.abi_version() < 15:
            self.skipTest(f"SKIPPED: the library has C ABI {self.lib.abi_version()}; OLVHASH1 needs 15")
        self.dir = tempfile.mkdtemp(prefix="oliviadb-dli-py-rm-")
        self.addCleanup(shutil.rmtree, self.dir, True)

    def insert(self, sys_: dli.System, key: bytes) -> str:
        """ISRT of a root: its status, or why the program could not be scheduled."""
        try:
            p = sys_.schedule("HPSB", dli.Runtime.ASCII_BE)
        except dli.LibraryError as e:
            return str(e)
        try:
            return str(p.call(1, "ISRT", bytearray(key + b"DATADATA"), [dli.Ssa("ROOT").build()]))
        finally:
            p.abort()

    def test_an_unregistered_module_is_refused_naming_it(self) -> None:
        with self.lib.open(self.dir) as sys_:
            sys_.define(DBD)
            sys_.define(PSB)
            got = self.insert(sys_, b"K001")
            self.assertNotEqual(got, "  ", "the root is not placed with another module")
            why = str(self.lib._error("")) if len(got) == 2 else got
            self.assertIn("DFSHDC40", why)

    def test_olvhash1_under_star_serves_every_module(self) -> None:
        with self.lib.open(self.dir) as sys_:
            sys_.define(DBD)
            sys_.define(PSB)
            sys_.register_olvhash1("*")
            p = sys_.schedule("HPSB", dli.Runtime.ASCII_BE)
            self.assertTrue(p.call(1, "ISRT", bytearray(b"K001DATADATA"), [dli.Ssa("ROOT").build()]).blank)
            io = bytearray(12)
            q = dli.Ssa("ROOT").qual("RK", "=", b"K001").build()
            self.assertTrue(p.call(1, "GU", io, [q]).blank)
            self.assertEqual(bytes(io), b"K001DATADATA")
            p.terminate()

    def test_olvhash1_under_the_module_name(self) -> None:
        with self.lib.open(self.dir) as sys_:
            sys_.define(DBD)
            sys_.define(PSB)
            sys_.register_olvhash1("DFSHDC40")
            self.assertEqual(self.insert(sys_, b"K002"), "  ")


if __name__ == "__main__":
    unittest.main()
