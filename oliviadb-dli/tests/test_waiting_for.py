# SPDX-License-Identifier: Apache-2.0
"""LockWaitError.holders and Program.waiting_for() (C ABI 23): the host of two programs sees a
deadlock that goes through a lock of its own, and resolves it.

Needs the library (OLIVIADB_DLI_LIB or the wheel's copy), else skipped and said so."""

from __future__ import annotations

import shutil
import tempfile
import threading
import unittest

import oliviadb_dli as dli
from test_basic import library

DBD = """         DBD   NAME=CUSTDB,ACCESS=(HIDAM,VSAM)
         SEGM  NAME=CUST,PARENT=0,BYTES=8
         FIELD NAME=(CNO,SEQ,U),BYTES=4,START=1,TYPE=C
"""
PSB = """         PCB   TYPE=DB,DBDNAME=CUSTDB,PROCOPT=A,KEYLEN=4
         SENSEG NAME=CUST,PARENT=0
         PSBGEN LANG=COBOL,PSBNAME=CPSB
"""
ONE = [b"CUST    (CNO     = C001)"]


class WaitingFor(unittest.TestCase):
    def setUp(self) -> None:
        self.lib = library()
        if not self.lib._waiting:
            self.skipTest(f"SKIPPED: {self.lib.path} is older than C ABI 23")
        directory = tempfile.mkdtemp(prefix="oliviadb-dli-py-")
        self.addCleanup(shutil.rmtree, directory, True)
        self.system = self.lib.open(directory)
        self.addCleanup(self.system.close)
        self.system.define(DBD)
        self.system.define(PSB)
        load = self.schedule()
        load.call(1, "ISRT", bytearray(b"C001AAAA"), [b"CUST     "])
        load.terminate()

    def schedule(self, owner: object = None) -> dli.Program:
        return self.system.schedule("CPSB", dli.Runtime.ASCII_BE, owner=owner)

    def refused(self, program: dli.Program, func: str = "GHU") -> dli.LockWaitError:
        with self.assertRaises(dli.LockWaitError) as caught:
            program.call(1, func, bytearray(8), ONE)
        return caught.exception

    def test_a_cycle_through_a_lock_of_the_host(self) -> None:
        a, b = self.schedule(owner="A"), self.schedule(owner="B")
        order_77 = threading.Lock()
        io = bytearray(8)
        a.call(1, "GHU", io, ONE)
        a.call(1, "REPL", io)
        # B holds order 77 in the host and asks for the customer A changed.
        order_77.acquire()
        self.assertEqual(self.refused(b).holders, ["A"])
        self.assertEqual(a.waiting_for(), [])
        # A asks for order 77: the host finds B holding it and B waiting, through DL/I, for A.
        self.assertFalse(order_77.acquire(blocking=False))
        self.assertIn("A", b.waiting_for())
        b.abort()
        order_77.release()
        self.assertTrue(order_77.acquire(blocking=False))
        a.terminate()

    def test_holders_change_and_end_during_the_wait(self) -> None:
        a, b, c = self.schedule(), self.schedule("B"), self.schedule()
        a.call(1, "GU", bytearray(8), ONE)
        b.call(1, "GU", bytearray(8), ONE)
        self.assertCountEqual(self.refused(c).holders, [a, "B"])
        b.terminate()
        self.assertEqual(c.waiting_for(), [a])
        # A program the host drops backs out, as before: it is not kept alive to be named.
        del a
        self.assertEqual(c.waiting_for(), [])
        c.call(1, "GHU", bytearray(8), ONE)
        c.terminate()

    def test_a_deadlock_of_dli_programs_alone_still_ends_u0777(self) -> None:
        load = self.schedule()
        load.call(1, "ISRT", bytearray(b"C002BBBB"), [b"CUST     "])
        load.terminate()
        a, b = self.schedule("A"), self.schedule("B")
        two = [b"CUST    (CNO     = C002)"]
        # Each changes its customer: the lock then stays until the sync point.
        for program, ssas in ((a, ONE), (b, two)):
            io = bytearray(8)
            program.call(1, "GHU", io, ssas)
            program.call(1, "REPL", io[:4] + bytearray(b"NEW "))
        with self.assertRaises(dli.LockWaitError):
            a.call(1, "GHU", bytearray(8), two)
        with self.assertRaises(dli.AbendError) as caught:
            b.call(1, "GHU", bytearray(8), ONE)
        self.assertEqual(caught.exception.code, "U0777")
        b.abort()
        a.abort()

    def test_unknown_holders_are_an_error_never_an_empty_list(self) -> None:
        a, b = self.schedule(), self.schedule()
        a.call(1, "GHU", bytearray(8), ONE)
        self.lib._waiting = False  # as with a library older than C ABI 23
        error = self.refused(b)
        with self.assertRaisesRegex(dli.LibraryError, "C ABI 23"):
            error.holders  # noqa: B018
        with self.assertRaisesRegex(dli.LibraryError, "C ABI 23"):
            b.waiting_for()
        a.abort()
        b.abort()


if __name__ == "__main__":
    unittest.main()
