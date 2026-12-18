# SPDX-License-Identifier: Apache-2.0
"""IMS operational scenarios (OliviaDB/oliviadb#370) through this package: the scenarios of the
core's tests/c/ops_scenarios.c and its engine tests, at two sizes eight times apart: a load that
looks up the root it inserted and the one before, a walk of every segment, and the delete of a
key range followed by reads and an insert into the gap. Statuses are those of the IBM IMS
Application Programming APIs manual (GU, GN, ISRT, DLET: a deleted segment is not found, GE; GN
ends with GB). Prints one line per scenario and size (run with `-v` or `python -m pytest -s`).

Needs the library (see test_basic.py); skipped without it unless OLIVIADB_REQUIRE_DLI=1."""

from __future__ import annotations

import os
import shutil
import tempfile
import time
import unittest

import oliviadb_dli as dli

DBD = """         DBD   NAME=PARTDB,ACCESS=(HIDAM,VSAM)
         SEGM  NAME=PART,PARENT=0,BYTES=20
         FIELD NAME=(PARTKEY,SEQ,U),BYTES=8,START=1,TYPE=C
         SEGM  NAME=ITEM,PARENT=PART,BYTES=20
         FIELD NAME=(IKEY,SEQ,U),BYTES=8,START=1,TYPE=C
         DBDGEN
         FINISH
         END
"""
PSB = """         PCB   TYPE=DB,DBDNAME=PARTDB,PROCOPT=A,KEYLEN=16
         SENSEG NAME=PART,PARENT=0
         SENSEG NAME=ITEM,PARENT=PART
         PSBGEN LANG=COBOL,PSBNAME=PARTPSB,CMPAT=YES
         END
"""
SIZES = (200, 1600)


def ssa(i: int) -> bytes:
    return dli.Ssa("PART").qual("PARTKEY", "=", f"P{i:07d}".encode()).build()


def io(text: str) -> bytearray:
    return bytearray(text.ljust(20).encode())


class OpsScenarios(unittest.TestCase):
    def setUp(self) -> None:
        try:
            self.lib = dli.Library.load()
        except dli.LoadError as e:
            if os.environ.get("OLIVIADB_REQUIRE_DLI") == "1":
                raise
            raise unittest.SkipTest(f"SKIPPED: no DL/I library ({e})") from e
        self.dir = tempfile.mkdtemp(prefix="oliviadb-dli-py-ops-")
        self.addCleanup(shutil.rmtree, self.dir, True)

    def insert_root(self, p: dli.Program, i: int, items: int) -> None:
        self.assertTrue(p.call(1, "ISRT", io(f"P{i:07d}"), [dli.Ssa("PART").build()]).blank)
        for k in range(items):
            self.assertTrue(p.call(1, "ISRT", io(f"I{k:07d}"), [ssa(i), dli.Ssa("ITEM").build()]).blank)

    def walk(self, p: dli.Program) -> int:
        buf = bytearray(b" " * 64)
        self.assertTrue(p.call(1, "GU", buf, [dli.Ssa("PART").build()]).blank)
        n = 1
        while (st := p.call(1, "GN", buf)) != "GB":
            self.assertTrue(st.blank or st == "GA" or st == "GK", str(st))
            n += 1
        return n

    def test_scenarios(self) -> None:
        with self.lib.open(self.dir, sync=False) as sys_:
            sys_.define(DBD)
            sys_.define(PSB)
            for n in SIZES:
                p = sys_.schedule("PARTPSB", dli.Runtime.ASCII_BE)
                buf = bytearray(b" " * 64)
                t = time.perf_counter()
                for i in range(n):
                    self.insert_root(p, i, 2)
                    if i:
                        self.assertTrue(p.call(1, "GU", buf, [ssa(i - 1)]).blank)
                    self.assertTrue(p.call(1, "GU", buf, [ssa(i)]).blank)
                self.report("load with lookups", n, t)
                t = time.perf_counter()
                self.assertEqual(self.walk(p), 3 * n)
                self.report("walk", n, t)
                t = time.perf_counter()
                lo, hi = n // 4, n // 2
                for i in range(lo, hi):
                    self.assertTrue(p.call(1, "GHU", buf, [ssa(i)]).blank)
                    self.assertTrue(p.call(1, "DLET", buf).blank)
                self.assertEqual(p.call(1, "GU", buf, [ssa(lo)]), "GE")
                self.assertTrue(p.call(1, "GU", buf, [ssa(hi)]).blank)
                self.insert_root(p, lo, 2)
                self.assertTrue(p.call(1, "GU", buf, [ssa(lo)]).blank)
                self.assertEqual(self.walk(p), 3 * (n - (hi - lo) + 1))
                self.report("delete range, gap", n, t)
                while p.call(1, "GU", buf, [dli.Ssa("PART").build()]).blank:
                    self.assertTrue(p.call(1, "GHU", buf, [dli.Ssa("PART").build()]).blank)
                    self.assertTrue(p.call(1, "DLET", buf).blank)
                p.terminate()

    @staticmethod
    def report(name: str, n: int, t: float) -> None:
        print(f"scenario {name:<22} size {n:>5}  time {(time.perf_counter() - t) * 1000:>8.1f} ms")


if __name__ == "__main__":
    unittest.main()
