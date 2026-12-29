# SPDX-License-Identifier: Apache-2.0
"""The scenario of the core's C ABI test tests/c/basic.c through this package, with the same
statuses and bytes: load a HIDAM database, LC for a root out of sequence (Messages and Codes,
Volume 4, "LC"), GU with a qualified SSA and its key feedback, GNP, a packed field compared
byte by byte (System Utilities, "FIELD statement", TYPE=), GN, GE and AC.

Needs the library: OLIVIADB_DLI_LIB names it, or the installed wheel carries it. Without it the
tests are skipped, said so, unless OLIVIADB_REQUIRE_DLI=1."""

from __future__ import annotations

import os
import pathlib
import shutil
import subprocess
import sys
import tempfile
import unittest

import oliviadb_dli as dli

# The definitions, also the DL/I library the test server serves (tools/test-server.sh).
FIXTURES = pathlib.Path(__file__).resolve().parents[2] / "tools" / "dli"

DBD = (FIXTURES / "bankdb.dbd").read_text()
PSBL = (FIXTURES / "loadpsb.psb").read_text()
PSBA = (FIXTURES / "readpsb.psb").read_text()


def library() -> dli.Library:
    try:
        return dli.Library.load()
    except dli.LoadError as e:
        if os.environ.get("OLIVIADB_REQUIRE_DLI") == "1":
            raise
        raise unittest.SkipTest(f"SKIPPED: no DL/I library ({e})") from e


class BasicScenario(unittest.TestCase):
    def setUp(self) -> None:
        self.lib = library()
        self.dir = tempfile.mkdtemp(prefix="oliviadb-dli-py-")
        self.addCleanup(shutil.rmtree, self.dir, True)

    def test_basic_scenario(self) -> None:
        self.assertGreaterEqual(self.lib.abi_version(), 13)
        with self.lib.open(self.dir) as sys_:
            self.scenario(sys_)

    def test_basic_scenario_through_a_server(self) -> None:
        """Client mode (C ABI 14): the same scenario through a DL/I server (the test server's dli
        section serves tools/dli to principal sdk-agent; tools/test-server.sh exports
        OLIVIADB_DLI_TEST_SERVER). A different source of BANKDB is refused, as is a local engine
        function."""
        addr = os.environ.get("OLIVIADB_DLI_TEST_SERVER")
        if not addr:
            if os.environ.get("OLIVIADB_REQUIRE_DLI") == "1":
                self.fail("OLIVIADB_REQUIRE_DLI=1 but OLIVIADB_DLI_TEST_SERVER is not set")
            self.skipTest("SKIPPED: OLIVIADB_DLI_TEST_SERVER is not set (a DL/I server)")
        key, ca = os.environ["OLIVIADB_API_KEY"], os.environ.get("OLIVIADB_CA_FILE")
        with self.lib.connect(addr, key=key, ca_file=ca, server_name="localhost") as sys_:
            self.assertTrue(sys_.is_remote())
            self.scenario(sys_)
            if self.lib.abi_version() >= 24:
                # A commit point that changed data, asked about by its program, also once ended.
                p = sys_.schedule("LOADPSB", dli.Runtime.ASCII_BE)
                self.assertTrue(p.call(1, "ISRT", bytearray(b"C00009OUTCOME   XXXX"), [dli.Ssa("CUST").build()]).blank)
                p.terminate()
                self.assertTrue(p.outcome())
            with self.assertRaisesRegex(dli.LibraryError, "BANKDB"):
                sys_.define(DBD.replace("BYTES=20", "BYTES=24"))
            with self.assertRaisesRegex(dli.LibraryError, "client mode"):
                sys_.map_database("BANKDB", "/tmp/x")

    def scenario(self, sys_: dli.System) -> None:
        sys_.define(DBD)
        sys_.define(PSBL)
        sys_.define(PSBA)
        p = sys_.schedule("LOADPSB", dli.Runtime.ASCII_BE)
        self.assertEqual(p.pcb_count(), 2)
        self.assertEqual(p.pcb(1).dbd_name, b"BANKDB  ", "PCB DBD name at program start")
        cust, acct = dli.Ssa("CUST").build(), dli.Ssa("ACCT").build()
        custs = [b"C00001ALPHA     XXXX", b"C00002BRAVO     XXXX", b"C00003CHARLIE   XXXX"]
        for c in custs:
            self.assertEqual(p.call(1, "ISRT", bytearray(c), [cust]), "  ", "load customer")
            for a in range(2):
                seg = bytearray(b"A00" + bytes([ord("1") + a]) + b"\x00\x01\x23\x4c    ")
                self.assertTrue(p.call(1, "ISRT", seg, [acct]).blank, "load account")
        self.assertEqual(p.call(1, "ISRT", bytearray(custs[1]), [cust]), "LC")
        p.terminate()

        p = sys_.schedule("READPSB", dli.Runtime.ASCII_BE)
        io = bytearray(b" " * 64)
        q = dli.Ssa("CUST").qual("CUSTNO", "=", b"C00002").build()
        self.assertEqual(q, b"CUST    (CUSTNO   =C00002)")
        self.assertTrue(p.call(1, "GU", io, [q]).blank)
        self.assertEqual(io[:11], b"C00002BRAVO")
        pcb = p.pcb(1)
        self.assertEqual(pcb.key_feedback[:6], b"C00002", "key feedback")
        self.assertEqual(pcb.level, b"01")
        self.assertEqual(pcb.segment_name, b"CUST    ")

        self.assertTrue(p.call(1, "GNP", io).blank)
        self.assertEqual(io[:4], b"A001")
        pcb = p.pcb(1)
        self.assertEqual(pcb.key_feedback, b"C00002A001")
        self.assertEqual(pcb.key_feedback_len, 10)
        self.assertEqual(pcb.bytes[31], 10, "key feedback length, a big-endian fullword")

        # A packed field is compared byte by byte: +1234 with sign F does not equal the
        # stored +1234 with sign C; with sign C it does.
        qp = dli.Ssa("CUST").qual("CUSTNO", "=", b"C00003").build()
        qf = dli.Ssa("ACCT").qual("BAL", "=", b"\x00\x01\x23\x4f").build()
        self.assertEqual(p.call(1, "GU", io, [qp, qf]), "GE")
        qc = dli.Ssa("ACCT").qual("BAL", "=", b"\x00\x01\x23\x4c").build()
        self.assertTrue(p.call(1, "GU", io, [qp, qc]).blank)
        self.assertEqual(p.pcb(1).key_feedback, b"C00003A001")

        self.assertTrue(p.call(1, "GN", io).blank)
        self.assertEqual(io[:4], b"A002")

        nf = dli.Ssa("CUST").qual("CUSTNO", "=", b"C00009").build()
        self.assertEqual(p.call(1, "GU", io, [nf]), "GE")
        self.assertEqual(p.call(1, "GU", io, [dli.Ssa("NOSUCH").build()]), "AC")
        self.assertEqual(p.pcb(1).status, b"AC", "status in the PCB")
        p.abort()

    def test_commit_at_terminate_not_at_abort(self) -> None:
        with self.lib.open(self.dir) as sys_:
            sys_.define(DBD)
            sys_.define(PSBA)
            cust = dli.Ssa("CUST").build()
            p = sys_.schedule("READPSB", dli.Runtime.ASCII_BE)
            self.assertTrue(p.call(1, "ISRT", bytearray(b"C00001ALPHA     XXXX"), [cust]).blank)
            p.terminate()
            p = sys_.schedule("READPSB", dli.Runtime.ASCII_BE)
            self.assertTrue(p.call(1, "ISRT", bytearray(b"C00002BRAVO     XXXX"), [cust]).blank)
            p.abort()
            p = sys_.schedule("READPSB", dli.Runtime.ASCII_BE)
            io = bytearray(20)
            self.assertTrue(p.call(1, "GN", io, [cust]).blank)
            self.assertEqual(io, b"C00001ALPHA     XXXX")
            # Only the committed root: an unqualified GN reaches the end of the database, GB
            # (Messages and Codes, Volume 4, IMS 15.5, "GB", page 156).
            self.assertEqual(p.call(1, "GN", io), "GB")
            p.terminate()

    def test_errors(self) -> None:
        with self.lib.open(self.dir) as sys_:
            with self.assertRaises(dli.LibraryError):
                sys_.define("         NOT A STATEMENT\n")
            with self.assertRaises(dli.LibraryError):
                sys_.schedule("NOSUCH", dli.Runtime.ASCII_BE)
            sys_.define(DBD)
            sys_.define(PSBA)
            p = sys_.schedule("READPSB", dli.Runtime.ASCII_BE)
            with self.assertRaises(dli.ArgumentError):
                p.call(5, "GU", bytearray(20))
            with self.assertRaises(dli.ArgumentError):
                p.call(1, "TOOLONG", bytearray(20))
            p.abort()
            e = sys_.schedule("READPSB", dli.Runtime.EBCDIC)
            with self.assertRaises(dli.ArgumentError):
                e.call(1, "GU", bytearray(20))
            e.abort()
        with self.assertRaises(dli.LoadError):
            dli.Library("/nonexistent/liboliviadb_dli.so")


class SsaForms(unittest.TestCase):
    def test_forms(self) -> None:
        self.assertEqual(dli.Ssa("PART").build(), b"PART     ")
        self.assertEqual(dli.Ssa("PART").command_codes("D").build(), b"PART    *D ")
        self.assertEqual(
            dli.Ssa("A").qual("F", "<", b"1").and_("G", "¬=", b"2").independent_and("H", "NE", b"3").build(),
            b"A       (F        <1*G       \xac=2#H       NE3)",
        )
        for bad in (
            dli.Ssa("TOOLONGNAME"),
            dli.Ssa("A").qual("F", "==", b"1"),
            dli.Ssa("A").command_codes("d"),
            dli.Ssa("A").and_("F", "=", b"1"),
        ):
            with self.assertRaises(dli.ArgumentError):
                bad.build()


class Bundled(unittest.TestCase):
    """The wheel's copy (oliviadb_dli/lib/): a Python without OLIVIADB_DLI_LIB loads it.
    check.sh puts the library there and sets OLIVIADB_REQUIRE_BUNDLED=1."""

    def test_the_packages_copy_is_loaded(self) -> None:
        pkg = pathlib.Path(dli.__file__).parent
        bundled = pkg / "lib" / dli.library_file_name()
        if not bundled.is_file():
            if os.environ.get("OLIVIADB_REQUIRE_BUNDLED") == "1":
                self.fail(f"OLIVIADB_REQUIRE_BUNDLED=1 but there is no {bundled}")
            raise unittest.SkipTest(f"SKIPPED: no {bundled}")
        env = {k: v for k, v in os.environ.items() if k != "OLIVIADB_DLI_LIB"}
        code = "import oliviadb_dli as d; lib = d.Library.load(); print(lib.path, lib.abi_version())"
        out = subprocess.run([sys.executable, "-c", code], env=env, capture_output=True, text=True, check=True)
        path, abi = out.stdout.split()
        self.assertEqual(pathlib.Path(path), bundled)
        self.assertGreaterEqual(int(abi), 13)


class SharedSystem(unittest.TestCase):
    """One system shared by threads (``oliviadb_dli.h``, "Online use": one system serves several
    scheduled programs from several host threads; a program is used by one thread at a time).
    Each thread schedules programs of its own and inserts roots of its own; a call that needs a
    lock another program holds raises LockWaitError (nothing done) and is made again. Afterwards
    every root is there, once, with its bytes."""

    def test_one_system_serves_programs_on_many_threads(self) -> None:
        import threading

        lib = library()
        d = tempfile.mkdtemp(prefix="oliviadb-dli-py-")
        self.addCleanup(shutil.rmtree, d, True)
        threads, roots = 6, 10
        cust = dli.Ssa("CUST").build()

        def root(t: int, r: int) -> bytes:
            return f"C{t}{r:04d}T{t}R{r:<7d}XXXX".encode()

        errors: list[BaseException] = []
        with lib.open(d) as sys_:
            sys_.define(DBD)
            sys_.define(PSBA)

            def work(t: int) -> None:
                try:
                    for r in range(roots):
                        p = sys_.schedule("READPSB", dli.Runtime.ASCII_BE)
                        while True:
                            try:
                                st = p.call(1, "ISRT", bytearray(root(t, r)), [cust])
                                break
                            except dli.LockWaitError:
                                continue
                        assert st.blank, st
                        p.terminate()
                except BaseException as e:  # reported by the main thread
                    errors.append(e)

            ts = [threading.Thread(target=work, args=(t,)) for t in range(threads)]
            for t in ts:
                t.start()
            for t in ts:
                t.join(120)
                self.assertFalse(t.is_alive(), "a thread did not finish within 120 s")
            self.assertEqual(errors, [])
            p = sys_.schedule("READPSB", dli.Runtime.ASCII_BE)
            io = bytearray(20)
            seen = []
            while True:
                st = p.call(1, "GN", io, [cust])
                if st == "GB":
                    break
                self.assertTrue(st.blank, st)
                seen.append(bytes(io))
            p.terminate()
        want = sorted(root(t, r) for t in range(threads) for r in range(roots))
        self.assertEqual(seen, want, "the roots in key order, each once")


if __name__ == "__main__":
    unittest.main()
