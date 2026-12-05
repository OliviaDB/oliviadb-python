# SPDX-License-Identifier: Apache-2.0
"""A call site's layout (Program.call_layout, C ABI 16 ``oliviadb_call_layout``; spec
``dli-programs.md`` 3.5, ``schema.md`` 4.1 and 4.2) in process and through a DL/I server: the
layout's number (the same layout, the same number), refusals of a PCB the PSB does not have and
of a segment the database does not have, the writes after it, and (through the server, read
with the admin API) the registry keeping the source's text under its SHA-256 (FIPS 180-4).

Needs the library (OLIVIADB_DLI_LIB or the wheel's copy); the client-mode test needs the test
server (tools/test-server.sh). Skipped, said so, unless OLIVIADB_REQUIRE_DLI=1."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import ssl
import tempfile
import unittest
import urllib.request

import oliviadb_dli as dli
from test_basic import DBD, PSBA, library

# Segment CUST of tools/dli/bankdb.dbd (20 bytes) in spec schema.md 4.1's canonical form: keys
# sorted, no insignificant white space. Its SHA-256 is the layout's id (4.2).
CANONICAL = (
    '{"fields":['
    '{"encoding":"char(819)","length":6,"name":"CUSTNO","number":1,"offset":0},'
    '{"encoding":"char(819)","length":14,"name":"REST","number":2,"offset":6}],'
    '"length":20,"node_type":"CUST","variants":[]}'
)
TEXT = "       01 CUST-REC.\n          05 CUSTNO PIC X(6).\n          05 REST   PIC X(14).\n"
SOURCE = {"kind": "copybook", "name": "PYCALLST", "text": TEXT}
LAYOUT = CANONICAL.replace(',"variants"', ',"source":' + json.dumps(SOURCE) + ',"variants"')
NOSEG = '{"fields":[],"length":4,"node_type":"NOSUCH","variants":[]}'


class CallLayout(unittest.TestCase):
    def setUp(self) -> None:
        self.lib = library()
        self.dir = tempfile.mkdtemp(prefix="oliviadb-dli-py-layout-")
        self.addCleanup(shutil.rmtree, self.dir, True)

    def calls(self, sys_: dli.System) -> None:
        sys_.define(DBD)
        sys_.define(PSBA)
        prog = sys_.schedule("READPSB", dli.Runtime.ASCII_BE)
        n = prog.call_layout(1, LAYOUT)
        self.assertGreaterEqual(n, 1)
        with self.assertRaisesRegex(dli.LibraryError, "PCB"):
            prog.call_layout(2, LAYOUT)
        with self.assertRaises(dli.LibraryError):
            prog.call_layout(1, NOSEG)
        self.assertTrue(prog.call(1, "ISRT", bytearray(b"P00001ONE           "), [b"CUST     "]).blank)
        self.assertEqual(prog.call_layout(1, LAYOUT), n, "the same layout, the same number")
        self.assertTrue(prog.call(1, "ISRT", bytearray(b"P00002TWO           "), [b"CUST     "]).blank)
        prog.terminate()

    def test_in_process(self) -> None:
        with self.lib.open(os.path.join(self.dir, "store")) as sys_:
            self.calls(sys_)

    def test_through_a_server(self) -> None:
        addr = os.environ.get("OLIVIADB_DLI_TEST_SERVER")
        if not addr:
            if os.environ.get("OLIVIADB_REQUIRE_DLI") == "1":
                self.fail("OLIVIADB_REQUIRE_DLI=1 but OLIVIADB_DLI_TEST_SERVER is not set")
            self.skipTest("SKIPPED: OLIVIADB_DLI_TEST_SERVER is not set (a DL/I server)")
        key, ca = os.environ["OLIVIADB_API_KEY"], os.environ.get("OLIVIADB_CA_FILE")
        with self.lib.connect(addr, key=key, ca_file=ca, server_name="localhost") as sys_:
            self.calls(sys_)
        # GET /v1/admin/layouts/{id} (spec openapi): the layout with its source and text.
        lid = "sha256:" + hashlib.sha256(CANONICAL.encode()).hexdigest()
        req = urllib.request.Request(
            os.environ["OLIVIADB_SERVER_URL"] + "/v1/admin/layouts/" + lid,
            headers={"Authorization": "Token " + os.environ["OLIVIADB_ADMIN_KEY"]},
        )
        ctx = ssl.create_default_context(cafile=ca) if ca else None
        with urllib.request.urlopen(req, context=ctx) as r:
            got = json.load(r)
        src = [s for s in got["sources"] if s["name"] == "PYCALLST"]
        self.assertEqual(len(src), 1, got)
        self.assertEqual(src[0]["kind"], "copybook")
        self.assertEqual(src[0]["digest"], "sha256:" + hashlib.sha256(TEXT.encode()).hexdigest())
        self.assertEqual(src[0]["text"], TEXT)


if __name__ == "__main__":
    unittest.main()
