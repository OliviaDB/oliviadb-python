# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#1053: a damaged store and a missing scope are errors of their own type. The texts
are the library's: ``corruption: <dir>: CURRENT is missing`` (a store that holds files but lost
``CURRENT``) and ``... needs the write scope (oliviadb.write) (403)`` of a DL/I server, which since
0.6.13 wants ``read`` for every PSB and ``write`` for one with PROCOPT A, I, R, D or L.

The server test needs OLIVIADB_SERVER_BIN and a library with client mode."""

from __future__ import annotations

import hashlib
import json
import os
import pathlib
import shutil
import socket
import subprocess
import tempfile
import time
import unittest

import oliviadb_dli as dli
from test_basic import DBD, FIXTURES, PSBL, library


class DamagedStore(unittest.TestCase):
    def test_a_store_without_current_is_store_damaged(self) -> None:
        lib = library()
        root = tempfile.mkdtemp(prefix="oliviadb-dli-err-")
        self.addCleanup(shutil.rmtree, root, True)
        with lib.open(root) as system:
            system.define(DBD)
            system.define(PSBL)
            system.schedule("LOADPSB", dli.Runtime.ASCII_BE).terminate()
        os.remove(pathlib.Path(root, "CURRENT"))
        with self.assertRaises(dli.StoreDamagedError) as caught:
            lib.open(root)
        self.assertIsInstance(caught.exception, dli.LibraryError)
        self.assertIsNone(caught.exception.status)
        self.assertIn("CURRENT", str(caught.exception))
        path = caught.exception.path
        assert path is not None
        self.assertEqual(os.path.realpath(path), os.path.realpath(root))

    def test_another_error_of_the_library_is_not(self) -> None:
        lib = library()
        root = tempfile.mkdtemp(prefix="oliviadb-dli-err-")
        self.addCleanup(shutil.rmtree, root, True)
        with lib.open(root) as system, self.assertRaises(dli.LibraryError) as caught:
            system.define("NOT A DEFINITION")
        self.assertIs(type(caught.exception), dli.LibraryError)
        self.assertIsNone(caught.exception.status)


class MissingScope(unittest.TestCase):
    def test_a_key_without_the_scope_is_forbidden_with_it(self) -> None:
        lib = library()
        binary = os.environ.get("OLIVIADB_SERVER_BIN")
        openssl = shutil.which("openssl")
        if not binary or not openssl:
            raise unittest.SkipTest("SKIPPED: OLIVIADB_SERVER_BIN is not set (a DL/I server)")
        root = pathlib.Path(tempfile.mkdtemp(prefix="oliviadb-dli-err-"))
        self.addCleanup(shutil.rmtree, root, True)
        args = "req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 2 -subj /CN=localhost"
        args += " -addext subjectAltName=DNS:localhost,IP:127.0.0.1 -addext basicConstraints=critical,CA:FALSE"
        args += " -keyout key.pem -out cert.pem"
        subprocess.run([openssl, *args.split()], cwd=root, check=True, capture_output=True, timeout=60)
        shutil.copytree(FIXTURES, root / "dli")
        ports = []
        for _ in range(2):
            with socket.socket() as s:
                s.bind(("127.0.0.1", 0))
                ports.append(s.getsockname()[1])
        keys = [
            {"sha256": hashlib.sha256(k.encode()).hexdigest(), "tenant": "t", "principal": "app", "scopes": scopes}
            for k, scopes in (("k-read", ["read"]), ("k-write", ["write"]))
        ]
        config = {
            "listen": f"127.0.0.1:{ports[0]}",
            "native_listen": f"127.0.0.1:{ports[1]}",
            "dir": "data",
            "tls": {"cert": "cert.pem", "key": "key.pem"},
            "dli": {"store": "dli-store", "library": "dli", "programs": {"grants": {"app": ["READPSB"]}}},
            "api_keys": keys,
        }
        (root / "config.json").write_text(json.dumps(config))
        with open(root / "server.log", "w+") as log:
            server = subprocess.Popen([binary, "--config", "config.json"], cwd=root, stdout=log, stderr=log)
            try:
                for _ in range(300):
                    try:
                        socket.create_connection(("127.0.0.1", ports[1]), timeout=1).close()
                        break
                    except OSError:
                        self.assertIsNone(server.poll(), (root / "server.log").read_text())
                        time.sleep(0.1)
                address, ca = f"127.0.0.1:{ports[1]}", str(root / "cert.pem")
                with self.assertRaises(dli.ForbiddenError) as at_connect:
                    lib.connect(address, key="k-write", ca_file=ca, server_name="localhost")
                self.assertEqual((at_connect.exception.status, at_connect.exception.scope), (403, "oliviadb.read"))
                with lib.connect(address, key="k-read", ca_file=ca, server_name="localhost") as system:
                    system.define(DBD)
                    system.define((FIXTURES / "readpsb.psb").read_text())
                    with self.assertRaises(dli.ForbiddenError) as at_schedule:
                        system.schedule("READPSB", dli.Runtime.ASCII_BE)
                self.assertEqual((at_schedule.exception.status, at_schedule.exception.scope), (403, "oliviadb.write"))
            finally:
                server.terminate()
                server.wait(timeout=30)


if __name__ == "__main__":
    unittest.main()
