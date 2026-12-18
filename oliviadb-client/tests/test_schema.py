# SPDX-License-Identifier: Apache-2.0
"""Code-first schemas (oliviadb.schema): classes emit the .olv text, which `oliviadb schema check`
accepts, a server deploys, `oliviadb codegen` turns back into equivalent classes, and whose
incompatible changes are refused. The expected text (fixtures/bank.olv) is the canonical layout of
`oliviadb schema fmt`, written out by hand; the CLI and the server come from OLIVIADB_CLI and
OLIVIADB_SERVER_BIN (tools/test-server.sh sets them); without them the tests that need them are
skipped, or fail with OLIVIADB_REQUIRE_CLI=1."""

from __future__ import annotations

import dataclasses
import datetime
import enum
import importlib
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.request
from dataclasses import dataclass
from decimal import Decimal
from typing import Optional

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from oliviadb import schema as olv

HERE = os.path.dirname(__file__)
CLI = os.environ.get("OLIVIADB_CLI")
SERVER = os.environ.get("OLIVIADB_SERVER_BIN")
REQUIRE = os.environ.get("OLIVIADB_REQUIRE_CLI") == "1"


class Status(enum.Enum):
    open = "O"
    closed = "C"


@olv.aggregate()
@dataclass
class Customer:
    id: str = olv.key("string(12)")
    name: str = olv.field(1, "string(80)", pii="name", label="Full name")
    email: str = olv.field(2, olv.string(120))
    joined: datetime.date = olv.field(3)


@olv.child(Customer, unique=True)
@dataclass
class Account:
    number: str = olv.key(olv.string(20))
    currency: str = olv.field(1, "string(3)")
    balance: Decimal = olv.field(2, olv.decimal(18, 2))
    status: Status = olv.field(3)


@olv.child(Account, duplicate=True)
@dataclass
class Txn:
    posted: datetime.datetime = olv.key(desc=True)
    seq: int = olv.key("int32")
    amount: Decimal = olv.field(1, "decimal(18,2)")


@olv.child(Customer, ordered=True)
@dataclass
class Note:
    text: str = olv.field(1)


def bank(version: int = 1, key: str = "string(12)") -> olv.Schema:
    return olv.Schema(
        "bank",
        version,
        Customer,
        Account,
        Txn,
        Note,
        indexes=[olv.Index("customer_by_email", Customer, ["email"], unique=True)],
        profiles=[
            olv.Profile(
                "app",
                service="bank-app",
                settings=["consistency strong", "txn scope cross max 4 records"],
                grants=[
                    "get Customer/{id}/**",
                    "list Customer limit 100",
                    "insert Customer",
                    "lookup customer_by_email -> Customer",
                ],
            )
        ],
    )


def need(t: unittest.TestCase, path: str | None) -> str:
    if not path:
        if REQUIRE:
            t.fail("OLIVIADB_CLI and OLIVIADB_SERVER_BIN are required (OLIVIADB_REQUIRE_CLI=1)")
        t.skipTest("OLIVIADB_CLI / OLIVIADB_SERVER_BIN not set")
    return path


def run(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(args, capture_output=True, text=True)


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class Emit(unittest.TestCase):
    def test_emits_the_reference_text(self) -> None:
        # The key of Txn is a datetime (timestamp) and an int32: types are inferred or written.
        with open(os.path.join(HERE, "fixtures", "bank.olv"), encoding="utf-8") as f:
            self.assertEqual(bank().olv(), f.read())

    def test_python_dash_m_runs_the_documented_command(self) -> None:
        # Issue 272: with -m the module is __main__ and its Schema is not the class a user's module
        # imports, so every module was answered "no Schema object SCHEMA" (docs/code-first.md).
        src = os.path.join(HERE, "..", "src")
        with tempfile.TemporaryDirectory() as d:
            with open(os.path.join(d, "shelf_models.py"), "w", encoding="utf-8") as f:
                f.write(
                    "from dataclasses import dataclass\n"
                    "from oliviadb import schema as olv\n"
                    "@olv.aggregate()\n@dataclass\nclass Shelf:\n"
                    '    id: str = olv.key("string(8)")\n    label: str = olv.field(1, "string(20)")\n'
                    'SCHEMA = olv.Schema("shelves", 1, Shelf)\n'
                )
            env = {**os.environ, "PYTHONPATH": src}
            r = subprocess.run(
                [sys.executable, "-m", "oliviadb.schema", "shelf_models"],
                cwd=d,
                env=env,
                capture_output=True,
                text=True,
            )
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(
            r.stdout,
            "schema shelves version 1\n\naggregate Shelf {\n  key id: string(8)\n  1 label: string(20)\n}\n",
        )

    def test_optional_fields_in_three_spellings(self) -> None:
        # `optional` in the schema language: docs/schema-language.md, "Optional fields".
        @olv.aggregate()
        @dataclass
        class Person:
            id: str = olv.key("string(12)")
            nick: Optional[str] = olv.field(1, "string(20)")  # noqa: UP045
            age: int | None = olv.field(2)
            note: str = olv.field(3, "text", optional=True, pii="free")
            name: str = olv.field(4, "string(40)")

        text = olv.Schema("p", 1, Person).olv()
        lines = [x.strip() for x in text.splitlines()]
        self.assertIn("1 nick: string(20) optional", lines)
        self.assertIn("2 age: int64 optional", lines)
        self.assertIn("3 note: text optional pii(free)", lines)
        self.assertIn("4 name: string(40)", lines)

    def test_a_key_part_cannot_be_optional(self) -> None:
        @olv.aggregate()
        @dataclass
        class Bad:
            id: str | None = olv.key("string(12)")

        with self.assertRaises(olv.SchemaError):
            olv.Schema("p", 1, Bad).olv()

    def test_unsized_text_needs_a_type_it_cannot_guess(self) -> None:
        @olv.aggregate()
        @dataclass
        class Bad:
            id: str = olv.key("string(4)")
            raw: bytes = olv.field(1)

        with self.assertRaisesRegex(olv.SchemaError, "Bad.raw: give its type"):
            olv.Schema("bad", 1, Bad).olv()

    def test_unmarked_field_is_refused(self) -> None:
        @olv.aggregate()
        @dataclass
        class Bad:
            id: str = olv.key("string(4)")
            x: int = 0

        with self.assertRaisesRegex(olv.SchemaError, "Bad.x"):
            olv.Schema("bad", 1, Bad).olv()


class WithCli(unittest.TestCase):
    def setUp(self) -> None:
        self.cli = need(self, CLI)
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)

    def path(self, name: str) -> str:
        return os.path.join(self.dir.name, name)

    def test_check_and_fmt(self) -> None:
        bank().write(self.path("bank.olv"))
        r = run(self.cli, "schema", "check", self.path("bank.olv"))
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("1 aggregates, 1 indexes, 1 profiles", r.stdout)
        self.assertEqual(run(self.cli, "schema", "fmt", self.path("bank.olv")).stdout, bank().olv())

    def test_round_trip_through_codegen(self) -> None:
        bank().write(self.path("bank.olv"))
        out = self.path("gen")
        r = run(self.cli, "codegen", self.path("bank.olv"), "--lang", "python", "--out", out)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        sys.path.insert(0, out)
        self.addCleanup(sys.path.remove, out)
        self.addCleanup(sys.modules.pop, "bank", None)
        gen = importlib.import_module("bank")
        extra = {"path", "is_tree", "ordinal", "accounts", "txns", "notes"}
        for cls in (Customer, Account, Txn, Note):
            mine = [f.name for f in dataclasses.fields(cls)]
            theirs = [f.name for f in dataclasses.fields(getattr(gen, cls.__name__)) if f.name not in extra]
            self.assertEqual(theirs, mine, cls.__name__)
        self.assertEqual([m.value for m in gen.AccountStatus], ["open", "closed"])

    def test_plan_accepts_compatible_and_refuses_incompatible(self) -> None:
        bank().write(self.path("deployed.olv"))
        code, text = bank(2).plan(self.path("deployed.olv"), oliviadb=self.cli)
        self.assertEqual(code, 0, text)
        self.assertIn("plan accepted", text)
        # Key part id: string(12) -> string(20) is a breaking change.
        text2 = bank(2).olv().replace("key id: string(12)", "key id: string(20)")
        with open(self.path("wide.olv"), "w", encoding="utf-8") as f:
            f.write(text2)
        r = run(self.cli, "schema", "plan", self.path("wide.olv"), "--against", self.path("deployed.olv"))
        self.assertEqual(r.returncode, 2, r.stdout)

    def test_dev_deploy_is_off_by_default_and_refuses_incompatible(self) -> None:
        target = self.path("schema.olv")
        os.environ.pop(olv.DEV_DEPLOY_ENV, None)
        with self.assertRaisesRegex(olv.DeployRefused, "dev auto-deploy is off"):
            bank().deploy_dev(target, oliviadb=self.cli)
        self.assertFalse(os.path.exists(target))
        os.environ[olv.DEV_DEPLOY_ENV] = "1"
        self.addCleanup(os.environ.pop, olv.DEV_DEPLOY_ENV, None)
        self.assertTrue(bank().deploy_dev(target, oliviadb=self.cli))  # first deploy writes
        self.assertFalse(bank().deploy_dev(target, oliviadb=self.cli))  # unchanged: nothing to do
        self.assertTrue(bank(2).deploy_dev(target, oliviadb=self.cli))  # compatible: a version up
        with open(target, encoding="utf-8") as f:
            self.assertIn("version 2", f.read())
        # An incompatible change (key part type) is refused and the file is left as it was.
        with open(target, encoding="utf-8") as f:
            before = f.read()
        broken = olv.Schema("bank", 3)
        broken.olv = lambda: before.replace("version 2", "version 3").replace("string(12)", "string(20)")  # type: ignore[method-assign]
        with self.assertRaisesRegex(olv.DeployRefused, "refused"):
            broken.deploy_dev(target, oliviadb=self.cli)
        with open(target, encoding="utf-8") as f:
            self.assertEqual(f.read(), before)


class WithServer(unittest.TestCase):
    def setUp(self) -> None:
        self.cli = need(self, CLI)
        self.server = need(self, SERVER)
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.procs: list[subprocess.Popen[bytes]] = []
        self.addCleanup(self.stop_all)

    def stop_all(self) -> None:
        for p in self.procs:
            p.terminate()
            p.wait(timeout=30)
            if p.stdout:
                p.stdout.close()

    def start(self, schema_text: str) -> subprocess.Popen[bytes]:
        d = self.dir.name
        with open(os.path.join(d, "schema.olv"), "w", encoding="utf-8") as f:
            f.write(schema_text)
        h = run(self.server, "--hash-key", "k").stdout.strip()
        port = free_port()
        cfg = {
            "listen": f"127.0.0.1:{port}",
            "dir": os.path.join(d, "data"),
            "schema": os.path.join(d, "schema.olv"),
            "api_keys": [
                {"sha256": h, "tenant": "acme", "principal": "bank-app", "profiles": ["read", "memory", "admin"]}
            ],
        }
        with open(os.path.join(d, "c.json"), "w", encoding="utf-8") as f:
            json.dump(cfg, f)
        p = subprocess.Popen(
            [self.server, "--config", os.path.join(d, "c.json")],
            cwd=d,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        self.procs.append(p)
        p.port = port  # type: ignore[attr-defined]
        return p

    def ready(self, p: subprocess.Popen[bytes]) -> bool:
        for _ in range(300):
            if p.poll() is not None:
                return False
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{p.port}/readyz", timeout=1) as r:  # type: ignore[attr-defined]
                    return bool(r.status == 200)
            except OSError:
                time.sleep(0.1)
        return False

    def test_server_deploys_the_emitted_schema_and_refuses_an_incompatible_one(self) -> None:
        p = self.start(bank().olv())
        self.assertTrue(self.ready(p), "server did not start with the emitted schema")
        p.terminate()
        p.wait(timeout=30)
        # The same data directory, key part widened: the server refuses to start.
        q = self.start(bank(2).olv().replace("key id: string(12)", "key id: string(20)"))
        self.assertNotEqual(q.wait(timeout=60), 0)
        out = (q.stdout.read() if q.stdout else b"").decode()  # the process has exited: no wait
        self.assertIn("cannot replace the deployed schema", out)
        # A compatible change (a version up) starts.
        r = self.start(bank(2).olv())
        self.assertTrue(self.ready(r), "server did not start with the compatible schema")


if __name__ == "__main__":
    unittest.main()
