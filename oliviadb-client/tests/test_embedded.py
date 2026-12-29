# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#620: the aggregates in this Python process through liboliviadb_embedded_ffi
(core ``docs/embedded-aggregates.md``). The expected answers follow from the schema below and the documented
routes (``docs/network-api.md`` of the core repository), as the core's ``oliviadb-embedded-ffi/tests/abi.rs``
states them: a created node is 201 and reads back, a node of another tenant is 404, a field outside the
profile's grant is 403 and is the error the HTTP client raises. Without the library the tests skip; with
OLIVIADB_REQUIRE_EMBEDDED=1 (check.sh, CI) a missing library fails them."""

from __future__ import annotations

import dataclasses
import multiprocessing
import os
import subprocess
import sys
import tempfile
import threading
import unittest
import warnings
from dataclasses import dataclass
from decimal import Decimal

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from oliviadb import ForbiddenError, NotFoundError, OliviaDbClient, OliviaDbError
from oliviadb.dsl import Db, F, Gettable, ModelType, Path, c_dec, c_str
from oliviadb.embedded import ABI_VERSION, Embedded, EmbeddedClient, EmbeddedError, available

SCHEMA = """schema ledger version 1
aggregate Shelf {
  key id: string(8)
  1 count: int32
  2 label: string(20)
  3 note: string(20)
}
aggregate Account {
  key id: string(4)
  1 balance: decimal(9,2)
  2 owner: string(20)
}
profile svc for service "svc" {
  txn scope cross
  get Shelf/{id}
  insert Shelf
  update Shelf/{id} fields(count, label)
  list Shelf limit 50
  get Account/{id}
  insert Account
  update Account/{id} fields(balance)
  list Account limit 50
  watch Account
}
"""

REQUIRED = os.environ.get("OLIVIADB_REQUIRE_EMBEDDED") == "1"
SKIP = None if REQUIRED or available() else "the embedded library is not found (OLIVIADB_EMBEDDED_LIB)"


@dataclass(frozen=True, kw_only=True)
class Account:
    id: str
    balance: Decimal
    owner: str
    path: str | None = None


ACCOUNT: ModelType[Account] = ModelType(
    tpath="Account",
    layout="sha256:00",
    cls=Account,
    numbered=(),
    key={"id": F("id", c_str)},
    twin=False,
    fields={"balance": F("balance", c_dec), "owner": F("owner", c_str)},
    children={},
    decl={"balance": F("balance", c_dec), "owner": F("owner", c_str)},
    writable=("balance",),
)


class Node(Gettable[Account]):
    pass


@unittest.skipIf(SKIP, SKIP or "")
class EmbeddedTest(unittest.TestCase):
    def setUp(self) -> None:
        self.store = Embedded(SCHEMA)
        self.addCleanup(self.store.close)

    def test_making_a_client_says_nothing_about_an_unencrypted_connection(self) -> None:
        """OliviaDB/oliviadb#980: the requests go to the library in process, not over a network."""
        # Embedded.client() hands itself to EmbeddedClient; the constructor makes no call.
        with self.assertNoLogs("oliviadb", level="WARNING"):
            EmbeddedClient(None, "t1", "app")  # type: ignore[arg-type]

    def test_the_abi_version_is_the_one_the_binding_wants(self) -> None:
        self.assertEqual(ABI_VERSION, 2)
        self.assertTrue(available())

    def test_a_created_node_reads_back_and_tenants_are_apart(self) -> None:
        a, b = self.store.fresh_tenant("svc"), self.store.fresh_tenant("svc")
        self.assertNotEqual(a.tenant, b.tenant)
        self.assertIsInstance(a, OliviaDbClient)
        a.request("POST", "/v1/aggregates/Account/A1", {"fields": {"balance": "10.50", "owner": "Ada"}})
        self.assertEqual(a.request("GET", "/v1/aggregates/Account/A1")["fields"]["balance"], "10.50")
        with self.assertRaises(NotFoundError) as nf:
            b.request("GET", "/v1/aggregates/Account/A1")
        self.assertEqual(nf.exception.status, 404)

    def test_a_refusal_is_the_error_the_http_client_raises(self) -> None:
        c = self.store.fresh_tenant("svc")
        c.request("POST", "/v1/aggregates/Account/A1", {"fields": {"balance": "1.00", "owner": "Ada"}})
        with self.assertRaises(ForbiddenError) as e:
            c.request("PATCH", "/v1/aggregates/Account/A1", {"fields": {"owner": "Bob"}})
        self.assertEqual((e.exception.status, e.exception.problem["status"]), (403, 403))
        status, doc = c.exchange("PATCH", "/v1/aggregates/Account/A1", {"fields": {"owner": "Bob"}})
        self.assertEqual((status, doc["status"]), (403, 403))

    def test_the_typed_db_runs_on_the_embedded_client(self) -> None:
        c = self.store.fresh_tenant("svc")
        self.assertEqual(
            c.load_ndjson('{"op":"insert","path":"Account/B2","fields":{"balance":"3.25","owner":"Bo"}}\n'), 1
        )
        # The model type of generated code names the layout of its schema; a hand-written one names the node's own.
        layout = c.request("GET", "/v1/aggregates/Account/B2")["layout"]
        mt = dataclasses.replace(
            ACCOUNT, layout=layout, numbered=((1, "balance", "decimal(9,2)"), (2, "owner", "string(20)"))
        )
        m = Db(c).get(Node(Path.root("Account").key("B2"), mt))
        self.assertEqual((m.id, m.balance, m.owner), ("B2", Decimal("3.25"), "Bo"))

    def test_a_bad_ndjson_line_and_a_refused_schema_are_embedded_errors(self) -> None:
        c = self.store.fresh_tenant("svc")
        with self.assertRaises(EmbeddedError):
            c.load_ndjson("{not json}\n")
        with self.assertRaises(EmbeddedError) as e:
            Embedded("schema")
        self.assertEqual(e.exception.status, 0)
        self.assertIsInstance(e.exception, OliviaDbError)

    def test_a_closed_store_is_an_error_and_closing_twice_does_nothing(self) -> None:
        store = Embedded(SCHEMA)
        c = store.fresh_tenant("svc")
        store.close()
        store.close()
        with self.assertRaises(EmbeddedError):
            c.request("GET", "/v1/aggregates/Account/A1")
        with self.assertRaises(EmbeddedError):
            store.fresh_tenant("svc")

    def test_with_closes_the_store(self) -> None:
        with Embedded(SCHEMA) as store:
            c = store.client("t1", "svc")
            self.assertEqual((c.tenant, c.principal), ("t1", "svc"))
        with self.assertRaises(EmbeddedError):
            c.request("GET", "/v1/aggregates/Account/A1")

    def test_there_are_no_event_streams_and_changes_answer_one_batch(self) -> None:
        with Embedded(SCHEMA) as store:
            c = store.fresh_tenant("svc")
            with self.assertRaises(NotImplementedError):
                c.change_stream(["Account"])
            batch = c.request("GET", "/v1/changes?path=Account&from=now")
            self.assertEqual(batch["changes"], [])
            self.assertIn("position", batch)

    def test_client_type(self) -> None:
        self.assertIsInstance(self.store.fresh_tenant("svc"), EmbeddedClient)


BODY = {"fields": {"balance": "10.50", "owner": "Ada"}}

# A process that writes transactions of two inserts and prints each acknowledged one, until it is killed.
_WRITER = """
import sys
from oliviadb.embedded import Embedded
db = Embedded.open_at(sys.argv[1], sys.argv[2])
c = db.client("t", "svc")
i = 0
while True:
    ops = [{"op": "insert", "path": f"Shelf/{sys.argv[3]}{i:02d}{h}", "fields": {"count": i, "label": "x", "note": "n"}}
           for h in "ab"]
    c.request("POST", "/v1/txn", {"ops": ops})
    print(i, flush=True)
    i += 1
"""


@unittest.skipIf(SKIP, SKIP or "")
class OnDiskTest(unittest.TestCase):
    """The database on disk (core ``docs/embedded-database.md``)."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dir = os.path.join(self.tmp.name, "db")

    def balance(self, db: Embedded) -> str:
        return db.client("t", "svc").request("GET", "/v1/aggregates/Account/A1")["fields"]["balance"]

    def test_what_is_written_is_there_after_reopening(self) -> None:
        for durability in ("synced", "may_lose_data_on_power_failure"):
            d = os.path.join(self.tmp.name, durability)
            with Embedded.open_at(d, SCHEMA, durability=durability) as db:
                db.client("t", "svc").request("POST", "/v1/aggregates/Account/A1", BODY)
            with Embedded.open_at(d, SCHEMA, mode="open") as db:
                self.assertEqual(self.balance(db), "10.50")

    def test_the_modes_and_their_refusals(self) -> None:
        with self.assertRaisesRegex(EmbeddedError, "there is no database"):
            Embedded.open_at(self.dir, SCHEMA, mode="open")
        Embedded.open_at(self.dir, SCHEMA, mode="create").close()
        with self.assertRaisesRegex(EmbeddedError, "there already"):
            Embedded.open_at(self.dir, SCHEMA, mode="create")
        with self.assertRaisesRegex(ValueError, "open_or_create"):
            Embedded.open_at(self.dir, SCHEMA, mode="append")
        with self.assertRaisesRegex(ValueError, "synced"):
            Embedded.open_at(self.dir, SCHEMA, durability="fast")

    def test_one_holder_at_a_time_and_nothing_after_close(self) -> None:
        db = Embedded.open_at(self.dir, SCHEMA)
        with self.assertRaisesRegex(EmbeddedError, "in use"):
            Embedded.open_at(self.dir, SCHEMA)
        c = db.client("t", "svc")
        db.close()
        db.close()
        with self.assertRaisesRegex(EmbeddedError, "closed"):
            c.request("GET", "/v1/aggregates/Account/A1")
        with self.assertRaisesRegex(EmbeddedError, "closed"):
            db.admin().release_history()

    def test_threads_share_one_database(self) -> None:
        with Embedded.open_at(self.dir, SCHEMA) as db:

            def write(n: int) -> None:
                c = db.client("t", "svc")
                body = {"fields": {"count": 0, "label": "x", "note": "n"}}
                for i in range(20):
                    body["fields"]["count"] = i
                    c.request("POST", f"/v1/aggregates/Shelf/{n}{i:02d}", body)

            threads = [threading.Thread(target=write, args=(n,)) for n in range(4)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(60)
                self.assertFalse(t.is_alive())
            self.assertEqual(db.client("t", "svc").request("GET", "/v1/aggregates/Shelf/319")["fields"]["count"], 19)

    def test_an_administrator_backs_up_and_the_backup_restores(self) -> None:
        backup, restored = os.path.join(self.tmp.name, "backup"), os.path.join(self.tmp.name, "restored")
        with Embedded.open_at(self.dir, SCHEMA) as db:
            db.client("t", "svc").request("POST", "/v1/aggregates/Account/A1", BODY)
            db.admin().backup(backup)
            why = db.admin().release_history()
            self.assertTrue(why is None or isinstance(why, str))
        Embedded.restore_backup(backup, restored)
        with Embedded.open_at(restored, SCHEMA, mode="open") as db:
            self.assertEqual(self.balance(db), "10.50")

    @unittest.skipUnless(hasattr(os, "fork"), "no fork here")
    def test_a_forked_child_is_refused_and_the_parent_goes_on(self) -> None:
        with Embedded.open_at(self.dir, SCHEMA) as db:
            c = db.client("t", "svc")
            c.request("POST", "/v1/aggregates/Account/A1", BODY)
            ctx = multiprocessing.get_context("fork")
            here, there = ctx.Pipe()

            def child() -> None:
                said = []
                for f in (lambda: self.balance(db), lambda: db.admin().release_history()):
                    try:
                        f()
                        said.append("answered")
                    except EmbeddedError as e:
                        said.append(str(e))
                db.close()
                there.send(said)

            with warnings.catch_warnings():
                warnings.simplefilter("ignore", DeprecationWarning)  # fork with threads: what is tested
                p = ctx.Process(target=child)
                p.start()
            try:
                self.assertTrue(here.poll(60), "the child did not answer")
                said = here.recv()
                p.join(60)
                self.assertEqual(p.exitcode, 0)
            finally:
                if p.is_alive():
                    p.kill()
            self.assertEqual(len(said), 2)
            for text in said:
                self.assertIn("made by fork", text)
            self.assertEqual(self.balance(db), "10.50")

    def test_a_killed_process_loses_no_acknowledged_transaction(self) -> None:
        package = os.path.dirname(os.path.dirname(os.path.abspath(sys.modules[Embedded.__module__].__file__ or "")))
        env = dict(os.environ, PYTHONPATH=package)
        total = 0
        for round_, wanted in enumerate((1, 3, 17, 40, 90)):
            tag = "abcde"[round_]
            p = subprocess.Popen(
                [sys.executable, "-c", _WRITER, self.dir, SCHEMA, tag], stdout=subprocess.PIPE, env=env, text=True
            )
            assert p.stdout is not None
            guard = threading.Timer(120, p.kill)  # a writer that hangs ends the read below
            guard.start()
            try:
                acked = [int(p.stdout.readline()) for _ in range(min(wanted, 99))]
                p.kill()  # SIGKILL; TerminateProcess on Windows
                acked += [int(line) for line in p.stdout.read().split("\n")[:-1]]
            finally:
                guard.cancel()
                p.kill()
                p.wait(60)
                p.stdout.close()
            with Embedded.open_at(self.dir, SCHEMA, mode="open") as db:
                c = db.client("t", "svc")

                def there(path: str, c: EmbeddedClient = c) -> bool:
                    status, _ = c.exchange("GET", f"/v1/aggregates/{path}")
                    self.assertIn(status, (200, 404))
                    return status == 200

                for i in acked:
                    self.assertTrue(there(f"Shelf/{tag}{i:02d}a") and there(f"Shelf/{tag}{i:02d}b"), f"lost {i}")
                n = len(acked)
                self.assertEqual(there(f"Shelf/{tag}{n:02d}a"), there(f"Shelf/{tag}{n:02d}b"), "torn")
                total += n
        self.assertGreaterEqual(total, 151)


@unittest.skipIf(REQUIRED, "the library is required here")
class WithoutTheLibraryTest(unittest.TestCase):
    def test_a_missing_library_is_an_embedded_error_that_says_where_to_look(self) -> None:
        import oliviadb.embedded as emb

        old = {k: os.environ.pop(k, None) for k in ("OLIVIADB_EMBEDDED_LIB", "OLIVIADB_EMBEDDED_TARGET")}
        os.environ["OLIVIADB_EMBEDDED_LIB"] = "/nonexistent/liboliviadb_embedded_ffi.so"
        saved, emb._lib = emb._lib, None
        try:
            with self.assertRaises(EmbeddedError) as e:
                Embedded(SCHEMA)
            self.assertIn("/nonexistent/liboliviadb_embedded_ffi.so", str(e.exception))
        finally:
            emb._lib = saved
            os.environ.pop("OLIVIADB_EMBEDDED_LIB", None)
            for k, v in old.items():
                if v is not None:
                    os.environ[k] = v


if __name__ == "__main__":
    unittest.main()
