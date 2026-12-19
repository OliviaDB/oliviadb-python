# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#620: the aggregates in this Python process through liboliviadb_embedded_ffi
(core ``docs/embedded-aggregates.md``). The expected answers follow from the schema below and the documented
routes (``docs/network-api.md`` of the core repository), as the core's ``oliviadb-embedded-ffi/tests/abi.rs``
states them: a created node is 201 and reads back, a node of another tenant is 404, a field outside the
profile's grant is 403 and is the error the HTTP client raises. Without the library the tests skip; with
OLIVIADB_REQUIRE_EMBEDDED=1 (check.sh, CI) a missing library fails them."""

from __future__ import annotations

import dataclasses
import os
import sys
import unittest
from dataclasses import dataclass
from decimal import Decimal

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from oliviadb import ForbiddenError, NotFoundError, OliviaDbClient, OliviaDbError
from oliviadb.dsl import Db, F, Gettable, ModelType, Path, c_dec, c_str
from oliviadb.embedded import ABI_VERSION, Embedded, EmbeddedClient, EmbeddedError, available

SCHEMA = """schema ledger version 1
aggregate Shelf {
  key id: string(4)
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

    def test_the_abi_version_is_the_one_the_binding_wants(self) -> None:
        self.assertEqual(ABI_VERSION, 1)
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

    def test_the_change_stream_is_not_available(self) -> None:
        c = self.store.fresh_tenant("svc")
        with self.assertRaises(NotImplementedError):
            c.change_stream(["Account/*"])
        with self.assertRaises(NotImplementedError):
            c.request("GET", "/v1/changes?path=Account&from=now")

    def test_client_type(self) -> None:
        self.assertIsInstance(self.store.fresh_tenant("svc"), EmbeddedClient)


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
