# SPDX-License-Identifier: Apache-2.0
"""Against a real oliviadb-server (OLIVIADB_SERVER_URL, OLIVIADB_API_KEY): the StorageBackend protocol's
operations (as crewai 1.15's LanceDB backend defines them: scope prefixes, categories,
metadata filters, min_score, newest first) and CrewAI's Memory over OliviaDB across objects."""

import os
import sys
import unittest
import uuid
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "examples"))
URL = os.environ.get("OLIVIADB_SERVER_URL")


def client():
    from oliviadb import OliviaDbClient

    return OliviaDbClient(URL, api_key=os.environ["OLIVIADB_API_KEY"])


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class Backend(unittest.TestCase):
    def setUp(self):
        from oliviadb_crewai import OliviaDBStorage

        self.s = OliviaDBStorage(client(), root=("crewai-test", uuid.uuid4().hex))

    def rec(self, i, content, scope, cats=(), meta=None, age_days=0):
        from crew_memory import embed
        from crewai.memory.types import MemoryRecord

        t = datetime.now(timezone.utc) - timedelta(days=age_days)
        return MemoryRecord(
            id=f"r{i}",
            content=content,
            scope=scope,
            categories=list(cats),
            metadata=meta or {},
            importance=0.5,
            created_at=t,
            last_accessed=t,
            embedding=embed([content])[0],
        )

    def test_protocol_and_operations(self):
        from crew_memory import embed
        from crewai.memory.storage.backend import StorageBackend

        self.assertIsInstance(self.s, StorageBackend)
        self.s.save(
            [
                self.rec(1, "Acme pays invoices in EUR", "/customers/acme", ["billing"], {"tier": "gold"}, 3),
                self.rec(2, "Acme's office is in Berlin", "/customers/acme", ["contact"], age_days=1),
                self.rec(3, "Globex pays invoices in USD", "/customers/globex", ["billing"]),
                self.rec(4, "Deploy on Fridays is forbidden", "/engineering", ["policy"]),
            ]
        )
        q = embed(["which currency does Acme pay invoices in"])[0]
        hits = self.s.search(q, scope_prefix="/customers/acme", limit=5)
        self.assertEqual(hits[0][0].id, "r1")
        self.assertTrue(all(r.scope.startswith("/customers/acme") for r, _ in hits))
        self.assertEqual([r.id for r, _ in self.s.search(q, categories=["billing"], limit=5)], ["r1", "r3"])
        self.assertEqual([r.id for r, _ in self.s.search(q, metadata_filter={"tier": "gold"})], ["r1"])
        self.assertEqual(self.s.search(q, min_score=1.01), [])
        self.assertEqual(self.s.get_record("r2").content, "Acme's office is in Berlin")
        self.assertIsNone(self.s.get_record("nope"))
        self.assertEqual([r.id for r in self.s.list_records("/customers")], ["r3", "r2", "r1"])  # newest first
        self.assertEqual(self.s.list_scopes("/"), ["/customers", "/engineering"])
        self.assertEqual(self.s.list_scopes("/customers"), ["/customers/acme", "/customers/globex"])
        info = self.s.get_scope_info("/customers")
        self.assertEqual(
            (info.record_count, info.categories, info.child_scopes),
            (3, ["billing", "contact"], ["/customers/acme", "/customers/globex"]),
        )
        self.assertEqual(self.s.list_categories(), {"billing": 2, "contact": 1, "policy": 1})
        self.assertEqual(self.s.count("/customers"), 3)
        r = self.s.get_record("r2")
        r.content = "Acme's office moved to Munich"
        self.s.update(r)
        self.assertEqual(self.s.get_record("r2").content, "Acme's office moved to Munich")
        self.assertEqual(self.s.delete(older_than=datetime.now(timezone.utc) - timedelta(days=2)), 1)  # r1
        self.assertEqual(self.s.delete(record_ids=["r3"]), 1)
        self.s.reset("/customers")
        self.assertEqual(self.s.count(), 1)

    def test_embeddings_of_another_length_are_refused(self):
        # OliviaDB/oliviadb#167: vectors of different lengths were accepted silently.
        from crew_memory import embed
        from oliviadb_crewai import OliviaDBStorage

        self.s.save([self.rec(1, "Acme pays in EUR", "/a")])
        short = self.rec(2, "Globex pays in USD", "/a")
        short.embedding = [0.1, 0.2, 0.3]
        with self.assertRaises(ValueError):
            self.s.save([short])
        with self.assertRaises(ValueError):
            self.s.search([0.1, 0.2, 0.3])
        with self.assertRaises(ValueError):  # another process of the crew learns the length from OliviaDB
            OliviaDBStorage(client(), root=self.s.root).save([short])
        moved = self.rec(1, "Acme pays in EUR", "/b")
        moved.embedding = [0.1, 0.2, 0.3]
        with self.assertRaises(ValueError):  # moving scope with a wrong length must not delete the old record
            self.s.update(moved)
        self.assertEqual(self.s.count(), 1)
        self.assertEqual(self.s.get_record("r1").scope, "/a")
        self.assertEqual(self.s.search(embed(["Acme"])[0])[0][0].id, "r1")
        self.s.reset()  # an empty memory takes any length again
        self.s.save([short])
        self.assertEqual(self.s.count(), 1)

    def test_a_record_read_back_keeps_its_embedding(self):
        # OliviaDB/oliviadb#385: CrewAI's Memory.update() writes back a record it read; with no
        # embedding the server dropped the vector and similarity search found nothing.
        from crew_memory import embed

        r = self.rec(1, "Acme prefers invoices in EUR", "/c")
        self.s.save([r])
        back = self.s.get_record("r1")
        self.assertEqual(back.embedding, r.embedding)
        back.importance = 0.9
        self.s.update(back)
        q = embed(["Acme prefers invoices in EUR"])[0]
        self.assertEqual([x.id for x, _ in self.s.search(q)], ["r1"])
        self.assertEqual(self.s.search(q)[0][0].importance, 0.9)

    def test_scores_are_on_crewais_scale(self):
        # OliviaDB/oliviadb#396: crewai 1.15's LanceDBStorage returns 1 / (1 + squared L2
        # distance): for unit vectors 1.0 (same), 1/3 (orthogonal), 0.2 (opposite).
        from crewai.memory.types import MemoryRecord

        self.s.save(
            [
                MemoryRecord(id="same", content="same", embedding=[1.0, 0.0, 0.0]),
                MemoryRecord(id="orth", content="orth", embedding=[0.0, 1.0, 0.0]),
            ]
        )
        got = {r.id: round(s, 3) for r, s in self.s.search([1.0, 0.0, 0.0])}
        self.assertEqual(got, {"same": 1.0, "orth": 0.333})

    def test_a_reset_by_another_object_is_followed(self):
        # OliviaDB/oliviadb#396: the cached vector length must not outlive another object's reset.
        from crewai.memory.types import MemoryRecord
        from oliviadb_crewai import OliviaDBStorage

        b = OliviaDBStorage(client(), root=self.s.root)
        self.s.save([MemoryRecord(content="x", embedding=[1.0] * 4)])
        b.search([1.0] * 4)
        self.s.reset()
        self.s.save([MemoryRecord(content="y", embedding=[1.0] * 3)])
        b.search([1.0] * 3)  # no ValueError

    def test_more_than_a_page_of_scopes_and_records(self):
        # More scopes and records than a page of the server holds (1000, spec server-limits.md 9).
        from crew_memory import embed

        n = 1100
        self.s.save([self.rec(i, f"note {i} about trains", f"/many/s{i:04}") for i in range(n)])
        self.assertEqual(self.s.list_scopes("/many"), [f"/many/s{i:04}" for i in range(n)])
        self.assertEqual(self.s.count("/many"), n)
        hits = self.s.search(embed(["trains"])[0], scope_prefix="/many", limit=n)
        self.assertEqual(sorted(r.id for r, _ in hits), sorted(f"r{i}" for i in range(n)))


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class CrewMemory(unittest.TestCase):
    def test_memory_over_oliviadb(self):
        from crew_memory import memory

        root = ("crewai-ex", uuid.uuid4().hex)
        m = memory(client(), root)
        m.remember(
            "The customer Acme prefers invoices in EUR.",
            scope="/customers/acme",
            categories=["billing"],
            importance=0.8,
        )
        m.remember("The build server is named Hopper.", scope="/engineering", categories=["infra"], importance=0.4)
        m2 = memory(client(), root)  # another process of the crew
        hits = m2.recall("which currency for Acme invoices", depth="shallow", limit=1)
        self.assertEqual(hits[0].record.content, "The customer Acme prefers invoices in EUR.")
        self.assertEqual(m2.forget(scope="/engineering"), 1)
        self.assertEqual([h.record.scope for h in m2.recall("build server", depth="shallow")], ["/customers/acme"])


class EmptyScopeLevel(unittest.TestCase):
    def test_an_empty_level_of_a_scope_is_an_error_never_dropped(self):
        from oliviadb_crewai import OliviaDBStorage

        # No server: the refusal comes before any request.
        storage = OliviaDBStorage(None)
        for scope in ("/teams/", "teams//x", "teams/ /x", "//"):
            with self.assertRaisesRegex(ValueError, "empty level", msg=scope):
                storage.search([1.0], scope_prefix=scope)
        self.assertEqual(storage._prefix("/teams/ann"), ["crewai", "memory", "teams", "ann"])
        self.assertEqual(storage._prefix("/"), ["crewai", "memory"])


if __name__ == "__main__":
    unittest.main()
