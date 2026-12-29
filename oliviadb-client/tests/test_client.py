# SPDX-License-Identifier: Apache-2.0
"""Against a real oliviadb-server: OLIVIADB_SERVER_URL and OLIVIADB_API_KEY (memory profile) and
OLIVIADB_ADMIN_KEY (admin scope) name a running server; skipped otherwise."""

import os
import sys
import threading
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from oliviadb import OliviaDbClient, OliviaDbError

URL = os.environ.get("OLIVIADB_SERVER_URL")


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class ClientTest(unittest.TestCase):
    def setUp(self):
        self.oliviadb = OliviaDbClient(URL, api_key=os.environ["OLIVIADB_API_KEY"])

    def test_remember_recall_expand_feedback(self):
        self.oliviadb.remember(
            "py",
            "Ann works at Acme.",
            step_id="py-1",
            entities=["Ann"],
            facts=[{"entity": "Ann", "attr": "employer", "value": "Acme"}],
        )
        r = self.oliviadb.recall("Where does Ann work?", budget=300)
        self.assertIn("Acme", r["text"])
        ref = r["items"][0]["ref"]
        self.assertIn("text", self.oliviadb.expand(r["pack"], ref))
        self.oliviadb.feedback(r["pack"], used_refs=[ref], outcome="success")
        self.assertEqual(self.oliviadb.path("ENTITY=Ann")["facts"][0]["value"], "Acme")

    def test_big_transaction_times(self):
        w = self.oliviadb.remember(
            "py",
            "Kai works at Initech.",
            step_id="py-big",
            entities=["Kai"],
            facts=[{"entity": "Kai", "attr": "employer", "value": "Initech"}],
        )
        self.assertIsInstance(w["wts"], str)
        self.assertGreater(int(w["wts"]), 2**53 - 1)
        for min_ts in (w["wts"], int(w["wts"])):
            self.assertIn("Initech", self.oliviadb.recall("Where does Kai work?", budget=300, min_ts=min_ts)["text"])

    def test_state_update_counts_concurrent_increments(self):
        ns = ["py-tally", str(os.getpid())]

        def bump():
            c = OliviaDbClient(URL, api_key=os.environ["OLIVIADB_API_KEY"])
            for _ in range(10):
                c.state_update(ns, "votes", [{"op": "inc", "path": "/yes", "by": 1}])

        ts = [threading.Thread(target=bump) for _ in range(4)]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        r = self.oliviadb.state_update(ns, "votes", [{"op": "merge", "value": {"closed": True}}])
        self.assertEqual(r["value"], {"yes": 40, "closed": True})

    def test_state_delete_of_one_visibility(self):
        ns = ["py-visibility", str(os.getpid())]
        self.oliviadb.state_put(ns, "k", {"of": "me"}, visibility="private")
        self.oliviadb.state_put(ns, "k", {"of": "all"}, visibility="tenant")
        self.assertEqual(self.oliviadb.state_delete(ns, "k", visibility="tenant"), 1)
        kept = self.oliviadb.state_get(ns, "k")
        assert kept is not None
        self.assertEqual(kept["value"], {"of": "me"})

    def test_errors(self):
        with self.assertRaises(OliviaDbError) as e:
            OliviaDbClient(URL, api_key="wrong").recall("x", 100)
        self.assertEqual(e.exception.status, 401)
        self.assertFalse(e.exception.retryable)
        # A key without the admin scope is refused an admin route (when the server was
        # given one: a server with a single key, as a Docker image, has none).
        if os.environ.get("OLIVIADB_API_KEY") != os.environ.get("OLIVIADB_ADMIN_KEY"):
            with self.assertRaises(OliviaDbError) as e:
                self.oliviadb.export_subject("Ann")
            self.assertEqual(e.exception.status, 403)

    def test_operator_routes(self):
        with self.assertRaises(ValueError):
            self.oliviadb.admin_report("unknown")
        key = os.environ.get("OLIVIADB_ADMIN_KEY")
        if not key:
            self.skipTest("OLIVIADB_ADMIN_KEY not set")
        admin = OliviaDbClient(URL, api_key=key)
        self.assertIn("trees", admin.admin_report("stats"))
        self.assertEqual(admin.admin_report("check")["result"], "clean")
        self.assertIsInstance(admin.admin_layouts()["layouts"], list)
        if key != os.environ["OLIVIADB_API_KEY"]:
            for call in (
                lambda: self.oliviadb.agg_erase_subject("Shelf", "S1"),
                self.oliviadb.memory_index_purge,
                lambda: self.oliviadb.admin_report("stats"),
                self.oliviadb.admin_layouts,
            ):
                with self.assertRaises(OliviaDbError) as e:
                    call()
                self.assertEqual(e.exception.status, 403)

    def test_watch_events(self):
        wid = self.oliviadb.watch(entities=["Zoe"])
        got = []

        def listen():
            for ev in self.oliviadb.events(wid):
                got.append(ev)
                return

        t = threading.Thread(target=listen, daemon=True)
        t.start()
        self.oliviadb.remember(
            "py",
            "Zoe lives in Lima.",
            step_id="py-w",
            entities=["Zoe"],
            facts=[{"entity": "Zoe", "attr": "city", "value": "Lima"}],
        )
        t.join(10)
        self.assertEqual(len(got), 1)
        self.assertEqual(got[0].id, "0")

    def test_erasure_needs_confirmation(self):
        admin = OliviaDbClient(URL, api_key=os.environ["OLIVIADB_ADMIN_KEY"])
        # The subject must be one the store holds: an unknown one is a 404 at this first step,
        # before another administrator is asked (core issue 161; spec/memory-index.md, Erasure).
        with self.assertRaises(OliviaDbError) as nf:
            admin.erase_subject("Nobody")
        self.assertEqual(nf.exception.status, 404)
        self.oliviadb.remember("py", "Nobody was here.", step_id="py-erase", entities=["Nobody"])
        r = admin.erase_subject("Nobody")
        self.assertIn("url", r["input_required"]["confirm"]["params"])
        with self.assertRaises(OliviaDbError) as e:
            admin.erase_subject("Nobody", request_state=r["request_state"])
        self.assertEqual(e.exception.status, 403)


if __name__ == "__main__":
    unittest.main()
