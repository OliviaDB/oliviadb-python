# SPDX-License-Identifier: Apache-2.0
"""Proposals through the native protocol client (core docs/proposals.md; tools/test-server.sh:
OLIVIADB_NATIVE_ADDR, OLIVIADB_PROPOSER_KEY, a key of the agent profile sdk-proposer, and
OLIVIADB_APPROVER_KEY, a key of the service profile sdk-approver, which approves its proposals;
schema tools/sdk.olv). Expected values follow from the profiles and the requests made: a proposal
changes nothing until approved, approval applies it, a record changed since makes it stale (409),
a rejection needs a reason."""

import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from oliviadb import OliviaDbError
from oliviadb.native import NativeClient

ADDR = os.environ.get("OLIVIADB_NATIVE_ADDR")
TLS = os.environ.get("OLIVIADB_NATIVE_TLS") == "1"
KEYS = [os.environ.get(k) for k in ("OLIVIADB_PROPOSER_KEY", "OLIVIADB_APPROVER_KEY", "OLIVIADB_API_KEY")]


def connect(key):
    host, port = ADDR.rsplit(":", 1)
    if TLS:
        return NativeClient.connect_tls(host, int(port), "token", key, ca_file=os.environ["OLIVIADB_CA_FILE"])
    return NativeClient.connect_tcp(host, int(port), "token", key)


@unittest.skipUnless(ADDR and all(KEYS), "OLIVIADB_NATIVE_ADDR and the proposal keys are not set: NOT run")
class Proposals(unittest.TestCase):
    def test_submit_inspect_approve_reject_stale_withdraw(self):
        shelf = f"Shelf/pr{os.getpid()}"
        with connect(KEYS[0]) as agent, connect(KEYS[1]) as approver, connect(KEYS[2]) as app:
            self.assertEqual(app.write("POST", shelf, {"fields": {"label": "old", "count": 1}})[0], 201)

            def label():
                return app.get(shelf).to_json(False)["fields"]["label"]

            def update(v):
                return {"op": "update", "path": shelf, "fields": {"label": v}}

            p = agent.proposal_submit("relabel", [update("new")])
            self.assertEqual((p["status"], p["author"]), ("pending", "sdk-proposer"))
            self.assertEqual(label(), "old")
            g = approver.get_proposal(p["id"])
            change = g["ops"][0]["changes"]["label"]
            self.assertEqual((change["from"], change["to"], g["applies"]), ("old", "new", {"ok": True}))
            self.assertIn(p["id"], [x["id"] for x in approver.proposals(limit=1000)["proposals"]])
            with self.assertRaises(OliviaDbError) as e:  # the proposer does not approve
                agent.approve_proposal(p["id"])
            self.assertEqual(e.exception.status, 403)
            with self.assertRaises(OliviaDbError) as e:  # the application's profile does not see it
                app.get_proposal(p["id"])
            self.assertEqual(e.exception.status, 404)
            self.assertEqual(approver.approve_proposal(p["id"], "ok")["status"], "approved")
            self.assertEqual(label(), "new")
            # A rejection says why.
            q = agent.proposal_submit("again", [update("rejected")], "1d")
            with self.assertRaises(OliviaDbError) as e:
                approver.reject_proposal(q["id"], "")
            self.assertEqual(e.exception.status, 422)
            self.assertEqual(approver.reject_proposal(q["id"], "no")["status"], "rejected")
            self.assertEqual(label(), "new")
            # Stale: the record changed after the proposal read it.
            s = agent.proposal_submit("stale", [update("late")])
            self.assertEqual(app.write("PATCH", shelf, {"fields": {"label": "meanwhile"}})[0], 200)
            with self.assertRaises(OliviaDbError) as e:
                approver.approve_proposal(s["id"])
            self.assertEqual(e.exception.status, 409)
            self.assertEqual(label(), "meanwhile")
            self.assertEqual(agent.get_proposal(s["id"])["status"], "stale")
            w = agent.proposal_submit("oops", [update("x")])
            self.assertEqual(agent.withdraw_proposal(w["id"], "mistake")["status"], "withdrawn")


if __name__ == "__main__":
    unittest.main()
