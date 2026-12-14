# SPDX-License-Identifier: Apache-2.0
"""Against a live server that the test starts itself (tools/spawn-server.py; needs the server
tools/test-server.sh built from a core): insert_many (#117: chunks, the outcome of every node, stop
on the first failure against concurrency; the sdk profile bounds a transaction at 4 records), the 413
of a body or a frame over the limit that is not an unknown outcome (#175), a server killed and
started again under a ReconnectingNativeClient (#158, #111 hooks), and the pages of a listing with a
stored cursor (#118). Expected values follow from the writes made here and from core
docs/network-api.md."""

from __future__ import annotations

import itertools
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
import uuid
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from oliviadb import OliviaDbClient, OliviaDbError, OutcomeUnknownError, RequestEvent
from oliviadb.dsl import Db, F, Field, Insertable, Listable, ModelType, Path, SumField, c_dec, c_int, c_str
from oliviadb.native import NativeClient, ReconnectingNativeClient

SPAWN = os.path.join(os.path.dirname(__file__), "..", "..", "tools", "spawn-server.py")
KEY = os.environ.get("OLIVIADB_API_KEY", "")
CA = os.environ.get("OLIVIADB_CA_FILE", "")
SKIP = not (os.environ.get("OLIVIADB_SERVER_BIN") and os.environ.get("OLIVIADB_TEST_DIR"))


class Spawned:
    """A server of its own in a temporary directory; killed, by the pid of the child, on close."""

    def __init__(self, max_frame: int | None = None) -> None:
        self.dir = tempfile.mkdtemp(prefix="oliviadb-live-")
        self.max_frame = max_frame
        self.proc: subprocess.Popen[bytes] | None = None
        self.start()
        with open(os.path.join(self.dir, "instance.json")) as f:
            info = json.load(f)
        self.url: str = info["url"]
        self.native_addr: str = info["native_addr"]
        self.wait_healthy()

    def start(self) -> None:
        """Starts (again) the server of this directory: the script becomes the server (exec)."""
        cmd = [sys.executable, SPAWN, self.dir]
        if self.max_frame is not None:
            cmd += ["--max-frame", str(self.max_frame)]
        self.proc = subprocess.Popen(
            cmd, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
        )
        for _ in range(200):
            if os.path.exists(os.path.join(self.dir, "instance.json")):
                return
            time.sleep(0.05)
        raise AssertionError("spawn-server.py wrote no instance.json")

    def wait_healthy(self) -> None:
        end = time.monotonic() + 60
        while True:
            try:
                self.native().close()
                return
            except (OSError, OliviaDbError):
                if time.monotonic() > end:
                    raise
                time.sleep(0.1)

    def native(self) -> NativeClient:
        host, port = self.native_addr.rsplit(":", 1)
        return NativeClient.connect_tls(host, int(port), "token", KEY, ca_file=CA)

    def http(self) -> OliviaDbClient:
        return OliviaDbClient(self.url, api_key=KEY, ca_file=CA, retries=0)

    def kill(self) -> None:
        p, self.proc = self.proc, None
        if p is not None:
            p.kill()
            p.wait()

    def close(self) -> None:
        self.kill()
        shutil.rmtree(self.dir, ignore_errors=True)


@dataclass(frozen=True, kw_only=True)
class Shelf:
    id: str
    label: str
    count: int
    path: str | None = None


@dataclass(frozen=True, kw_only=True)
class NewShelf:
    id: str
    label: str
    count: int


# The sdk schema's Shelf (tools/sdk.olv): key id, 1 label, 2 count.
SHELF: ModelType[Shelf] = ModelType(
    tpath="Shelf",
    layout="sha256:00",
    cls=Shelf,
    numbered=((1, "label", "string(40)"), (2, "count", "int32")),
    key={"id": F("id", c_str)},
    twin=False,
    fields={"label": F("label", c_str), "count": F("count", c_int)},
    children={},
    decl={"label": F("label", c_str), "count": F("count", c_int)},
    writable=("label", "count"),
)


class Shelves(Insertable[Shelf, NewShelf], Listable[Shelf, NewShelf]):
    pass


COLL = Shelves(Path.root("Shelf"), SHELF)


@dataclass(frozen=True, kw_only=True)
class Vault:
    id: str
    amount: Decimal
    qty: int
    secret: Decimal
    path: str | None = None


@dataclass(frozen=True, kw_only=True)
class NewVault:
    id: str
    amount: Decimal
    qty: int
    secret: Decimal


# The sdk schema's Vault (tools/sdk.olv): the profile redacts `secret`.
VAULT_FIELDS = {"amount": F("amount", c_dec), "qty": F("qty", c_int), "secret": F("secret", c_dec)}
VAULT: ModelType[Vault] = ModelType(
    tpath="Vault",
    layout="sha256:00",
    cls=Vault,
    numbered=((1, "amount", "decimal(9,2)"), (2, "qty", "int32"), (3, "secret", "decimal(9,2)")),
    key={"id": F("id", c_str)},
    twin=False,
    fields=VAULT_FIELDS,
    children={},
    decl=VAULT_FIELDS,
    writable=("amount", "qty", "secret"),
)


class Vaults(Insertable[Vault, NewVault], Listable[Vault, NewVault]):
    pass


VAULTS = Vaults(Path.root("Vault"), VAULT)


@unittest.skipIf(SKIP, "no core build to start a server from (OLIVIADB_SERVER_BIN)")
class LiveServerTest(unittest.TestCase):
    def test_insert_many_chunks_outcomes_and_stop_on_first_failure_vs_concurrency(self) -> None:
        s = Spawned()
        self.addCleanup(s.close)
        db = Db(s.http())
        t = "p" + uuid.uuid4().hex[:8]

        def many(k: str, n: int) -> list[NewShelf]:
            return [NewShelf(id=f"{t}{k}{i}", label="M", count=i) for i in range(n)]

        r = db.insert_many(COLL, many("m", 10), chunk=4)
        self.assertTrue(r.all_inserted, [i.error for i in r.items])
        # A chunk over the profile's bound of 4 records is refused whole: 413 for its nodes.
        big = db.insert_many(COLL, many("b", 5), chunk=5)
        self.assertEqual(big.inserted, 0)
        err = big.items[0].error
        self.assertIsInstance(err, OliviaDbError)
        assert isinstance(err, OliviaDbError)
        self.assertEqual(err.status, 413)
        # In order: the second chunk holds a node that exists, so it fails whole, the third is not sent.
        again = many("n", 10)
        again[5] = NewShelf(id=f"{t}m3", label="dup", count=0)
        ordered = db.insert_many(COLL, again, chunk=4)
        self.assertEqual(ordered.inserted, 4)
        self.assertTrue(ordered.items[4].sent)
        self.assertIsNotNone(ordered.items[4].error)
        self.assertFalse(ordered.items[8].sent)
        # Concurrent: every chunk is attempted, the failed one fails alone.
        conc = many("q", 10)
        conc[5] = NewShelf(id=f"{t}m3", label="dup", count=0)
        parallel = db.insert_many(COLL, conc, chunk=4, concurrency=3)
        self.assertEqual(parallel.inserted, 6)
        self.assertIsNotNone(parallel.items[5].error)
        self.assertTrue(parallel.items[9].sent)

    def test_a_body_or_a_frame_over_the_limit_is_a_413_and_not_an_unknown_outcome(self) -> None:
        s = Spawned()
        self.addCleanup(s.close)
        # The server's limit is 1 MiB (core docs/network-api.md, "Errors", 413): 2 MiB of value.
        with self.assertRaises(OliviaDbError) as cm:
            s.http().state_put(["big"], "k", {"c": "x" * (2 << 20)})
        self.assertEqual(cm.exception.status, 413)
        self.assertNotIsInstance(cm.exception, OutcomeUnknownError)
        s2 = Spawned(max_frame=4096)
        self.addCleanup(s2.close)
        n = s2.native()
        self.addCleanup(n.close)
        with self.assertRaises(OliviaDbError) as cm:
            n.write("POST", "Shelf/big1", {"fields": {"label": "x" * 10_000, "count": 1}})
        self.assertEqual(cm.exception.status, 413)
        self.assertNotIsInstance(cm.exception, OutcomeUnknownError)
        self.assertFalse(n.closed)
        status, _ = n.write("POST", "Shelf/small1", {"fields": {"label": "ok", "count": 1}})
        self.assertEqual(status, 201)

    def test_a_reconnecting_connection_survives_a_killed_and_restarted_server_with_growing_waits(self) -> None:
        s = Spawned()
        self.addCleanup(s.close)
        attempts: list[float] = []
        host, port = s.native_addr.rsplit(":", 1)

        def connector() -> NativeClient:
            attempts.append(time.monotonic())
            return NativeClient.connect_tls(host, int(port), "token", KEY, ca_file=CA)

        rc = ReconnectingNativeClient(connector)
        self.addCleanup(rc.close)
        events: list[RequestEvent] = []
        rc.observe(events.append)
        self.assertEqual(rc.write("POST", "Shelf/r1", {"fields": {"label": "before", "count": 1}})[0], 201)
        before = len(attempts)
        s.kill()
        # While it is down every request fails and each failed connect waits longer than the one
        # before (50 ms, doubling, at most 2 s: the client's documented back-off).
        tries = 0
        while len(attempts) < before + 5:
            tries += 1
            self.assertLess(tries, 50, "no connect attempts were made")
            with self.assertRaises(OliviaDbError):
                rc.get("Shelf/r1")
        times = attempts[before:]
        gaps = [(b - a) * 1000 for a, b in itertools.pairwise(times)][1:]
        self.assertGreaterEqual(len(gaps), 3, gaps)
        for i, g in enumerate(gaps):
            floor = min(2000, 50 * 2 ** min(i, 5))
            self.assertGreaterEqual(g + 20, floor, f"gap {i} is {g:.0f} ms, expected at least {floor}: {gaps}")
        self.assertGreater(gaps[-1], gaps[0], f"the waits grow: {gaps}")
        # Started again on its directory: the same client serves the next read; the data survived.
        s.start()
        s.wait_healthy()
        end = time.monotonic() + 30
        while True:
            try:
                self.assertIsNotNone(rc.get("Shelf/r1"))
                break
            except OliviaDbError:
                self.assertLess(time.monotonic(), end, "no reconnect")
                time.sleep(0.1)
        self.assertEqual(rc.write("POST", "Shelf/r2", {"fields": {"label": "after", "count": 2}})[0], 201)
        # The #111 hook, set once, was told of the requests on the old and on the new connection.
        statuses = [e.status for e in events]
        self.assertTrue(any(200 <= x < 300 for x in statuses), statuses)
        self.assertGreaterEqual(len(statuses), 3, statuses)
        self.assertTrue(200 <= statuses[-1] < 300, statuses)

    def test_pages_walk_a_listing_with_a_stored_cursor_and_resume_after_a_crash(self) -> None:
        s = Spawned()
        self.addCleanup(s.close)
        db = Db(s.http())
        # A server of its own: the listing holds exactly the shelves written here.
        for i in ("s04", "s10", "s11", "s12", "s13", "s14", "s99"):
            db.insert(COLL, NewShelf(id=i, label="P", count=1))

        def ids(p: Any) -> list[str]:
            return [n.id for n in p.nodes]

        every = [ids(p) for p in db.list_pages(COLL, limit=3, snapshot=False)]
        self.assertEqual(every, [["s04", "s10", "s11"], ["s12", "s13", "s14"], ["s99"]])
        # A walk that stops after two pages (a crash) keeps the second page's next, as text.
        stored: str | None = None
        seen: list[str] = []
        for n, p in enumerate(db.list_pages(COLL, limit=3, snapshot=False), 1):
            seen += ids(p)
            stored = None if p.next is None else str(p.next)
            if n == 2:
                break
        self.assertEqual(seen, ["s04", "s10", "s11", "s12", "s13", "s14"])
        assert stored is not None
        rest: list[str] = []
        last: str | None = "not None"
        for p in db.list_pages(COLL, limit=3, snapshot=False, resume=stored):
            rest += ids(p)
            last = p.next
        self.assertEqual((rest, last), (["s99"], None))

    def test_sum_min_and_max_of_a_field_against_the_server(self) -> None:
        """OliviaDB/oliviadb#114 on a live server (native-protocol.md 4.7): exact totals, the pages
        combined at one version, none for no value. The expected values are worked out from the
        counts written here, not from the aggregate."""
        s = Spawned()
        self.addCleanup(s.close)
        db = Db(s.http())
        counts = {"a1": 5, "a2": -3, "a3": 2_000_000_000, "b1": 7}
        for k, n in counts.items():
            db.insert(COLL, NewShelf(id=k, label="S", count=n))
        count = SumField("count", c_int)
        total = sum(counts.values())
        self.assertEqual(db.sum(COLL, count), total)
        # One node examined per request: four pages, one total at one version.
        self.assertEqual(db.sum(COLL, count, limit=1), total)
        self.assertEqual(db.min(COLL, Field("count", c_int), limit=1), min(counts.values()))
        self.assertEqual(db.max(COLL, Field("count", c_int)), max(counts.values()))
        self.assertEqual(db.min(COLL, Field("label", c_str)), "S")

    def test_sum_min_and_max_of_a_masked_field_are_refused_with_403(self) -> None:
        """OliviaDB/oliviadb#114: a mask never leaks through an aggregate. The sdk profile redacts
        Vault.secret (tools/sdk.olv): a sum of one node would be its value, so the server answers 403
        for sum, min and max of it, while the unmasked field of the same listing is summed. The
        generated code has no handle for a masked field, so the handle is made by hand here."""
        s = Spawned()
        self.addCleanup(s.close)
        db = Db(s.http())
        db.insert(VAULTS, NewVault(id="v1", amount=Decimal("1.50"), qty=2, secret=Decimal("9.99")))
        db.insert(VAULTS, NewVault(id="v2", amount=Decimal("2.25"), qty=3, secret=Decimal("0.01")))
        self.assertEqual(db.sum(VAULTS, SumField("qty", c_int)), 5)
        secret = SumField("secret", c_dec)
        for what, call in [
            ("sum", lambda: db.sum(VAULTS, secret)),
            ("min", lambda: db.min(VAULTS, secret)),
            ("max", lambda: db.max(VAULTS, secret)),
            ("paged sum", lambda: db.sum(VAULTS, secret, limit=1)),
        ]:
            with self.assertRaises(OliviaDbError, msg=what) as r:
                call()
            self.assertEqual(r.exception.status, 403, what)

    def test_sum_of_nothing_is_none_not_zero(self) -> None:
        s = Spawned()
        self.addCleanup(s.close)
        self.assertIsNone(Db(s.http()).sum(COLL, SumField("count", c_int)))


if __name__ == "__main__":
    unittest.main()
