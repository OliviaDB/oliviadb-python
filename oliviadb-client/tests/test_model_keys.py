# SPDX-License-Identifier: Apache-2.0
"""A key may be any text: written, replayed under its idempotency key, read, listed and referred
to. The expected value is the key itself."""

# ruff: noqa: RUF009 (the marks are dataclass fields)
from __future__ import annotations

import os
import random
import sys
import unittest
from dataclasses import dataclass

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from modelserver import Server
from oliviadb import OliviaDbClient, v2
from oliviadb import schema as olv
from oliviadb.model import AlreadyCommitted, EntityDb, Ref, Tx


@olv.aggregate()
@dataclass
class Member:
    id: str = olv.key("string(40)")
    name: str = olv.field("string(20)")


@olv.aggregate()
@dataclass
class Note:
    id: str = olv.key("string(8)")
    who: Ref[Member] = olv.field()


KEYS = olv.Schema(
    "keys",
    1,
    Member,
    Note,
    profiles=[
        olv.Profile(
            "app",
            ["get Member/{id}", "list Member limit 1000", "insert Member", "get Note/{id}", "insert Note"],
            service="app",
            settings=["idempotency keep 1d"],
        )
    ],
)

ALPHABET = "aZ0:%/ ,~*+=?#&@$!'();[]-._\"\\|^`{}<>é€𝄞"
_random = random.Random(1975)
TRICKY = ["a:b", ":", "urn:isbn:1", "%3A", "100%", "a/b", "a b", " ", "é~", "a,b", "**", "+"] + [
    "".join(_random.choice(ALPHABET) for _ in range(_random.randint(1, 10))) for _ in range(40)
]


class KeyText(unittest.TestCase):
    def test_every_character_is_written_as_the_server_writes_it(self) -> None:
        for c in [chr(i) for i in range(32, 127)] + ["é", "€", "𝄞"]:
            want = c if (c.isascii() and c.isalnum()) or c in "-._:" else "".join(f"%{b:02X}" for b in c.encode())
            self.assertEqual(v2.encode_key_part(c), want)
            self.assertEqual(v2.decode_key_part(want), c)

    def test_a_colon_written_by_an_earlier_client_is_read(self) -> None:
        self.assertEqual(v2.decode_key_part("a%3Ab"), "a:b")


class Keys(unittest.TestCase):
    def test_a_key_of_any_characters_is_written_replayed_read_listed_and_referred_to(self) -> None:
        server = Server(KEYS.olv())
        self.addCleanup(server.close)
        db = EntityDb.open(OliviaDbClient(server.url, api_key="k-rw"), KEYS)
        keys = list(dict.fromkeys(TRICKY))
        for i, key in enumerate(keys):
            with self.subTest(key=key):

                def work(tx: Tx, key: str = key) -> None:
                    tx.insert(Member(key, "n"))

                db.run_txn(work, key=f"k{i}")
                with self.assertRaises(AlreadyCommitted) as again:
                    db.run_txn(work, key=f"k{i}")
                address = db.ref(Member, key)
                self.assertEqual([r.address for r in again.exception.result.receipts], [address])
                self.assertEqual(db.repository(Member).get(address).id, key)
                db.insert(Note(f"n{i}", Ref(address)))
                who = db.repository(Note).get(db.ref(Note, f"n{i}")).who
                self.assertEqual(who, Ref(address))
                self.assertEqual(db.repository(Member).get(who).id, key)
        listed = [m.id for m in db.repository(Member).list(None)]
        self.assertEqual(sorted(listed), sorted(keys))


if __name__ == "__main__":
    unittest.main()
