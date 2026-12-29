# SPDX-License-Identifier: Apache-2.0
"""``if_version`` of ``save``, ``update`` and ``delete``: write only if the node was not written
since a version the caller read earlier (the ``ETag`` of a former request). The expected values
follow from ``native-protocol.md`` 4.11 and from the writes each test makes."""

# ruff: noqa: RUF009 (the marks are dataclass fields)
from __future__ import annotations

import asyncio
import os
import sys
import unittest
import uuid
from collections.abc import Callable
from dataclasses import dataclass, replace
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from modelserver import Server
from oliviadb import OliviaDbClient
from oliviadb import schema as olv
from oliviadb.model import (
    AlreadyCommitted,
    AsyncEntityDb,
    AsyncTx,
    Children,
    ConcurrentUpdate,
    DuplicateWrite,
    EntityDb,
    Tx,
    Version,
)


@olv.aggregate()
@dataclass
class Member:
    id: str = olv.key("string(40)")
    name: str = olv.field("string(40)")
    loans: Children[Loan] = olv.children()
    version: Version = olv.version()


@olv.child(Member, unique=True)
@dataclass
class Loan:
    n: str = olv.key("string(8)")
    title: str = olv.field("string(40)")
    version: Version = olv.version()


SHOP = olv.Schema(
    "ifv",
    1,
    Member,
    Loan,
    profiles=[
        olv.Profile(
            "app",
            [
                "get Member/{id}/**",
                "insert Member",
                "insert Member/{id}/Loan",
                "update Member/{id}",
                "update Member/{id}/Loan/{n}",
                "delete Member/{id}",
                "delete Member/{id}/Loan/{n}",
            ],
            service="app",
            settings=["idempotency keep 1d", "txn scope cross max 8 records"],
        )
    ],
)


class IfVersion(unittest.TestCase):
    server: Server

    @classmethod
    def setUpClass(cls) -> None:
        cls.server = Server(SHOP.olv())
        cls.addClassCleanup(cls.server.close)

    def setUp(self) -> None:
        self.db = EntityDb.open(OliviaDbClient(self.server.url, api_key="k-rw"), SHOP)
        self.id = uuid.uuid4().hex
        self.at = self.db.ref(Member, self.id)
        self.db.insert(Member(self.id, "Ada"))
        # What a first request shows and hands out as its ETag.
        self.etag = str(self.load().version)

    def load(self) -> Member:
        return self.db.repository(Member).get(self.at)

    def other_writes_the_node(self) -> None:
        member = self.load()
        member.name += "!"
        self.db.save(member)

    def writes(self) -> dict[str, Callable[[str], Any]]:
        def save(since: str) -> Any:
            member = self.load()
            member.name = "Grace"
            return self.db.save(member, if_version=since)

        def update(since: str) -> Any:
            member = self.load()
            return self.db.update(member, replace(member, name="Grace"), if_version=since)

        def delete(since: str) -> Any:
            return self.db.delete(self.at, if_version=since)

        def delete_loaded(since: str) -> Any:
            return self.db.delete(self.load(), if_version=since)

        return {"save": save, "update": update, "delete": delete, "delete loaded": delete_loaded}

    def test_a_write_of_another_node_does_not_refuse(self) -> None:
        for name, write in self.writes().items():
            with self.subTest(name):
                self.setUp()
                self.db.insert(Member(uuid.uuid4().hex, "someone else"))
                write(self.etag)

    def test_a_write_of_the_node_in_between_is_a_concurrent_update(self) -> None:
        for name, write in self.writes().items():
            with self.subTest(name):
                self.setUp()
                self.other_writes_the_node()
                with self.assertRaises(ConcurrentUpdate):
                    write(self.etag)
                self.assertEqual(self.load().name, "Ada!")

    def test_a_save_that_changes_nothing_is_checked_too(self) -> None:
        self.db.save(self.load(), if_version=self.etag)
        self.other_writes_the_node()
        with self.assertRaises(ConcurrentUpdate):
            self.db.save(self.load(), if_version=self.etag)

    def test_children_and_parents_are_separate_nodes(self) -> None:
        self.db.insert_under(self.at, Loan("1", "Emma"))
        member = self.load()
        member.name = "Grace"
        self.db.save(member, if_version=self.etag)
        loan_at = self.at.child(Loan, "1")
        since = self.db.repository(Loan).get(loan_at).version
        self.other_writes_the_node()
        loan = self.db.repository(Loan).get(loan_at)
        loan.title = "Persuasion"
        self.db.save(loan, if_version=since)

    def test_a_version_older_than_the_server_keeps_is_refused(self) -> None:
        for name, write in self.writes().items():
            with self.subTest(name):
                self.setUp()
                with self.assertRaises(ConcurrentUpdate) as refused:
                    write("1")
                self.assertEqual(refused.exception.status, 410)
                self.assertEqual(self.load().name, "Ada")

    def test_a_node_deleted_and_made_again_is_refused(self) -> None:
        self.db.delete(self.at)
        self.db.insert(Member(self.id, "Ada"))
        for name, write in self.writes().items():
            with self.subTest(name), self.assertRaises(ConcurrentUpdate):
                write(self.etag)

    def rename(self, since: str | None, runs: list[int], between: Callable[[], None] = lambda: None) -> Any:
        def work(tx: Tx) -> None:
            runs.append(1)
            member = tx.get(self.at)
            if len(runs) == 1:
                between()
            member.name = "Grace"
            tx.save(member, if_version=since)

        return work

    def test_a_retried_transaction_keeps_the_callers_version(self) -> None:
        other = self.db.ref(Member, uuid.uuid4().hex)
        self.db.insert(Member(other.path.rsplit("/", 1)[1], "other"))
        runs: list[int] = []

        def work(tx: Tx) -> None:
            runs.append(1)
            tx.get(other)
            member = tx.get(self.at)
            if len(runs) == 1:  # a node the run read, not the one the version guards
                seen = self.db.repository(Member).get(other)
                seen.name = "changed"
                self.db.save(seen)
            member.name = "Grace"
            tx.save(member, if_version=self.etag)

        self.db.run_txn(work)
        self.assertEqual((len(runs), self.load().name), (2, "Grace"))

    def test_a_run_the_version_refuses_is_not_repeated(self) -> None:
        runs: list[int] = []
        self.other_writes_the_node()
        with self.assertRaises(ConcurrentUpdate):
            self.db.run_txn(self.rename(self.etag, runs))
        self.assertEqual(len(runs), 1)
        # Written while the first run was under way: the second run reads it and is still refused.
        runs.clear()
        since = str(self.load().version)
        with self.assertRaises(ConcurrentUpdate):
            self.db.run_txn(self.rename(since, runs, self.other_writes_the_node))
        self.assertEqual((len(runs), self.load().name), (2, "Ada!!"))

    def test_a_transaction_that_only_checks(self) -> None:
        def work(tx: Tx) -> None:
            tx.save(tx.get(self.at), if_version=self.etag)

        self.db.run_txn(work)
        self.other_writes_the_node()
        with self.assertRaises(ConcurrentUpdate):
            self.db.run_txn(work)

    def test_delete_in_a_transaction(self) -> None:
        self.other_writes_the_node()
        with self.assertRaises(ConcurrentUpdate):
            self.db.run_txn(lambda tx: tx.delete(self.at, if_version=self.etag))
        self.db.run_txn(lambda tx: tx.delete(self.at, if_version=self.load().version))

    def test_the_same_key_again_is_already_committed(self) -> None:
        runs: list[int] = []
        key = uuid.uuid4().hex
        self.db.run_txn(self.rename(self.etag, runs), key=key)
        with self.assertRaises(AlreadyCommitted):
            self.db.run_txn(self.rename(self.etag, runs), key=key)
        self.assertEqual(len(runs), 1)

    def test_two_saves_of_one_object_in_one_transaction(self) -> None:
        def work(tx: Tx) -> None:
            member = tx.get(self.at)
            member.name = "Grace"
            tx.save(member, if_version=self.etag)
            tx.save(member, if_version=self.etag)

        with self.assertRaises(DuplicateWrite):
            self.db.run_txn(work)
        self.assertEqual(self.load().name, "Ada")

    def test_asyncio(self) -> None:
        async def run() -> None:
            db = AsyncEntityDb(self.db)
            self.other_writes_the_node()
            member = self.load()
            member.name = "Grace"
            with self.assertRaises(ConcurrentUpdate):
                await db.save(member, if_version=self.etag)
            with self.assertRaises(ConcurrentUpdate):
                await db.delete(self.at, if_version=self.etag)

            async def work(tx: AsyncTx) -> None:
                tx.delete(self.at, if_version=self.etag)

            with self.assertRaises(ConcurrentUpdate):
                await db.run_txn(work)

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
