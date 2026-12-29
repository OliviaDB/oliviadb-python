# SPDX-License-Identifier: Apache-2.0
"""Spec ``sdk-dsl.md`` 3 (``t.read``, ``txn_result``) and
``schema.md`` 6.4 (``lookup: true``). The server's answers are written from the spec.
OliviaDB/oliviadb#351, #322."""

from __future__ import annotations

import asyncio
import os
import sys
import unittest
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from oliviadb import ConflictError, InvalidRequestError, NotSupportedError, StaleRecordError
from oliviadb.aio import AsyncDb
from oliviadb.dsl import Db, Deletable, Gettable, Path, Txn, Updatable
from test_typed_grants import NODE, SHELF, Rows

PATH = Path.from_text("Shelf/a~0001")
DEL = Deletable(PATH, SHELF)
GET = Gettable(PATH, SHELF)
CHANGED = (412, {"type": "https://olivia-db.com/problems/precondition-failed"})
DONE = (200, {"version": 9, "results": [{"op": "delete"}]})


class Checked(Gettable[Any], Updatable[Any, Any]):
    pass


CHECKED = Checked(PATH, SHELF)


class Fake:
    """Each read finds the node one version newer: somebody else keeps writing it."""

    #: What a 0.7 server lists (``GET /v1/capabilities``), as far as these tests care.
    capabilities: frozenset[str] = frozenset({"txn.idempotency", "txn.idempotency-lookup"})

    def __init__(self, *answers: tuple[int, Any]) -> None:
        self.answers = list(answers)
        self.txns: list[Any] = []
        self.version = 6

    def features(self) -> frozenset[str]:
        return self.capabilities

    def get(self, path: str, params: Any) -> Rows:
        self.version += 1
        return Rows({**NODE, "version": self.version})

    def txn(self, body: Any) -> tuple[int, Any]:
        self.txns.append(body)
        return self.answers.pop(0)


class TxnReadsTest(unittest.TestCase):
    def test_a_read_adds_its_condition_and_a_refused_run_that_read_is_run_again(self) -> None:
        n, runs = Fake(CHANGED, DONE), []

        def f(t: Txn) -> None:
            runs.append(t.attempt)
            t.read(GET)
            t.delete(DEL)

        Db(n).run_txn(f)
        self.assertEqual(runs, [1, 2])
        self.assertEqual(n.txns[0]["ops"][0], {"op": "unchanged", "path": PATH.text, "since": 7})
        self.assertEqual(n.txns[1]["ops"][0]["since"], 8)

    def test_update_checked_reads_in_the_run_so_a_refusal_runs_it_again(self) -> None:
        """``sdk-dsl.md`` 3: the version ``update_checked`` states is one the run read."""
        n, runs = Fake(CHANGED, DONE), []

        def f(t: Txn) -> None:
            runs.append(t.attempt)
            t.update_checked(CHECKED, lambda m: m)
            t.delete(DEL)

        Db(n).run_txn(f)
        self.assertEqual(runs, [1, 2])

    def test_the_aggregate_guard_names_its_scope(self) -> None:
        n = Fake(DONE)
        with Db(n).txn() as t:
            t.unchanged_since_aggregate(GET, 7)
        self.assertEqual(n.txns[0]["ops"][0], {"op": "unchanged", "path": PATH.text, "since": 7, "scope": "aggregate"})

    def _reading(self, runs: list[int], t: Txn) -> None:
        runs.append(t.attempt)
        t.read(GET)

    def test_async(self) -> None:
        async def go() -> None:
            n, runs = Fake(CHANGED, DONE), []
            adb = AsyncDb(Db(n))

            async def f(t: Txn) -> None:
                runs.append(t.attempt)
                await t.read_async(GET)

            with self.assertRaises(TypeError):
                await Txn(adb.db).read_async(GET)
            t_runs: list[int] = []
            await adb.run_txn(lambda t: self._reading(t_runs, t))
            self.assertEqual(t_runs, [1, 2])

        asyncio.run(go())

    def test_a_version_the_run_did_not_read_is_refused_without_a_second_run(self) -> None:
        # OliviaDB/oliviadb#351: it is as stale in the next run, and the function has side effects.
        lost = {**CHANGED[1], "reason": "changed", "op_index": 0}
        outer = 3  # read before the transaction: not this run's version
        for give in (lambda t: t.unchanged_since(DEL, outer), lambda t: t.unchanged_since(DEL, t.attempt)):
            n, runs = Fake((412, lost), DONE), []

            def f(t: Txn, give: Any = give, runs: list[int] = runs) -> None:
                runs.append(t.attempt)
                give(t)
                t.read(GET)

            with self.assertRaises(StaleRecordError):
                Db(n).run_txn(f)
            self.assertEqual(runs, [1])

    def test_a_server_without_the_lookup_is_not_supported_whatever_it_answers(self) -> None:
        # OliviaDB/oliviadb#1193. What a 0.6.13 and a 0.6.5 server answer (0.6.13 recorded from the
        # release binary), and what each lists: no ``txn.idempotency-lookup``.
        for detail in ('unknown member "lookup" of a transaction (it takes: ops, idempotency_key)', "ops: an array"):
            old = Fake((422, {"type": "https://olivia-db.com/problems/invalid-request", "detail": detail}))
            old.capabilities = frozenset({"txn.idempotency", "txn.returning"})
            with self.assertRaises(NotSupportedError) as not_there:
                Db(old).txn_result("k")
            self.assertIn("txn.idempotency-lookup", str(not_there.exception))

    def test_a_refusal_of_a_server_with_the_lookup_stands(self) -> None:
        other = (422, {"detail": "idempotency_key: profile p does not declare `idempotency keep <duration>`"})
        with self.assertRaises(InvalidRequestError) as e:
            Db(Fake(other)).txn_result("k")
        self.assertNotIsInstance(e.exception, NotSupportedError)

    def test_the_result_of_a_key_is_asked_for_without_writing(self) -> None:
        n = Fake(
            (200, {"version": 8, "results": [{"op": "delete"}], "replayed": True}),
            (404, {"type": "https://olivia-db.com/problems/not-found"}),
            (409, {"type": "https://olivia-db.com/problems/in-progress", "retryable": True}),
        )
        db = Db(n)
        stored = db.txn_result("pay-1")
        assert stored is not None
        self.assertIs(stored.replayed, True)
        self.assertIsNone(db.txn_result("pay-2"))
        with self.assertRaises(ConflictError) as busy:
            db.txn_result("pay-3")
        self.assertTrue(busy.exception.retryable)
        self.assertEqual(n.txns[0], {"idempotency_key": "pay-1", "lookup": True})
        with self.assertRaises(ValueError):
            db.txn_result("")


if __name__ == "__main__":
    unittest.main()
