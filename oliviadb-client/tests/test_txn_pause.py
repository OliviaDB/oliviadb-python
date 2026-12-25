# SPDX-License-Identifier: Apache-2.0
"""The pause before a transaction function runs again after a 412 (spec ``sdk-dsl.md`` 3,
OliviaDB/oliviadb#351): before the k-th further run a time drawn from 1 ms to min(20 * 2^(k-1),
200) ms, so that writers of one record do not push each other out."""

from __future__ import annotations

import asyncio
import os
import random
import sys
import threading
import time
import unittest
from typing import Any
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from oliviadb import PreconditionFailedError
from oliviadb.aio import AsyncDb
from oliviadb.dsl import Db, Txn
from test_txn_reads import CHANGED, DEL, DONE, GET, NODE, Fake, Rows

ENDS = [20, 40, 80, 160, 200, 200]  # ms


def f(t: Txn) -> None:
    t.read(GET)
    t.delete(DEL)


class PauseTest(unittest.TestCase):
    def pauses(self, seconds: list[float], runs: int) -> None:
        self.assertEqual(len(seconds), runs - 1, seconds)
        for end, s in zip(ENDS, seconds, strict=False):
            self.assertTrue(0.001 <= s <= end / 1000, seconds)

    def test_a_pause_before_each_further_run_and_none_after_the_last(self) -> None:
        with mock.patch("oliviadb.dsl.time.sleep") as sleep, self.assertRaises(PreconditionFailedError):
            Db(Fake(*[CHANGED] * 7)).run_txn(f, retries=6)
        self.pauses([c.args[0] for c in sleep.call_args_list], 7)

    def test_the_upper_end_doubles_up_to_200_ms(self) -> None:
        with (
            mock.patch("oliviadb.dsl.time.sleep") as sleep,
            mock.patch("oliviadb.dsl.random.randint", lambda a, b: b),
        ):
            Db(Fake(*[CHANGED] * 6, DONE)).run_txn(f, retries=6)
        self.assertEqual([c.args[0] for c in sleep.call_args_list], [e / 1000 for e in ENDS])

    def test_async(self) -> None:
        seen: list[float] = []

        async def sleep(s: float) -> None:
            seen.append(s)

        async def g(t: Txn) -> None:
            await t.read_async(GET)
            t.delete(DEL)

        async def go() -> None:
            with mock.patch("oliviadb.aio.asyncio.sleep", sleep):
                await AsyncDb(Db(Fake(CHANGED, CHANGED, DONE))).run_txn(g)

        asyncio.run(go())
        self.pauses(seen, 3)

    # 4 writers and 3 further runs: a run fails only when another writer committed between its read and its commit,
    # so 4 writers cannot run out, however late a loaded machine wakes them.
    def test_writers_of_one_record_all_finish_within_the_default_retries(self) -> None:
        for _ in range(5):
            server = Versioned()
            gave_up: list[int] = []
            writers = [threading.Thread(target=write, args=(server, gave_up)) for _ in range(4)]
            for w in writers:
                w.start()
            for w in writers:
                w.join()
            self.assertEqual((len(gave_up), server.version), (0, 5))


def write(server: Versioned, gave_up: list[int]) -> None:
    try:
        Db(server).run_txn(f)
    except PreconditionFailedError:
        gave_up.append(1)


class Versioned:
    """One record whose version the commit checks, each request taking 1 to 2 ms."""

    def __init__(self) -> None:
        self.version = 1
        self.lock = threading.Lock()

    def get(self, path: str, params: Any) -> Rows:
        time.sleep(random.uniform(0.001, 0.002))
        return Rows({**NODE, "version": self.version})

    def txn(self, body: Any) -> tuple[int, Any]:
        time.sleep(random.uniform(0.001, 0.002))
        with self.lock:
            if body["ops"][0]["since"] != self.version:
                return CHANGED
            self.version += 1
            return (200, {"version": self.version, "results": [{"op": "delete"}]})


if __name__ == "__main__":
    unittest.main()
