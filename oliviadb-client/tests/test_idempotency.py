# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#322: a transaction under an idempotency key (``network-api.md``, ``POST /v1/txn``:
``idempotency_key`` in the body, 1 to 255 characters; a repeat answers the stored ``results`` with
``"replayed": true``; the key is also the native request parameter ``idempotency-key``). A request that got
no answer may be sent again under the key, and only then."""

from __future__ import annotations

import asyncio
import os
import sys
import unittest
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from oliviadb import OliviaDbClient
from oliviadb.aio import AsyncDb
from oliviadb.dsl import Db, Deletable, Path, _Conn
from oliviadb.native import _mutating, _txn_params
from test_typed_grants import SHELF, FakeNative

DEL = Deletable(Path.from_text("Shelf/a~0001"), SHELF)


class IdempotencyTest(unittest.TestCase):
    def test_the_key_is_in_the_body_and_replayed_is_read(self) -> None:
        n = FakeNative({"version": 8, "results": [{"op": "delete"}], "replayed": True})
        with Db(n).txn(idempotency_key="pay-1") as t:
            t.delete(DEL)
        self.assertEqual(n.txns[0]["idempotency_key"], "pay-1")
        assert t.written is not None
        self.assertIs(t.written.replayed, True)

    def test_a_replay_after_an_erasure_is_a_success_without_values(self) -> None:
        # spec schema.md 6.4: the write was done; its values are gone, operations and paths stay.
        n = FakeNative(
            {
                "version": 8,
                "results": [{"op": "delete", "path": "Shelf/a~0001"}],
                "replayed": True,
                "erased": True,
                "results_omitted": True,
                "request_compared": False,
            }
        )
        with Db(n).txn(idempotency_key="pay-1") as t:
            t.delete(DEL)
        assert t.written is not None
        self.assertEqual((t.written.replayed, t.written.results_omitted, t.written.values), (True, True, ({},)))
        self.assertEqual((t.written.version, t.written.path, len(n.txns)), (8, "Shelf/a~0001", 1))

    def test_no_key_no_member_and_replayed_is_none(self) -> None:
        n = FakeNative({"version": 8, "results": [{"op": "delete"}]})
        with Db(n).txn() as t:
            t.delete(DEL)
        self.assertNotIn("idempotency_key", n.txns[0])
        assert t.written is not None
        self.assertIsNone(t.written.replayed)

    def test_a_key_outside_1_to_255_characters_is_refused_before_a_request(self) -> None:
        n = FakeNative()
        for bad in ("", "x" * 256, 7):
            with self.assertRaises(ValueError, msg=repr(bad)), Db(n).txn(idempotency_key=bad):  # type: ignore[arg-type]
                pass
            with self.assertRaises(ValueError, msg=repr(bad)):
                Db(n).run_txn(lambda t: None, idempotency_key=bad)  # type: ignore[arg-type]
        self.assertEqual(n.txns, [])
        with Db(n).txn(idempotency_key="x" * 255):
            pass

    def test_run_txn_sends_the_key(self) -> None:
        n = FakeNative({"version": 8, "results": [], "replayed": False})
        w = Db(n).run_txn(lambda t: t.delete(DEL), idempotency_key="k")
        self.assertEqual(n.txns[0]["idempotency_key"], "k")
        self.assertIs(w.replayed, False)

    def test_async(self) -> None:
        async def go() -> None:
            n = FakeNative({"version": 8, "results": [], "replayed": True})
            adb = AsyncDb(Db(n))
            async with adb.txn(idempotency_key="a1") as t:
                t.delete(DEL)
            assert t.written is not None
            self.assertIs(t.written.replayed, True)
            await adb.run_txn(lambda t: t.delete(DEL), idempotency_key="a2")
            self.assertEqual([x["idempotency_key"] for x in n.txns], ["a1", "a2"])

        asyncio.run(go())

    def test_native_parameter_and_resend(self) -> None:
        self.assertEqual(_txn_params({"ops": [], "idempotency_key": "k"}), {"idempotency-key": "k"})
        self.assertEqual(_txn_params({"ops": []}), {})
        # a transaction under a key may have committed when its answer is lost (#659): it is "mutating"
        # for the class of the error; the reconnecting clients send it again under the key
        self.assertTrue(_mutating(0x04, {"idempotency-key": "k"}))
        self.assertTrue(_mutating(0x04, {}))

    def test_http_sends_again_only_under_a_key(self) -> None:
        seen: list[Any] = []

        class Http(OliviaDbClient):
            def __init__(self) -> None:  # no connection
                pass

            def _request(  # type: ignore[override]
                self,
                method: str,
                path: str,
                body: Any = None,
                headers: Any = None,
                stream: bool = False,
                resend: Any = None,
            ) -> Any:
                seen.append(resend)
                return 200, {"version": 1}

        c = _Conn(Http())
        c.txn({"ops": []})
        c.txn({"ops": [], "idempotency_key": "k"})
        self.assertEqual(seen, [None, True])


if __name__ == "__main__":
    unittest.main()
