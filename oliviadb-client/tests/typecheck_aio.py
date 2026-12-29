# SPDX-License-Identifier: Apache-2.0
"""Checked by ``mypy --strict`` (``check.sh``), never run: ``AsyncDb`` has the result types of ``Db``
(OliviaDB/oliviadb#262), so ``p: Page[Note] = await adb.list(notes)`` is accepted and a wrong
annotation is an error, as on the blocking side."""

from __future__ import annotations

from decimal import Decimal
from typing import Any, assert_type

from oliviadb import UNSET, OliviaDbClient, v2
from oliviadb.aio import AsyncDb
from oliviadb.dsl import Db, Deletable, Insertable, Listable, Many, Page, Path, SumField, Unique
from oliviadb.dsl import LookupHit as Hit
from oliviadb.embedded import EmbeddedClient
from oliviadb.native import NativeClient, ReconnectingNativeClient
from oliviadb.native_async import AsyncNativeClient, ReconnectingAsyncNativeClient, SyncBridge


class Note:
    pass


class Notes(Listable[Note, Any]):
    pass


async def reads(adb: AsyncDb, db: Db, notes: Notes, many: Many[Note], one: Unique[Note]) -> None:
    sync_page: Page[Note] = db.list(notes)
    page: Page[Note] = await adb.list(notes)
    wrong: Page[int] = await adb.list(notes)  # type: ignore[arg-type]
    hits: list[Hit[Note]] = await adb.lookup(many)
    hit: Hit[Note] | None = await adb.lookup(one)
    ids: Page[Hit[Note]] = await adb.lookup_page(many)
    n: int = await adb.count(notes, prefix="a")
    async for note in adb.list_all(notes):
        x: Note = note
        _ = x
    _ = (sync_page, page, wrong, hits, hit, ids, n)


def orders(adb: AsyncDb, db: Db, notes: Notes) -> None:
    """OliviaDB/oliviadb#566: ``order`` is ``Literal["asc", "desc"]`` on both sides, a wrong word is a type error."""
    db.list(notes, order="desc")
    db.list(notes, order="descending")  # type: ignore[call-overload]
    adb.list(notes, order="descending")  # type: ignore[call-overload]


async def totals(adb: AsyncDb, db: Db, notes: Notes, size: SumField[Note, int], price: SumField[Note, Decimal]) -> None:
    """OliviaDB/oliviadb#262: a sum has the field's type, as ``min`` and ``max`` do."""
    assert_type(db.sum(notes, size), int | None)
    assert_type(db.sum(notes, price), Decimal | None)
    assert_type(await adb.sum(notes, size), int | None)
    assert_type(await adb.sum(notes, price), Decimal | None)


async def writes(adb: AsyncDb, c: Insertable[Note, Note], notes: Notes, p: Path, deletable: Deletable[Note]) -> None:
    """OliviaDB/oliviadb#362: a write or a walk takes the keywords of ``Db``; a misspelled one is an error."""
    await adb.insert(c, Note(), idempotency_key="k")
    await adb.delete(deletable, if_exists=True)
    await adb.insert(c, Note(), idempotncy_key="k")  # type: ignore[call-arg]
    await adb.put(c, Note(), idempotency="k")  # type: ignore[arg-type,call-arg]
    await adb.delete(deletable, if_exist=True)  # type: ignore[call-arg]
    adb.list_all(notes, snapshot="no")  # type: ignore[arg-type]
    await adb.get_untyped(p, no_such_option=True)  # type: ignore[call-arg]
    await adb.list_untyped(p, limit="ten")  # type: ignore[arg-type]
    _ = UNSET


async def version_2(adb: v2.AsyncDb, listing: v2.Listing[Note, Any, Any], read: type[v2.Version]) -> None:
    """OliviaDB/oliviadb#354: ``v2.AsyncDb`` has the signatures of ``v2.Db``."""
    assert_type(await adb.list(listing), v2.Page[Note])
    assert_type(await adb.count(listing), int)
    assert_type(await adb.txn_result("k"), v2.Written | None)
    async for note in adb.all(listing):
        assert_type(note, Note)
    await adb.insert_many([], chunk="ten")  # type: ignore[arg-type]
    await adb.txn_result(1)  # type: ignore[arg-type]


def bounds(db: Db, adb: AsyncDb, notes: Notes) -> None:
    """Key bounds are key parts (OliviaDB/oliviadb#362): a wrong one is a type error, not a late failure."""
    db.list(notes, after="a", to=("a", 3), prefix=[1, "x"])
    db.list(notes, after=object())  # type: ignore[call-overload]
    db.list(notes, prefix=3.14)  # type: ignore[call-overload]
    db.list(notes, to=[None])  # type: ignore[list-item]


def clients(
    http: OliviaDbClient,
    embedded: EmbeddedClient,
    native: NativeClient,
    reconnecting: ReconnectingNativeClient,
    bridge: SyncBridge,
    async_native: AsyncNativeClient,
    reconnecting_async: ReconnectingAsyncNativeClient,
) -> None:
    """``Db`` and ``AsyncDb`` accept only OliviaDB clients (OliviaDB/oliviadb#362)."""
    db = Db(http)
    Db(embedded)
    Db(native)
    Db(reconnecting)
    Db(bridge)
    Db("https://localhost:8443")  # type: ignore[arg-type]
    Db(123)  # type: ignore[arg-type]
    Db(None)  # type: ignore[arg-type]
    AsyncDb(db)
    AsyncDb(http)
    AsyncDb(native)
    AsyncDb(async_native)
    AsyncDb(reconnecting_async)
    AsyncDb("https://localhost:8443")  # type: ignore[arg-type]
