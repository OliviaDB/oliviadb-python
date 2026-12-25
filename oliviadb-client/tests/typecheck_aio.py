# SPDX-License-Identifier: Apache-2.0
"""Checked by ``mypy --strict`` (``check.sh``), never run: ``AsyncDb`` has the result types of ``Db``
(OliviaDB/oliviadb#262), so ``p: Page[Note] = await adb.list(notes)`` is accepted and a wrong
annotation is an error, as on the blocking side."""

from __future__ import annotations

from decimal import Decimal
from typing import Any, assert_type

from oliviadb.aio import AsyncDb
from oliviadb.dsl import Db, Listable, Many, Page, SumField, Unique
from oliviadb.dsl import LookupHit as Hit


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
