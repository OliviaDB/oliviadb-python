# SPDX-License-Identifier: Apache-2.0
"""A backfill (OliviaDB/oliviadb#118): copy Shelf.label into the new field Shelf.title, paged,
resumable, safe with writers that still write the old field (docs: design-pitfalls.md of the core).

It uses the classes generated from the schema that has the new field, by a profile that may update
it (README.md here): ``oliviadb codegen shop.olv --lang python --profile sdk --api 2 --out gen``."""

from __future__ import annotations

from oliviadb import NotFoundError, OliviaDbClient, PreconditionFailedError
from oliviadb.v2 import Cursor, Db, Set, Txn
from sdk_sdk_v2 import Shelf, ShelfCond, ShelfPatch, list_shelfs  # generated: <schema>_<profile>_v2

NAME = "2026-12-title-from-label"  # the migration's name: its checkpoint and its mark
PAGE = 100


def backfill(client: OliviaDbClient) -> int:
    """Run the step; returns the nodes copied. Run it again after a crash: it goes on from
    the checkpoint, and after it finished it does nothing."""
    db = Db(client)
    done = client.state_get(["migrations"], NAME)
    if done and done["value"].get("finished"):
        return 0
    saved = (done or {"value": {}})["value"].get("after")  # the position after the last full page
    copied = 0
    # snapshot "any": a position is a key, so the walk survives a restart of this program.
    listing = list_shelfs().limit(PAGE).snapshot("any")
    if saved:
        listing = listing.after(Cursor(saved))
    while True:
        page = db.list(listing)
        for shelf in page.items:
            copied += _copy(db, shelf)
        # The checkpoint after each page: a restart goes on after the last page that finished.
        after = None if page.cursor is None else str(page.cursor)
        client.state_put(["migrations"], NAME, {"after": after, "finished": after is None})
        if page.cursor is None:
            return copied
        listing = listing.after(page.cursor)


def _copy(db: Db, shelf: Shelf) -> int:
    key = shelf.key
    for _ in range(8):
        if shelf.title == shelf.label:
            return 0  # copied already (an earlier run, a dual writer)

        def copy(t: Txn, shelf: Shelf = shelf) -> None:
            # Only if label is still what was read: a writer that changed it meanwhile makes the
            # check fail (412) and the node is read again.
            t.check(key, where=ShelfCond(label=shelf.label))
            t.update(ShelfPatch(title=Set(shelf.label)), key)

        try:
            db.transaction(copy)
            return 1
        except PreconditionFailedError:
            try:
                shelf = db.get(Shelf, key)
            except NotFoundError:
                return 0  # deleted meanwhile
    raise RuntimeError(f"Shelf {key.id}: label changed 8 times in a row; run the backfill again")
