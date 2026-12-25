# SPDX-License-Identifier: Apache-2.0
"""A backfill (OliviaDB/oliviadb#118): copy Shelf.label into the new field Shelf.title, paged,
resumable, safe with writers that still write the old field (docs: design-pitfalls.md of the core).

It uses the classes generated from the schema that has the new field, by a profile that may update
it (README.md here): ``oliviadb codegen shop.olv --lang python --profile sdk --out gen``."""

from __future__ import annotations

from oliviadb import NotFoundError, OliviaDbClient, PreconditionFailedError
from oliviadb.dsl import Db
from sdk_sdk import Shelf  # generated: the module is named <schema>_<profile>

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
    # snapshot=False: a position is a key, so the walk survives a restart of this program.
    for page in db.list_pages(Shelf.all(), limit=PAGE, snapshot=False, resume=saved):
        for shelf in page.nodes:
            copied += _copy(db, shelf)
        # The checkpoint after each page: a restart goes on after the last page that finished.
        after = None if page.next is None else str(page.next)
        client.state_put(["migrations"], NAME, {"after": after, "finished": after is None})
    return copied


def _copy(db: Db, shelf: Shelf) -> int:
    path = shelf.node()
    for _ in range(8):
        if shelf.title == shelf.label:
            return 0  # copied already (an earlier run, a dual writer)
        try:
            # Only if label is still what was read: a writer that changed it meanwhile makes the
            # check fail (412) and the node is read again.
            with db.txn() as t:
                t.check(path, Shelf.Where(label=shelf.label))
                t.update(path, Shelf.Patch(title=shelf.label))
            return 1
        except PreconditionFailedError:
            try:
                shelf = db.get(path)
            except NotFoundError:
                return 0  # deleted meanwhile
    raise RuntimeError(f"{path}: label changed 8 times in a row; run the backfill again")
