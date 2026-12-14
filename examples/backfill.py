# SPDX-License-Identifier: Apache-2.0
"""A backfill (OliviaDB/oliviadb#118): copy Shelf.label into the new field Shelf.title, paged,
resumable, safe with writers that still write the old field (docs: design-pitfalls.md of the core)."""

from __future__ import annotations

from urllib.parse import urlencode

from oliviadb import OliviaDbClient, PreconditionFailedError

NAME = "2026-12-title-from-label"  # the migration's name: its checkpoint and its mark
PAGE = 100


def backfill(db: OliviaDbClient) -> int:
    """Run the step; returns the nodes copied. Run it again after a crash: it goes on from
    the checkpoint, and after it finished it does nothing."""
    done = db.state_get(["migrations"], NAME)
    if done and done["value"].get("finished"):
        return 0
    after = (done or {"value": {}})["value"].get("after")  # the last key of the last full page
    copied = 0
    while True:
        params = {"limit": str(PAGE), **({"after": after} if after else {})}
        page = db.request("GET", "/v1/aggregates/Shelf?" + urlencode(params), None)
        for node in page["nodes"]:
            old = node["fields"]["label"]
            if node["fields"].get("title") == old:
                continue  # copied already (an earlier run, a dual writer)
            while True:
                try:
                    # Only if label is still what was read: a writer that changed it meanwhile
                    # makes the check fail (412) and the node is read again.
                    db.request(
                        "POST",
                        "/v1/txn",
                        {
                            "ops": [
                                {"op": "check", "path": node["path"], "where": {"label": old}},
                                {"op": "update", "path": node["path"], "fields": {"title": old}},
                            ]
                        },
                    )
                    copied += 1
                    break
                except PreconditionFailedError:
                    node = db.request("GET", "/v1/aggregates/" + node["path"], None)
                    old = node["fields"]["label"]
        after = page.get("next")
        # The checkpoint after each page: a restart goes on after the last page that finished.
        db.state_put(["migrations"], NAME, {"after": after, "finished": after is None})
        if after is None:
            return copied
