# SPDX-License-Identifier: Apache-2.0
"""Ids as namespace components."""


def _component(s: str) -> str:
    """An id as a namespace component or key. The server refuses an empty component, and
    SQLiteSession, InMemorySessionService and SQLAlchemyChatStore accept an empty id: "" is
    stored as "~", and an id that begins with "~" gets one more "~" in front, so that
    distinct ids stay distinct and `_uncomponent` gives the id back."""
    return "~" if s == "" else "~" + s if s.startswith("~") else s


def _uncomponent(c: str) -> str:
    return "" if c == "~" else c[1:] if c.startswith("~~") else c


def _legacy_shaped(c: str) -> bool:
    """An id of 0.5.5 that 0.6.0 stores under another name: it begins with exactly one "~". 0.5.5
    stored every id as it was, so "~x" was stored as the component "~x". 0.6.0 gives "~x" the name
    "~~x" and keeps "~x" free, so a component of that shape was written by 0.5.5 and by nothing
    else. (An id "~~x" or "~" has the same stored name in both versions as another id of 0.6.0,
    "~x" or "": the two cannot be told apart, and they are left where they are.)"""
    return len(c) > 1 and c[0] == "~" and c[1] != "~"


# Where the ids stand in a namespace below the root: [app, kind, user, session]; "users" keeps the
# user id as the key. The index of a document is the one it was written with.
_INDEXED = {"memory": ["text"]}


def adopt_legacy(client, root: list[str], app: str, ids: set[str] | None) -> int:
    """Move what 0.5.5 stored under ids of the form "~x" (app, user, session) to the names 0.6.0
    reads (OliviaDB/oliviadb#537). ``ids``: the ids of this call, or None for every id of the app.
    The documents are copied (put if absent) and then deleted; run again after a stop it finishes.
    A document that is in the way with another value is an error and nothing is deleted for it.
    Returns the number of documents moved."""
    n = len(root)

    def enc(c: str, pos: int) -> str:
        return _component(c) if _legacy_shaped(c) and (ids is None or c in ids) and pos != n + 1 else c

    def target(ns: list[str]) -> list[str]:
        return [*ns[:n], *(enc(c, i) for i, c in enumerate(ns[n:], n))]

    moved = 0
    base = [*root, app]
    for ns in [base, *client.iter_state_namespaces(prefix=base)]:
        if ns[:n] != root or len(ns) <= n or ns[n] != app:
            continue
        new = target(ns)
        users_ns = len(ns) == n + 2 and ns[n + 1] == "users"
        if new == ns and not users_ns:
            continue
        for item in list(client.iter_state_list(ns)):
            key = item["key"]
            newkey = enc(key, n + 2) if users_ns else key
            if new == ns and newkey == key:
                continue
            index = _INDEXED.get(ns[n + 1], False) if len(ns) > n + 1 else False
            ttl = 24 * 3600 * 1000 if len(ns) > n + 1 and ns[n + 1] == "delivered" else None
            try:
                client.state_put(new, newkey, item["value"], expected_revision=0, index=index, ttl_ms=ttl)
            except Exception as e:
                if getattr(e, "status", None) not in (409, 412):
                    raise
                there = client.state_get(new, newkey)
                if there is None or there["value"] != item["value"]:
                    raise RuntimeError(
                        f"cannot move {ns}/{key} to {new}/{newkey}: another document is there (OliviaDB/oliviadb#537)"
                    ) from None
            client.state_delete(ns, key)
            moved += 1
    return moved
