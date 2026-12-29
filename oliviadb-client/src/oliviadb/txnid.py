# SPDX-License-Identifier: Apache-2.0
"""Transaction handles (spec ``native-protocol.md`` 4.15, capability ``txn.id``): one string a write can
be asked about, ``base64url(0x01 | 16 random bytes | route)`` without padding."""

from __future__ import annotations

import base64
import secrets
from collections.abc import Iterable, Mapping
from typing import Any

CAPABILITY = "txn.id"


def new_txn_id(*paths: Any) -> str:
    """A fresh transaction handle, to store before the write is sent (``txn_id=``). ``paths``: the typed
    paths (or path texts) the write is about, in the order of its operations; the first one with a literal
    type and key is the handle's route.

    >>> handle = new_txn_id("Customer/C1")
    >>> len(handle) > 20
    True
    """
    raw = b"\x01" + secrets.token_bytes(16) + txn_route(paths).encode()
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()


def txn_route(paths: Iterable[Any]) -> str:
    """``/TYPE/KEY`` of the first path whose first two segments are written literally (not empty, no
    ``+``, ``$`` or ``*``) and give at most 2048 bytes; empty when there is none.

    >>> txn_route(["Customer/C1/Account/A1"])
    '/Customer/C1'
    """
    for p in paths:
        text = p if isinstance(p, str) else str(getattr(getattr(p, "path", p), "text", ""))
        parts = text.lstrip("/").split("/")[:2]
        if len(parts) == 2 and all(s and not any(c in s for c in "+$*") for s in parts):
            route = "/" + "/".join(parts)
            if len(route.encode()) <= 2048:
                return route
    return ""


def is_write(method: str, path: str) -> bool:
    """Whether a request of the HTTP API writes nodes: ``POST /v1/txn`` or a write of one node.

    >>> is_write("POST", "/v1/txn")
    True
    >>> is_write("GET", "/v1/aggregates/Customer/C1")
    False
    """
    path = path.split("?", 1)[0]
    if method == "POST" and path == "/v1/txn":
        return True
    return method in ("POST", "PUT", "PATCH", "DELETE") and path.startswith("/v1/aggregates/")


def op_paths(body: Mapping[str, Any] | None) -> list[str]:
    """The paths of a transaction's operations, in request order.

    >>> op_paths({"ops": [{"op": "insert", "path": "Customer/C1"}]})
    ['Customer/C1']
    """
    ops = (body or {}).get("ops")
    return [str(o.get("path", "")) for o in ops if isinstance(o, Mapping)] if isinstance(ops, list) else []
