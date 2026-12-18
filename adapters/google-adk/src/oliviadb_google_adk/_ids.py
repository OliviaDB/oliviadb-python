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
