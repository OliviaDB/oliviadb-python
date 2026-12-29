# SPDX-License-Identifier: Apache-2.0
"""A token given as a function (OliviaDB/oliviadb#1153): the clients ask it again shortly before the
token ends and after a 401, one call for all the threads or tasks that wait.

The rules, the same in every SDK:

* The token is kept until it is due: with a JWT that says ``exp``, when a fifth of the lifetime it had
  when it came (30 seconds at most) is left. A token with no ``exp`` that can be read, or whose
  ``exp`` has passed by the local clock when it comes (the clocks differ), is kept until a 401.
* A 401 drops the token the refused request carried, and only that one. The function is asked
  again, and the request is sent once more if it now gives another token. A 401 is answered before
  any work is done, so this is safe for a write.
* A function that fails while the token is only due leaves the old one in use and is asked again
  five seconds later. Without a token its exception reaches the caller.
"""

from __future__ import annotations

import asyncio
import base64
import inspect
import json
import threading
import time
from collections.abc import Awaitable, Callable
from typing import cast

#: A credential: the token, or the function that gives it.
Token = str | Callable[[], str]
AsyncToken = str | Callable[[], str] | Callable[[], Awaitable[str]]

_MARGIN = 30.0
_AFTER_FAILURE = 5.0


def _expiry(token: str) -> float | None:
    """``exp`` of a JWT (RFC 7519 4.1.4), seconds since the epoch; None when it cannot be read. The
    signature is not looked at: the server does that."""
    parts = token.split(".")
    if len(parts) != 3:
        return None
    try:
        claims = json.loads(base64.urlsafe_b64decode(parts[1] + "=" * (-len(parts[1]) % 4)))
        exp = claims["exp"]
    except (ValueError, KeyError, TypeError):
        return None
    return float(exp) if isinstance(exp, (int, float)) and not isinstance(exp, bool) else None


class _Kept:
    def __init__(self) -> None:
        self.token: str | None = None
        self.refresh_at: float | None = None  # monotonic

    def due(self) -> bool:
        return self.token is None or (self.refresh_at is not None and time.monotonic() >= self.refresh_at)

    def take(self, token: object) -> str:
        if inspect.iscoroutine(token):
            token.close()
            raise TypeError("the token function is async: a blocking client needs a plain function")
        if not isinstance(token, str) or not token:
            raise TypeError("the token function must give a non-empty str")
        self.token, self.refresh_at = token, None
        exp = _expiry(token)
        if exp is not None and (lifetime := exp - time.time()) > 0:
            self.refresh_at = time.monotonic() + lifetime - min(_MARGIN, lifetime / 5)
        return token

    def failed(self) -> str:
        """In a handler of the function's exception: the old token if there is one, else the
        exception goes on."""
        if self.token is None:
            raise
        self.refresh_at = time.monotonic() + _AFTER_FAILURE
        return self.token


class TokenSource:
    """The token of a blocking client. Thread-safe."""

    def __init__(self, function: Callable[[], str]) -> None:
        if inspect.iscoroutinefunction(function):
            raise TypeError("the token function is async: a blocking client needs a plain function")
        self._function = function
        self._kept = _Kept()
        self._lock = threading.Lock()

    def get(self) -> str:
        kept = self._kept
        token = kept.token
        if token is not None and not kept.due():
            return token
        with self._lock:  # one refresh for all who wait
            if kept.token is not None and not kept.due():
                return kept.token
            try:
                return kept.take(self._function())
            except Exception:
                return kept.failed()

    def due(self, token: str) -> bool:
        """Whether a connection that was opened with ``token`` should be opened again."""
        return self.get() != token

    def rejected(self, token: str) -> None:
        with self._lock:
            if self._kept.token == token:
                self._kept.token = None


class AsyncTokenSource:
    """The token of an asyncio client. ``function`` may be a coroutine function; a plain one runs on a
    worker thread, so that asking an identity provider does not stop the loop."""

    def __init__(self, function: Callable[[], str] | Callable[[], Awaitable[str]]) -> None:
        self._function = function
        self._kept = _Kept()
        self._lock = asyncio.Lock()

    async def _ask(self) -> str:
        f = self._function
        if inspect.iscoroutinefunction(f):
            return cast(str, await f())
        got = await asyncio.to_thread(f)
        return cast(str, await got if inspect.isawaitable(got) else got)

    async def get(self) -> str:
        kept = self._kept
        if kept.token is not None and not kept.due():
            return kept.token
        async with self._lock:
            if kept.token is not None and not kept.due():
                return kept.token
            try:
                return kept.take(await self._ask())
            except Exception:
                return kept.failed()

    async def due(self, token: str) -> bool:
        return await self.get() != token

    def rejected(self, token: str) -> None:
        if self._kept.token == token:
            self._kept.token = None
