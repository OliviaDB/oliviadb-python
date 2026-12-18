# SPDX-License-Identifier: Apache-2.0
"""ADK session service on OliviaDB agent state.

  <root>/<app>/sessions/<user>        key = session id -> {state, last_update_time, revision}
  <root>/<app>/events/<user>/<session> appended events (JSON of ADK's Event model)
  <root>/<app>/app                     key = "state" -> app-scoped state
  <root>/<app>/users                   key = user id -> user-scoped state
State documents are updated with compare-and-set on their version (retried). An event is
appended with one compare-and-set of the session document, which carries a revision: a Session
object that is behind storage (another writer appended since it was loaded) gets ADK's
StaleSessionError, as ADK's persistent services raise, and its event is not stored.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import uuid
from collections.abc import Callable, Sequence
from typing import Any

from google.adk.errors.already_exists_error import AlreadyExistsError
from google.adk.errors.session_not_found_error import SessionNotFoundError
from google.adk.events.event import Event
from google.adk.sessions.base_session_service import BaseSessionService, GetSessionConfig, ListSessionsResponse
from google.adk.sessions.session import Session
from google.adk.sessions.state import State
from oliviadb import OliviaDbClient, OliviaDbError
from pydantic_core import to_jsonable_python

from ._ids import _component, _uncomponent

try:
    from google.adk.errors._stale_session_error import StaleSessionError
except ImportError:  # an ADK without the class: the same type it later inherits from

    class StaleSessionError(ValueError):  # type: ignore[no-redef]
        pass


STALE_MESSAGE = (
    "The session has been modified in storage since it was loaded. "
    "Please reload the session before appending more events."
)
DELIVERED_TTL_MS = 24 * 3600 * 1000  # how long a delivered event is remembered, to ignore a re-delivery


def _json_safe_delta(state: dict) -> dict:
    """The state delta as {app, user, session} dicts of JSON values, split by ADK's key prefixes
    (`State`); a temp: key is dropped, and a value that is not JSON becomes its string form
    instead of failing the whole write, as ADK's persistent services do. Written with ADK's
    public `State` and pydantic, not ADK's private `_session_util`."""
    out: dict[str, dict[str, Any]] = {"app": {}, "user": {}, "session": {}}
    for k, v in (state or {}).items():
        if k.startswith(State.TEMP_PREFIX):
            continue
        if k.startswith(State.APP_PREFIX):
            scope, name = "app", k.removeprefix(State.APP_PREFIX)
        elif k.startswith(State.USER_PREFIX):
            scope, name = "user", k.removeprefix(State.USER_PREFIX)
        else:
            scope, name = "session", k
        try:
            out[scope][name] = to_jsonable_python(v)
        except Exception:
            out[scope][name] = str(v)
    return out


def _mark(session: Session, revision: int) -> Session:
    """ADK's own marker of the stored state a Session object was read at."""
    # an ADK without the marker: last_update_time is compared instead
    with contextlib.suppress(AttributeError, ValueError):
        session._storage_update_marker = str(revision)  # type: ignore[attr-defined]
    return session


class OliviaDBSessionService(BaseSessionService):
    def __init__(self, client: OliviaDbClient, *, root: Sequence[str] = ("google-adk",)):
        self.c = client
        self.root = list(root)

    def _p(self, app: str, *rest: str) -> list[str]:
        return [*self.root, *(_component(c) for c in (app, *rest))]

    def _update(self, ns: list[str], key: str, change: Callable[[dict], dict]) -> dict:
        """Read-modify-write of a JSON document with compare-and-set (retried on a conflict)."""
        for _ in range(20):
            cur = self.c.state_get(ns, key)
            new = change(dict(cur["value"]) if cur else {})
            try:
                self.c.state_put(ns, key, new, expected_version=cur["version"] if cur else 0, index=False)
                return new
            except OliviaDbError as e:
                if e.status != 409:
                    raise
        raise RuntimeError(f"too many concurrent updates of {ns}/{key}")

    def _app_state(self, app: str) -> dict:
        d = self.c.state_get(self._p(app, "app"), "state")
        return d["value"] if d else {}

    def _user_state(self, app: str, user: str) -> dict:
        d = self.c.state_get(self._p(app, "users"), _component(user))
        return d["value"] if d else {}

    def _merge(self, s: Session, app_state: dict | None = None, user_state: dict | None = None) -> Session:
        """Add the app and user scoped state (read once by a caller that merges many sessions)."""
        for k, v in (self._app_state(s.app_name) if app_state is None else app_state).items():
            s.state[State.APP_PREFIX + k] = v
        for k, v in (self._user_state(s.app_name, s.user_id) if user_state is None else user_state).items():
            s.state[State.USER_PREFIX + k] = v
        return s

    def _apply_scoped(self, app: str, user: str, deltas: dict) -> None:
        if deltas["app"]:
            self._update(self._p(app, "app"), "state", lambda d: {**d, **deltas["app"]})
        if deltas["user"]:
            self._update(self._p(app, "users"), _component(user), lambda d: {**d, **deltas["user"]})

    # ---- sync implementations (run on worker threads) -----------------------------

    def _create(self, app: str, user: str, state: dict | None, sid: str | None) -> Session:
        sid = (sid.strip() if sid else None) or str(uuid.uuid4())
        deltas = _json_safe_delta(state or {})
        doc = {"state": deltas["session"], "last_update_time": __import__("time").time(), "revision": 0}
        try:
            self.c.state_put(self._p(app, "sessions", user), sid, doc, expected_version=0, index=False)
        except OliviaDbError as e:
            if e.status == 409:
                raise AlreadyExistsError(f"Session with id {sid} already exists.") from None
            raise
        self._apply_scoped(app, user, deltas)
        s = Session(
            app_name=app, user_id=user, id=sid, state=dict(doc["state"]), last_update_time=doc["last_update_time"]
        )
        return self._merge(_mark(s, 0))

    def _events(self, app: str, user: str, sid: str) -> list[Event]:
        return [Event.model_validate(i["value"]) for i in self.c.iter_state_list(self._p(app, "events", user, sid))]

    def _get(self, app: str, user: str, sid: str, config: GetSessionConfig | None) -> Session | None:
        sid = sid.strip() if sid else sid
        d = self.c.state_get(self._p(app, "sessions", user), sid)
        if d is None:
            return None
        events = self._events(app, user, sid)
        if config:
            if config.after_timestamp is not None:
                events = [e for e in events if e.timestamp >= config.after_timestamp]
            if config.num_recent_events is not None:
                events = [] if config.num_recent_events == 0 else events[-config.num_recent_events :]
        s = Session(
            app_name=app,
            user_id=user,
            id=sid,
            state=dict(d["value"]["state"]),
            events=events,
            last_update_time=d["value"]["last_update_time"],
        )
        return self._merge(_mark(s, d["value"].get("revision", 0)))

    def _list(self, app: str, user: str | None) -> ListSessionsResponse:
        if user is None:
            users = sorted({_uncomponent(n[-1]) for n in self.c.iter_state_namespaces(prefix=self._p(app, "sessions"))})
        else:
            users = [user]
        out = []
        app_state = self._app_state(app)  # once for every session, and the user's state once per user
        for u in users:
            user_state = self._user_state(app, u)
            for i in self.c.iter_state_list(self._p(app, "sessions", u)):
                out.append(
                    self._merge(
                        _mark(
                            Session(
                                app_name=app,
                                user_id=u,
                                id=i["key"],
                                state=dict(i["value"]["state"]),
                                last_update_time=i["value"]["last_update_time"],
                            ),
                            i["value"].get("revision", 0),
                        ),
                        app_state,
                        user_state,
                    )
                )
        out.sort(key=lambda s: (s.last_update_time, s.user_id, s.id))
        return ListSessionsResponse(sessions=out)

    def _delete(self, app: str, user: str, sid: str) -> None:
        self.c.state_delete(self._p(app, "sessions", user), sid)
        self.c.state_delete(self._p(app, "events", user, sid), prefix=True)
        self.c.state_delete(self._p(app, "delivered", user, sid), prefix=True)

    def _store_event(self, session: Session, event: Event, stamp: float) -> bool:
        """Append the event and move the session document (state, time, revision) in one
        compare-and-set. ``stamp`` is the session's last_update_time before this event."""
        app, user, sid = session.app_name, session.user_id, session.id
        sns, ens = self._p(app, "sessions", user), self._p(app, "events", user, sid)
        cur = self.c.state_get(sns, sid)
        if cur is None:
            raise SessionNotFoundError(f"Session {sid} not found.")
        revision = int(cur["value"].get("revision", 0))
        marker = getattr(session, "_storage_update_marker", None)
        # a Session object that was not read from this service has no marker: compare times
        behind = marker != str(revision) if marker is not None else cur["value"]["last_update_time"] > stamp
        if behind:
            raise StaleSessionError(STALE_MESSAGE)
        doc = event.model_dump(mode="json", exclude_none=True)
        # The event is claimed first, by a document keyed by its content, put only if absent: of
        # two deliveries of one event (a retry, or two at once) exactly one writes, whatever a
        # reader of the log has seen of the first yet (OliviaDB/oliviadb#388).
        claim = hashlib.sha256(json.dumps(doc, sort_keys=True).encode()).hexdigest()
        cns = self._p(app, "delivered", user, sid)
        try:
            self.c.state_put(cns, claim, {"id": event.id}, expected_version=0, index=False, ttl_ms=DELIVERED_TTL_MS)
        except OliviaDbError as e:
            if e.status in (409, 412):
                return False
            raise
        try:
            self._write_event(session, event, doc, cur, ens, sns, sid, revision)
        except BaseException:
            with contextlib.suppress(Exception):
                self.c.state_delete(cns, claim)
            raise
        return True

    def _write_event(self, session, event, doc, cur, ens, sns, sid, revision) -> None:
        app, user = session.app_name, session.user_id
        key = self.c.state_append(ens, doc)["key"]
        deltas = _json_safe_delta(event.actions.state_delta if event.actions and event.actions.state_delta else {})
        new = {
            "state": {**cur["value"].get("state", {}), **deltas["session"]},
            "last_update_time": event.timestamp,
            "revision": revision + 1,
        }
        try:
            self.c.state_put(sns, sid, new, expected_version=cur["version"], index=False)
        except BaseException as e:
            with contextlib.suppress(Exception):  # the error below is the one to report
                self.c.state_delete(ens, key)
            if isinstance(e, OliviaDbError) and e.status == 409:
                raise StaleSessionError(STALE_MESSAGE) from None
            raise
        _mark(session, revision + 1)
        self._apply_scoped(app, user, deltas)

    # ---- BaseSessionService -----------------------------------------------------------

    async def create_session(
        self, *, app_name: str, user_id: str, state: dict[str, Any] | None = None, session_id: str | None = None
    ) -> Session:
        return await asyncio.to_thread(self._create, app_name, user_id, state, session_id)

    async def get_session(
        self, *, app_name: str, user_id: str, session_id: str, config: GetSessionConfig | None = None
    ) -> Session | None:
        return await asyncio.to_thread(self._get, app_name, user_id, session_id, config)

    async def list_sessions(self, *, app_name: str, user_id: str | None = None) -> ListSessionsResponse:
        return await asyncio.to_thread(self._list, app_name, user_id)

    async def delete_session(self, *, app_name: str, user_id: str, session_id: str) -> None:
        await asyncio.to_thread(self._delete, app_name, user_id, session_id)

    async def get_user_state(self, *, app_name: str, user_id: str) -> dict[str, Any]:
        return await asyncio.to_thread(self._user_state, app_name, user_id)

    async def append_event(self, session: Session, event: Event) -> Event:
        if event.partial:
            return event
        if (
            await asyncio.to_thread(
                self.c.state_get, self._p(session.app_name, "sessions", session.user_id), session.id
            )
            is None
        ):
            raise SessionNotFoundError(f"Session {session.id} not found.")
        # A write that is refused must not leave the caller's session ahead of storage.
        events, state, stamp = len(session.events), dict(session.state), session.last_update_time
        event = await super().append_event(session=session, event=event)
        session.last_update_time = event.timestamp
        try:
            stored = await asyncio.to_thread(self._store_event, session, event, stamp)
            if not stored:
                # InMemorySessionService ignores a re-delivered event (the same id and fields): a
                # caller that retries neither applies the state delta twice nor duplicates the entry.
                del session.events[events:]
                session.state.clear()
                session.state.update(state)
                session.last_update_time = stamp
        except BaseException:
            del session.events[events:]
            session.state.clear()
            session.state.update(state)
            session.last_update_time = stamp
            raise
        return event
