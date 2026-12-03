# SPDX-License-Identifier: Apache-2.0
"""ADK session service on OliviaDB agent state.

  <root>/<app>/sessions/<user>        key = session id -> {state, last_update_time}
  <root>/<app>/events/<user>/<session> appended events (JSON of ADK's Event model)
  <root>/<app>/app                     key = "state" -> app-scoped state
  <root>/<app>/users                   key = user id -> user-scoped state
State documents are updated with compare-and-set on their version (retried).
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Callable, Sequence
from typing import Any

from google.adk.errors.already_exists_error import AlreadyExistsError
from google.adk.errors.session_not_found_error import SessionNotFoundError
from google.adk.events.event import Event
from google.adk.sessions import _session_util
from google.adk.sessions.base_session_service import BaseSessionService, GetSessionConfig, ListSessionsResponse
from google.adk.sessions.session import Session
from google.adk.sessions.state import State
from oliviadb import OliviaDbClient, OliviaDbError


class OliviaDBSessionService(BaseSessionService):
    def __init__(self, client: OliviaDbClient, *, root: Sequence[str] = ("google-adk",)):
        self.c = client
        self.root = list(root)

    def _p(self, app: str, *rest: str) -> list[str]:
        return [*self.root, app, *rest]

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
        d = self.c.state_get(self._p(app, "users"), user)
        return d["value"] if d else {}

    def _merge(self, s: Session) -> Session:
        for k, v in self._app_state(s.app_name).items():
            s.state[State.APP_PREFIX + k] = v
        for k, v in self._user_state(s.app_name, s.user_id).items():
            s.state[State.USER_PREFIX + k] = v
        return s

    def _apply_scoped(self, app: str, user: str, deltas: dict) -> None:
        if deltas["app"]:
            self._update(self._p(app, "app"), "state", lambda d: {**d, **deltas["app"]})
        if deltas["user"]:
            self._update(self._p(app, "users"), user, lambda d: {**d, **deltas["user"]})

    # ---- sync implementations (run on worker threads) -----------------------------

    def _create(self, app: str, user: str, state: dict | None, sid: str | None) -> Session:
        sid = (sid.strip() if sid else None) or str(uuid.uuid4())
        deltas = _session_util.extract_state_delta(state or {})
        doc = {"state": deltas["session"], "last_update_time": __import__("time").time()}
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
        return self._merge(s)

    def _events(self, app: str, user: str, sid: str) -> list[Event]:
        out: list[Event] = []
        after = None
        while True:
            page = self.c.state_list(self._p(app, "events", user, sid), after=after, limit=500)
            out.extend(Event.model_validate(i["value"]) for i in page)
            if len(page) < 500:
                return out
            after = page[-1]["key"]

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
        return self._merge(s)

    def _list(self, app: str, user: str | None) -> ListSessionsResponse:
        if user is None:
            users = sorted({n[-1] for n in self.c.state_namespaces(prefix=self._p(app, "sessions"), limit=100000)})
        else:
            users = [user]
        out = []
        for u in users:
            after = None
            while True:
                page = self.c.state_list(self._p(app, "sessions", u), after=after, limit=500)
                for i in page:
                    out.append(
                        self._merge(
                            Session(
                                app_name=app,
                                user_id=u,
                                id=i["key"],
                                state=dict(i["value"]["state"]),
                                last_update_time=i["value"]["last_update_time"],
                            )
                        )
                    )
                if len(page) < 500:
                    break
                after = page[-1]["key"]
        out.sort(key=lambda s: (s.last_update_time, s.user_id, s.id))
        return ListSessionsResponse(sessions=out)

    def _delete(self, app: str, user: str, sid: str) -> None:
        self.c.state_delete(self._p(app, "sessions", user), sid)
        self.c.state_delete(self._p(app, "events", user, sid), prefix=True)

    def _store_event(self, session: Session, event: Event) -> None:
        app, user, sid = session.app_name, session.user_id, session.id
        if self.c.state_get(self._p(app, "sessions", user), sid) is None:
            raise SessionNotFoundError(f"Session {sid} not found.")
        self.c.state_append(self._p(app, "events", user, sid), event.model_dump(mode="json", exclude_none=True))
        deltas = _session_util.extract_state_delta(
            event.actions.state_delta if event.actions and event.actions.state_delta else {}
        )
        self._update(
            self._p(app, "sessions", user),
            sid,
            lambda d: {"state": {**d.get("state", {}), **deltas["session"]}, "last_update_time": event.timestamp},
        )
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
        event = await super().append_event(session=session, event=event)
        session.last_update_time = event.timestamp
        await asyncio.to_thread(self._store_event, session, event)
        return event
