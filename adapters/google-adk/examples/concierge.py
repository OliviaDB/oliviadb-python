# SPDX-License-Identifier: Apache-2.0
"""An ADK agent whose sessions, user state and long-term memory live in OliviaDB. The agent is
a small rule-based one (no model or API key needed): it keeps the user's name in user
state, answers with what it remembers, and searches long-term memory across sessions.

    OLIVIADB_SERVER_URL=... OLIVIADB_API_KEY=... python examples/concierge.py
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import AsyncGenerator

from google.adk.agents import BaseAgent
from google.adk.agents.invocation_context import InvocationContext
from google.adk.events.event import Event
from google.adk.events.event_actions import EventActions
from google.adk.runners import Runner
from google.genai import types
from oliviadb import OliviaDbClient
from oliviadb_google_adk import OliviaDBMemoryService, OliviaDBSessionService


def say(author: str, text: str, **delta) -> Event:
    return Event(
        author=author,
        content=types.Content(role="model", parts=[types.Part(text=text)]),
        actions=EventActions(state_delta=delta) if delta else EventActions(),
    )


class Concierge(BaseAgent):
    async def _run_async_impl(self, ctx: InvocationContext) -> AsyncGenerator[Event, None]:
        text = ctx.user_content.parts[0].text if ctx.user_content and ctx.user_content.parts else ""
        low = text.lower()
        if low.startswith("my name is "):
            name = text[11:].strip(". ")
            yield say(self.name, f"Nice to meet you, {name}.", **{"user:name": name})
        elif low.startswith("what do you remember about "):
            res = await ctx.memory_service.search_memory(
                app_name=ctx.session.app_name, user_id=ctx.session.user_id, query=text[27:]
            )
            found = res.memories[0].content.parts[0].text if res.memories else "nothing"
            yield say(self.name, f"I remember: {found}")
        else:
            name = ctx.session.state.get("user:name", "stranger")
            yield say(self.name, f"Hello {name}, this session has {len(ctx.session.events)} events.")


def runner(client: OliviaDbClient, root=("google-adk", "example")) -> Runner:
    return Runner(
        agent=Concierge(name="concierge"),
        app_name="concierge",
        session_service=OliviaDBSessionService(client, root=root),
        memory_service=OliviaDBMemoryService(client, root=root),
    )


async def ask(r: Runner, user: str, session: str, text: str) -> str:
    out = ""
    async for ev in r.run_async(
        user_id=user, session_id=session, new_message=types.Content(role="user", parts=[types.Part(text=text)])
    ):
        if ev.content and ev.content.parts and ev.content.parts[0].text:
            out = ev.content.parts[0].text
    return out


async def main():
    r = runner(OliviaDbClient(os.environ["OLIVIADB_SERVER_URL"], api_key=os.environ["OLIVIADB_API_KEY"]))
    s = await r.session_service.create_session(app_name="concierge", user_id="u1")
    for t in ["My name is Ada.", "I am allergic to peanuts.", "hi"]:
        print(await ask(r, "u1", s.id, t))
    await r.memory_service.add_session_to_memory(
        await r.session_service.get_session(app_name="concierge", user_id="u1", session_id=s.id)
    )
    s2 = await r.session_service.create_session(app_name="concierge", user_id="u1")
    print(await ask(r, "u1", s2.id, "What do you remember about allergies"))


if __name__ == "__main__":
    asyncio.run(main())
