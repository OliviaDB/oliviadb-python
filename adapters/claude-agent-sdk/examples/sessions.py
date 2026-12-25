# SPDX-License-Identifier: Apache-2.0
"""Session transcripts of the Claude Agent SDK in OliviaDB. Runs without an Anthropic key: it writes a
two-turn transcript to the store the way the SDK's mirror does (`append`), then reads it back with the
SDK's own store helpers, from a second store object as another host would.

With a key the same store is passed to `query()`:

    options = ClaudeAgentOptions(session_store=store)                       # mirror the session
    options = ClaudeAgentOptions(session_store=store, resume=session_id)    # resume it on any host
    # the cwd must match the first run's: the project key is the sanitised working directory

    OLIVIADB_SERVER_URL=... OLIVIADB_API_KEY=... python examples/sessions.py
"""

from __future__ import annotations

import asyncio
import os

from claude_agent_sdk import (
    get_session_messages_from_store,
    list_sessions_from_store,
    project_key_for_directory,
    rename_session_via_store,
)
from oliviadb import OliviaDbClient
from oliviadb_claude_agent_sdk import OliviaDBSessionStore

SID = "11111111-2222-4333-8444-555555555555"
DIR = "/work/helpdesk"


def entry(kind: str, n: int, text: str) -> dict[str, object]:
    return {
        "type": kind,
        "uuid": f"00000000-0000-4000-8000-{n:012d}",
        "parentUuid": None if n == 1 else f"00000000-0000-4000-8000-{n - 1:012d}",
        "sessionId": SID,
        "timestamp": f"2024-05-01T10:00:{n:02d}.000Z",
        "cwd": DIR,
        "isSidechain": False,
        "message": {"role": kind, "content": text if kind == "user" else [{"type": "text", "text": text}]},
    }


async def main() -> None:
    client = OliviaDbClient(os.environ["OLIVIADB_SERVER_URL"], api_key=os.environ["OLIVIADB_API_KEY"])
    root = ("claude-agent-sdk", "example")
    writer = OliviaDBSessionStore(client, root=root)
    key = {"project_key": project_key_for_directory(DIR), "session_id": SID}
    await writer.append(key, [entry("user", 1, "Where is my order?"), entry("assistant", 2, "It ships on Monday.")])  # type: ignore[arg-type]

    reader = OliviaDBSessionStore(client, root=root)  # another host
    await rename_session_via_store(reader, SID, "Order status", directory=DIR)
    for info in await list_sessions_from_store(reader, directory=DIR):
        print(info.session_id, info.summary)
    for m in await get_session_messages_from_store(reader, SID, directory=DIR):
        print(m.type, m.message["content"])


asyncio.run(main())
