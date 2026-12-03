# SPDX-License-Identifier: Apache-2.0
"""Google ADK services on OliviaDB (interfaces of google-adk 2.15.1):

* `OliviaDBSessionService` (`BaseSessionService`): sessions, their events and the session,
  user (`user:`) and app (`app:`) state scopes, kept as OliviaDB agent-state documents, with
  the behaviour of ADK's `InMemorySessionService` (temp state not kept, event filters,
  state merge, ordering of listings).
* `OliviaDBMemoryService` (`BaseMemoryService`): long-term memory per app and user; events are
  stored as searchable documents and found by OliviaDB's ranked search (BM25 and the server's
  embedder) instead of the in-memory service's keyword count.

    runner = Runner(agent=agent, app_name="support",
                    session_service=OliviaDBSessionService(client), memory_service=OliviaDBMemoryService(client))
"""

from .memory import OliviaDBMemoryService
from .sessions import OliviaDBSessionService

__all__ = ["OliviaDBMemoryService", "OliviaDBSessionService"]
