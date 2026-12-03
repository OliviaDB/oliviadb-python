# SPDX-License-Identifier: Apache-2.0
"""LlamaIndex `Memory` on OliviaDB (interfaces of llama-index-core 0.14.26):

* `OliviaDBChatStore` (`AsyncDBChatStore`): the short-term chat history of a session as OliviaDB
  agent-state documents (active and archived messages, oldest first);
* `OliviaDBMemoryBlock` (`BaseMemoryBlock`): long-term memory in OliviaDB's agent memory: messages
  flushed from short-term memory are remembered as episodes, and the block returns what
  OliviaDB recalls for the latest message within a token budget.

    memory = Memory.from_defaults(session_id="u1", chat_store=OliviaDBChatStore(client),
                                  memory_blocks=[OliviaDBMemoryBlock(client=client)])
"""

from .blocks import OliviaDBMemoryBlock
from .chat_store import OliviaDBChatStore

__all__ = ["OliviaDBChatStore", "OliviaDBMemoryBlock"]
