# SPDX-License-Identifier: Apache-2.0
"""LangChain components on OliviaDB agent state: a vector store (`OliviaDBVectorStore`, langchain-core's
`VectorStore`) and a chat message history (`OliviaDBChatMessageHistory`, `BaseChatMessageHistory`).

    from oliviadb import OliviaDbClient
    from langchain_oliviadb import OliviaDBVectorStore, OliviaDBChatMessageHistory
    oliviadb = OliviaDbClient("https://oliviadb.example:8443", token=...)
    store = OliviaDBVectorStore(oliviadb, embeddings)
    history = OliviaDBChatMessageHistory(oliviadb, session_id="user-1")

Interfaces as published in langchain-core 1.9.5 (checked by the langchain-tests 1.2.0 vector store
suite and this package's tests).
"""

from .chat_message_histories import OliviaDBChatMessageHistory
from .vectorstores import OliviaDBVectorStore

__all__ = ["OliviaDBChatMessageHistory", "OliviaDBVectorStore"]
