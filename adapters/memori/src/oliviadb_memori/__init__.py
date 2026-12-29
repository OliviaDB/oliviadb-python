# SPDX-License-Identifier: Apache-2.0
"""Memori BYODB on OliviaDB (memori 3.3.6): `OliviaDBConnection` is a connection for
``Memori(conn=...)``; importing this module registers its storage adapter and driver.

Interface: ``memori.storage._registry.Registry.register_adapter`` / ``register_driver`` and the
classes of ``memori.storage._base``
(https://github.com/MemoriLabs/Memori/tree/main/memori/storage), the registry Memori's own
database drivers use; what each call does follows Memori's SQLite driver
(``memori/storage/drivers/sqlite/_driver.py``), and the tests compare the two.

    from oliviadb_memori import OliviaDBConnection
    mem = Memori(conn=OliviaDBConnection(client)).llm.register(openai_client)
    mem.attribution(entity_id="ann", process_id="assistant")
    mem.config.storage.build()

Records are state documents under ``(*root, ...)``; see the README. Ids are integers from a
counter per table, as Memori expects. Writes are single documents or compare-and-swap loops:
there is no transaction over several records, so `commit` and `rollback` do nothing, as in
Memori's MongoDB driver.
"""

from __future__ import annotations

import hashlib
import random
import time
from collections.abc import Callable, Sequence
from datetime import datetime, timezone
from typing import Any, ClassVar
from uuid import uuid4

from memori._utils import generate_uniq
from memori.storage._base import (
    BaseConversation,
    BaseConversationMessage,
    BaseConversationMessages,
    BaseEntity,
    BaseEntityFact,
    BaseKnowledgeGraph,
    BaseProcess,
    BaseProcessAttribute,
    BaseSchema,
    BaseSchemaVersion,
    BaseSession,
    BaseStorageAdapter,
)
from memori.storage._registry import Registry
from oliviadb import OliviaDbClient, OliviaDbError

__all__ = ["OliviaDBConnection"]

_TRIES = 50


class OliviaDBConnection:
    """What Memori takes as ``conn``: a client and the namespace of one Memori database. The
    client's key needs read and write only, never admin."""

    def __init__(self, client: OliviaDbClient, *, root: Sequence[str] = ("memori",)):
        self.client = client
        self.root = list(root)

    def ns(self, *parts: object) -> list[str]:
        """Build a state namespace list beneath ``root`` by appending stringified ``parts``."""
        return [*self.root, *(str(p) for p in parts)]

    def get(self, ns: list[str], key: object) -> dict[str, Any] | None:
        """Read one document value at ``(ns, key)``, or return ``None`` if absent."""
        d = self.client.state_get(ns, str(key))
        return None if d is None else d["value"]

    def put(self, ns: list[str], key: object, value: Any) -> None:
        """Write ``value`` at ``(ns, key)`` without full-text indexing."""
        self.client.state_put(ns, str(key), value, index=False)

    def get_or_create(self, ns: list[str], key: object, make: Callable[[], dict[str, Any]]) -> dict[str, Any]:
        """The document at ``key``; written from ``make()`` if there is none. Writers of the same
        key at once all get the document that was stored."""
        made: dict[str, Any] | None = None
        for attempt in range(_TRIES):
            row = self.get(ns, key)
            if row is not None:
                return row
            if made is None:
                made = make()
            try:
                self.client.state_put(ns, str(key), made, index=False, expected_revision=0)
                return made
            except OliviaDbError as e:
                # 412: there is one now; 409: a write of the same moment, maybe not yet visible
                if e.status not in (409, 412):
                    raise
            _pause(attempt)
        raise RuntimeError(f"{'/'.join(ns)}/{key} is being changed by others: write given up")

    def change(self, ns: list[str], key: object, fn: Callable[[dict[str, Any] | None], Any]) -> None:
        """Read, apply ``fn`` and write if the document did not change meanwhile."""
        for attempt in range(_TRIES):
            d = self.client.state_get(ns, str(key))
            value = fn(None if d is None else d["value"])
            if value is None:
                return
            try:
                self.client.state_put(
                    ns, str(key), value, index=False, expected_revision=0 if d is None else d["version"]
                )
                return
            except OliviaDbError as e:
                if e.status not in (409, 412):
                    raise
            _pause(attempt)
        raise RuntimeError(f"{'/'.join(ns)}/{key} is being changed by others: write given up")

    def rows(self, ns: list[str]) -> list[dict[str, Any]]:
        """Return all document values stored in namespace ``ns``."""
        return [d["value"] for d in self.client.iter_state_list(ns)]

    def next_id(self, table: str) -> int:
        """Atomically increment and return the next integer id for ``table``."""
        # The server adds in one transaction of its own, however many writers there are.
        r = self.client.state_update(self.ns("ids"), table, [{"op": "inc", "path": "/n", "by": 1}])
        return int(r["value"]["n"])


def _pause(attempt: int) -> None:
    time.sleep(random.uniform(0, 0.002 * min(attempt + 1, 50)))  # writers of one record take turns


def _now() -> str:
    """UTC in the form of SQLite's ``datetime('now')``."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _hash(*parts: object) -> str:
    return hashlib.sha256("\0".join(str(p) for p in parts).encode()).hexdigest()


class _Part:
    def __init__(self, adapter: BaseStorageAdapter):
        self.conn = adapter

    @property
    def db(self) -> OliviaDBConnection:
        db: OliviaDBConnection = self.conn.conn
        return db


class _Named(_Part):
    """A row per external name with an id: entities and processes."""

    table = ""

    def create(self, external_id: str) -> int:
        row = self.db.get_or_create(
            self.db.ns(self.table),
            _hash(external_id),
            lambda: {
                "id": self.db.next_id(self.table),
                "uuid": str(uuid4()),
                "external_id": external_id,
                "date_created": _now(),
            },
        )
        return int(row["id"])


class Entity(_Named, BaseEntity):
    table = "entity"


class Process(_Named, BaseProcess):
    table = "process"


class Session(_Part, BaseSession):
    def create(self, uuid: str, entity_id: int, process_id: int) -> int:
        row = self.db.get_or_create(
            self.db.ns("session"),
            _hash(uuid),
            lambda: {
                "id": self.db.next_id("session"),
                "uuid": str(uuid),
                "entity_id": entity_id,
                "process_id": process_id,
                "date_created": _now(),
            },
        )
        return int(row["id"])

    def read(self, uuid: str) -> int | None:
        row = self.db.get(self.db.ns("session"), _hash(uuid))
        return None if row is None else int(row["id"])


class ConversationMessage(_Part, BaseConversationMessage):
    def create(self, conversation_id: int, role: str, type: str, content: str) -> None:
        self.db.client.state_append(
            self.db.ns("message", conversation_id),
            {"uuid": str(uuid4()), "role": role, "type": type, "content": content, "date_created": _now()},
        )


class ConversationMessages(_Part, BaseConversationMessages):
    def read(self, conversation_id: int) -> list[dict[str, Any]]:
        rows = self.db.rows(self.db.ns("message", conversation_id))
        return [{"content": r["content"], "role": r["role"]} for r in rows]


class Conversation(_Part, BaseConversation):
    def __init__(self, adapter: BaseStorageAdapter):
        super().__init__(adapter)
        self.message = ConversationMessage(adapter)
        self.messages = ConversationMessages(adapter)

    def create(self, session_id: int, timeout_minutes: int) -> int:
        """One conversation per session, as the SQL drivers' unique ``session_id`` makes it."""
        made: list[int] = []

        def make() -> dict[str, Any]:
            row = {
                "id": self.db.next_id("conversation"),
                "uuid": str(uuid4()),
                "session_id": session_id,
                "summary": None,
                "date_created": _now(),
                "date_updated": None,
            }
            # before the index: a reader that finds the id finds the conversation
            self.db.put(self.db.ns("conversation"), row["id"], row)
            made.append(int(str(row["id"])))
            return {"id": row["id"]}

        found = self.db.get_or_create(self.db.ns("conversation_by_session"), session_id, make)
        for unused in made:
            if unused != found["id"]:  # another writer's conversation is the session's
                self.db.client.state_delete(self.db.ns("conversation"), str(unused))
        return int(found["id"])

    def update(self, id: int, summary: str) -> Conversation:
        if summary is not None:
            self.db.change(self.db.ns("conversation"), id, lambda v: None if v is None else {**v, "summary": summary})
        return self

    def read(self, id: int) -> dict[str, Any] | None:
        row = self.db.get(self.db.ns("conversation"), id)
        return None if row is None else dict(row)

    def read_id_by_session_id(self, session_id: int) -> int | None:
        row = self.db.get(self.db.ns("conversation_by_session"), session_id)
        return None if row is None else int(row["id"])


class EntityFact(_Part, BaseEntityFact):
    def create(
        self,
        entity_id: int,
        facts: list[str],
        fact_embeddings: list[list[float]] | None = None,
        conversation_id: int | None = None,
    ) -> EntityFact:
        ns = self.db.ns("fact", entity_id)
        for i, fact in enumerate(facts or []):
            embedding = fact_embeddings[i] if fact_embeddings and i < len(fact_embeddings) else []
            uniq = generate_uniq([fact])
            new_id = None
            if self.db.get(ns, uniq) is None:
                new_id = self.db.next_id("fact")
                # before the fact itself: an id with no fact is passed over when read
                self.db.put(self.db.ns("fact_id"), new_id, {"entity_id": entity_id, "uniq": uniq})

            def merge(
                v: dict[str, Any] | None,
                fact: str = fact,
                embedding: list[float] = embedding,
                new_id: int | None = new_id,
            ) -> dict[str, Any]:
                if v is None:
                    assert new_id is not None, "the fact was deleted while it was written"
                    v = {
                        "id": new_id,
                        "uuid": str(uuid4()),
                        "content": fact,
                        "embedding": [float(x) for x in embedding],
                        "num_times": 1,
                        "date_created": _now(),
                        "conversations": [],
                    }
                else:
                    v["num_times"] += 1
                v["date_last_time"] = _now()
                if conversation_id is not None and conversation_id not in v["conversations"]:
                    v["conversations"].append(conversation_id)
                return v

            self.db.change(ns, uniq, merge)
        return self

    def get_embeddings(self, entity_id: int, limit: int = 1000) -> list[dict[str, Any]]:
        rows = self.db.rows(self.db.ns("fact", entity_id))
        rows.sort(key=lambda r: (r["date_last_time"], r["num_times"], r["id"]), reverse=True)
        return [{"id": r["id"], "content_embedding": r["embedding"]} for r in rows[:limit]]

    def get_facts_by_ids(self, fact_ids: list[int]) -> list[dict[str, Any]]:
        out = []
        for fid in fact_ids:
            where = self.db.get(self.db.ns("fact_id"), fid)
            if where is None:
                continue
            r = self.db.get(self.db.ns("fact", where["entity_id"]), where["uniq"])
            if r is None or r["id"] != fid:
                continue
            summaries = []
            for cid in r["conversations"]:
                c = self.db.get(self.db.ns("conversation"), cid)
                if c is not None and c["summary"]:
                    summaries.append({"content": c["summary"], "date_created": c["date_updated"] or c["date_created"]})
            out.append(
                {"id": r["id"], "content": r["content"], "date_created": r["date_created"], "summaries": summaries}
            )
        return out

    def delete_by_entity(self, entity_id: int) -> EntityFact:
        for r in self.db.rows(self.db.ns("fact", entity_id)):
            self.db.client.state_delete(self.db.ns("fact_id"), str(r["id"]))
        self.db.client.state_clear(self.db.ns("fact", entity_id))
        return self


class KnowledgeGraph(_Part, BaseKnowledgeGraph):
    """Triples of an entity, each with its subject, predicate and object written in it."""

    def create(self, entity_id: int, semantic_triples: list[Any]) -> KnowledgeGraph:
        for t in semantic_triples or []:
            if entity_id is None:
                continue
            row = {
                "subject_name": t.subject_name,
                "subject_type": t.subject_type,
                "predicate": t.predicate,
                "object_name": t.object_name,
                "object_type": t.object_type,
            }

            def merge(v: dict[str, Any] | None, row: dict[str, Any] = row) -> dict[str, Any]:
                return {**row, "num_times": (v["num_times"] if v else 0) + 1, "date_last_time": _now()}

            self.db.change(self.db.ns("graph", entity_id), _hash(*row.values()), merge)
        return self

    def delete_by_entity(self, entity_id: int) -> KnowledgeGraph:
        self.db.client.state_clear(self.db.ns("graph", entity_id))
        return self


class ProcessAttribute(_Part, BaseProcessAttribute):
    def create(self, process_id: int, attributes: list[str]) -> ProcessAttribute:
        for a in attributes or []:

            def merge(v: dict[str, Any] | None, a: str = a) -> dict[str, Any]:
                return {"content": a, "num_times": (v["num_times"] if v else 0) + 1, "date_last_time": _now()}

            self.db.change(self.db.ns("attribute", process_id), generate_uniq([a]), merge)
        return self


class SchemaVersion(_Part, BaseSchemaVersion):
    def create(self, num: int) -> None:
        self.db.put(self.db.ns("schema"), "version", {"num": num})

    def delete(self) -> None:
        self.db.client.state_delete(self.db.ns("schema"), "version")

    def read(self) -> int | None:
        v = self.db.get(self.db.ns("schema"), "version")
        return None if v is None else int(v["num"])


class Schema(_Part, BaseSchema):
    def __init__(self, adapter: BaseStorageAdapter):
        super().__init__(adapter)
        self.version = SchemaVersion(adapter)


@Registry.register_adapter(lambda conn: isinstance(conn, OliviaDBConnection))
class Adapter(BaseStorageAdapter):
    """Memori's storage adapter: each call goes to the server at once."""

    def execute(self, *args: Any, **kwargs: Any) -> None:
        raise NotImplementedError("OliviaDB storage has no query language to execute")

    def commit(self) -> None:
        pass

    def flush(self) -> None:
        pass

    def rollback(self) -> None:
        pass

    def close(self) -> None:  # the client belongs to the application and is used again
        pass

    def get_dialect(self) -> str:
        return "oliviadb"


@Registry.register_driver("oliviadb")
class Driver:
    migrations: ClassVar[dict[int, list[Any]]] = {1: []}  # nothing to create: documents need no tables
    requires_rollback_on_error = False

    def __init__(self, adapter: BaseStorageAdapter):
        self.conversation = Conversation(adapter)
        self.entity = Entity(adapter)
        self.entity_fact = EntityFact(adapter)
        self.knowledge_graph = KnowledgeGraph(adapter)
        self.process = Process(adapter)
        self.process_attribute = ProcessAttribute(adapter)
        self.schema = Schema(adapter)
        self.session = Session(adapter)
