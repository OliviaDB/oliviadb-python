# SPDX-License-Identifier: Apache-2.0
"""Agno on OliviaDB (agno 3.3.5): `OliviaDb`, an Agno database (`agno.db.base.BaseDb`) for the
sessions, runs, user memories, metrics, evals, knowledge content and traces of agents, teams and
workflows: ``Agent(db=OliviaDb(client))``.

Interface: https://docs.agno.com/database/overview (a database is passed as ``db=``), and
https://docs.agno.com/reference/storage/json for the file database this one follows: `OliviaDb`
is Agno's own `JsonDb` with the table files replaced by OliviaDB documents, so every `BaseDb`
method (all 82 abstract ones included) is Agno's own code, and the tests compare the two.

    db = OliviaDb(OliviaDbClient(url, api_key=key))
    agent = Agent(model=..., db=db, add_history_to_context=True)

How a table is stored: each row of an Agno table is a document of the namespace
``[*root, "t", <table>]`` (key: the row's identity, a hash for the metrics tables whose identity is
several columns), holding the row as JSON text (the server's JSON round trip of a float is not exact
to the last digit) and its position. A write reads nothing of its own: like `JsonDb` it is given the
whole table, and it writes the rows that changed and deletes the rows that the table it read last
had and this one does not. Two processes that change different rows therefore both keep their
changes. A row larger than a document is stored as several chunks, switched in by one write of its
head. Conditional table writes (`if_generation_match`, used by the metrics refresh) compare and swap
a generation document.
"""

from __future__ import annotations

import hashlib
import json
import tempfile
import threading
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from agno.db.json import JsonDb
from agno.db.migrations.manager import MigrationManager
from agno.db.utils import AGGREGATE_METRICS_KEY_COLUMNS, COMPONENT_METRICS_KEY_COLUMNS
from oliviadb import OliviaDbClient, OliviaDbError

__all__ = ["OliviaDb"]

# The server takes request bodies of at most 1 MiB; escaping can make JSON text up to six times
# longer inside a request, so a chunk of a row is this many characters.
_CHUNK = 120_000
_REQUEST = 500_000
_CAS_TRIES = 50

_Seen = dict[str, tuple[str, int, str, int]]  # row key -> (fingerprint, order, version token, chunks)


class OliviaDb(JsonDb):
    """Agno database in OliviaDB agent state. See the module docstring."""

    def __init__(
        self,
        client: OliviaDbClient,
        *,
        root: Sequence[str] = ("agno",),
        lock_dir: str | None = None,
        session_table: str | None = None,
        runs_table: str | None = None,
        memory_table: str | None = None,
        metrics_table: str | None = None,
        component_metrics_table: str | None = None,
        aggregate_metrics_table: str | None = None,
        metrics_refreshes_table: str | None = None,
        eval_table: str | None = None,
        knowledge_table: str | None = None,
        traces_table: str | None = None,
        spans_table: str | None = None,
        id: str | None = None,
    ):
        """``root`` is the namespace of the database in the server (two databases with different
        roots share nothing). ``lock_dir`` is a local directory for the one lock file of a metrics
        calculation (Agno's `JsonDb` keeps it next to its tables): it keeps two calculations of one
        host from doing the same work, and the table writes are compare-and-swap in the server, so
        a calculation on two hosts at once cannot overwrite the other's rows. Default: a directory
        of the system's temporary files named after ``root``."""
        self.c = client
        self.root = list(root)
        self._tl = threading.local()
        if lock_dir is None:
            tag = hashlib.sha256("/".join(self.root).encode()).hexdigest()[:16]
            lock_dir = str(Path(tempfile.gettempdir()) / f"oliviadb-agno-{tag}")
        super().__init__(
            db_path=lock_dir,
            session_table=session_table,
            runs_table=runs_table,
            memory_table=memory_table,
            metrics_table=metrics_table,
            component_metrics_table=component_metrics_table,
            aggregate_metrics_table=aggregate_metrics_table,
            metrics_refreshes_table=metrics_refreshes_table,
            eval_table=eval_table,
            knowledge_table=knowledge_table,
            traces_table=traces_table,
            spans_table=spans_table,
            id=id or hashlib.sha256(("oliviadb-agno/" + "/".join(self.root)).encode()).hexdigest()[:32],
        )

    # -- serialisation of the database itself

    def to_dict(self) -> dict[str, Any]:
        """Serialize non-secret configuration fields (including ``root``) to a dictionary."""
        d = super().to_dict()
        d["root"] = self.root
        return d

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> OliviaDb:
        """Not supported because credentials are not serialized; always raises ``NotImplementedError``."""
        raise NotImplementedError(
            "OliviaDb.from_dict: a database needs its client (credentials are not serialised); "
            "build OliviaDb(client, root=data['root'], ...) from your own configuration"
        )

    # -- names

    def _ns(self, table: str) -> list[str]:
        return [*self.root, "t", table]

    def _chunk_ns(self, table: str) -> list[str]:
        return [*self.root, "t", table, "~chunks"]

    def _gen_ns(self, table: str) -> list[str]:
        return [*self.root, "t", table, "~generation"]

    def _seen(self) -> dict[str, _Seen]:
        s: dict[str, _Seen] | None = getattr(self._tl, "seen", None)
        if s is None:
            s = self._tl.seen = {}
        return s

    def _row_key(self, table: str, row: dict[str, Any]) -> str:
        """The identity of a row: what Agno's own tables use to tell two rows apart."""
        if table == self.aggregate_metrics_table_name:
            cols: Sequence[str] | None = AGGREGATE_METRICS_KEY_COLUMNS
        elif table == self.component_metrics_table_name:
            cols = COMPONENT_METRICS_KEY_COLUMNS
        else:
            cols = None
        if cols is not None:
            raw = json.dumps([row.get(c) for c in cols], default=str)
            return "k-" + hashlib.sha256(raw.encode()).hexdigest()[:40]
        field = {
            self.session_table_name: "session_id",
            self.runs_table_name: "run_id",
            self.memory_table_name: "memory_id",
            self.knowledge_table_name: "id",
            self.eval_table_name: "run_id",
            self.trace_table_name: "trace_id",
            self.span_table_name: "span_id",
            self.versions_table_name: "table_name",
            self.metrics_refreshes_table_name: "id",
        }.get(table)
        if field is not None and row.get(field) is not None:
            return "i-" + str(row[field])
        # A table without a known identity is a set of rows: a row is its own content.
        return "h-" + hashlib.sha256(json.dumps(row, default=str, sort_keys=True).encode()).hexdigest()[:40]

    # -- table files, replaced

    def _generation(self, table: str) -> tuple[int, int, int]:
        d = self.c.state_get(self._gen_ns(table), "g")
        return (int(d["version"]), 0, 0) if d is not None else (0, 0, 0)

    def _load(self, table: str) -> list[dict[str, Any]]:
        heads = list(self.c.iter_state_list(self._ns(table)))
        wanted = [(h["key"], h["value"]) for h in heads]
        extra: dict[str, str] = {}
        need = [f"{k}|{v['v']}|{i}" for k, v in wanted for i in range(1, v["n"])]
        if need:
            for k, d in zip(need, self.c.state_get_many(self._chunk_ns(table), need), strict=True):
                if d is None:
                    raise RuntimeError(f"{table}: chunk {k} of a row is missing (a write of the row is not complete)")
                extra[k] = d["value"]["j"]
        seen: _Seen = {}
        rows: list[tuple[int, dict[str, Any]]] = []
        for k, v in wanted:
            text = v["j"] + "".join(extra[f"{k}|{v['v']}|{i}"] for i in range(1, v["n"]))
            order = int(v["o"])  # 0.6 servers return an integer above 2**53 as a string (OliviaDB/oliviadb#856)
            rows.append((order, json.loads(text)))
            seen[k] = (hashlib.sha256(text.encode()).hexdigest(), order, v["v"], v["n"])
        self._seen()[table] = seen
        rows.sort(key=lambda r: r[0])
        return [r for _, r in rows]

    def _read_json_file(self, filename: str, create_table_if_not_found: bool | None = True) -> list[dict[str, Any]]:
        if self._generation(filename) == (0, 0, 0):
            if not create_table_if_not_found:
                self._seen()[filename] = {}
                return []
            try:
                self.c.state_put(self._gen_ns(filename), "g", {"t": time.time_ns()}, index=False, expected_revision=0)
                if filename == self.session_table_name:
                    # As JsonDb does for the sessions table it creates: no legacy runs to migrate.
                    self.upsert_schema_version(
                        table_name=filename, version=MigrationManager(self).latest_schema_version.public
                    )
            except OliviaDbError as e:
                if e.status not in (409, 412):  # another process created the table first
                    raise
        return self._load(filename)

    def _read_json_file_with_generation(
        self, filename: str, create_table_if_not_found: bool | None = True
    ) -> tuple[list[dict[str, Any]], tuple[int, int, int]]:
        generation = self._generation(filename)  # before the read, as for a file
        return self._read_json_file(filename, create_table_if_not_found), generation

    def _write_json_file(
        self,
        filename: str,
        data: list[dict[str, Any]],
        if_generation_match: tuple[int, int, int] | None = None,
        indent: int | None = 2,
    ) -> bool:
        seen = self._seen().get(filename)
        if seen is None:  # a table written without a read of its own: take the stored one as read
            self._load(filename)
            seen = self._seen()[filename]
        # The generation moves with every write; a conditional write only goes while it is where it was read.
        gen_ns = self._gen_ns(filename)
        if if_generation_match is not None:
            try:
                self.c.state_put(
                    gen_ns, "g", {"t": time.time_ns()}, index=False, expected_revision=if_generation_match[0]
                )
            except OliviaDbError as e:
                if e.status in (409, 412):
                    return False
                raise
        else:
            self.c.state_put(gen_ns, "g", {"t": time.time_ns()}, index=False)

        texts: list[tuple[str, str]] = []
        for row in data:
            texts.append((self._row_key(filename, row), json.dumps(row, default=str, separators=(",", ":"))))
        keys = [k for k, _ in texts]
        if len(set(keys)) != len(keys):
            raise ValueError(f"{filename}: two rows with the same identity in one write")
        # Rows that stay keep their place, unless the table was written in another order.
        stored = [seen[k][1] for k in keys if k in seen]
        renumber = stored != sorted(stored)
        base = time.time_ns()
        now: _Seen = {}
        heads: list[tuple[str, dict[str, Any]]] = []
        stale_chunks: list[str] = []
        for idx, (k, text) in enumerate(texts):
            fp = hashlib.sha256(text.encode()).hexdigest()
            old = seen.get(k)
            order = base + idx if old is None or renumber else old[1]
            if old is not None and old[0] == fp and not renumber:
                now[k] = old
                continue
            token = f"{time.time_ns():x}"
            pieces = [text[i : i + _CHUNK] for i in range(0, len(text), _CHUNK)] or [""]
            for i in range(1, len(pieces)):
                self.c.state_put(self._chunk_ns(filename), f"{k}|{token}|{i}", {"j": pieces[i]}, index=False)
            heads.append((k, {"o": order, "v": token, "n": len(pieces), "j": pieces[0]}))
            now[k] = (fp, order, token, len(pieces))
            if old is not None:
                stale_chunks += [f"{k}|{old[2]}|{i}" for i in range(1, old[3])]
        group: list[dict[str, Any]] = []
        size = 0
        for k, v in heads:
            n = len(json.dumps(v))
            if group and (size + n > _REQUEST or len(group) >= 1000):
                self.c.state_put_many(self._ns(filename), group)
                group, size = [], 0
            group.append({"key": k, "value": v, "index": False})
            size += n
        if group:
            self.c.state_put_many(self._ns(filename), group)
        for k in [k for k in seen if k not in now]:
            self.c.state_delete(self._ns(filename), k)
            stale_chunks += [f"{k}|{seen[k][2]}|{i}" for i in range(1, seen[k][3])]
        for ck in stale_chunks:
            self.c.state_delete(self._chunk_ns(filename), ck)
        self._seen()[filename] = now
        return True
