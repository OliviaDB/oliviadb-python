# SPDX-License-Identifier: Apache-2.0
"""The driver against a real oliviadb-server (OLIVIADB_SERVER_URL, OLIVIADB_API_KEY). The
reference is Memori's own SQLite driver: the same calls on both must give the same results.
Memori ships mock tests per driver only, no conformance suite to run a new driver through.
`Memori` itself is run with a local stand-in for the model (an HTTP server that answers chat
completions) and for Memori's hosted augmentation service (it answers 404)."""

import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import threading
import traceback
import unittest
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from typing import Any, ClassVar

from memori import Memori
from oliviadb import OliviaDbClient
from oliviadb_memori import OliviaDBConnection
from openai import OpenAI  # noqa: F401  (the second process imports it from here)

# Memori downloads its embedding model into the working directory unless told otherwise.
os.environ.setdefault("FASTEMBED_CACHE_DIR", str(Path.home() / ".cache" / "fastembed"))

URL = os.environ.get("OLIVIADB_SERVER_URL")


def connection(root: str) -> OliviaDBConnection:
    assert URL
    return OliviaDBConnection(OliviaDbClient(URL, api_key=os.environ["OLIVIADB_API_KEY"]), root=[root])


def triple(s: str, p: str, o: str) -> Any:
    return SimpleNamespace(subject_name=s, subject_type="t", predicate=p, object_name=o, object_type="t")


def script(m: Memori) -> list[Any]:
    """Every driver call Memori makes, and what each returns (without times and uuids)."""
    m.config.storage.build()
    d, adapter = m.config.storage.driver, m.config.storage.adapter
    out: list[Any] = []
    ann, bob = d.entity.create("ann"), d.entity.create("bob")
    out += [ann, bob, d.entity.create("ann"), d.process.create("p1"), d.process.create("p1")]
    s1, again, s2 = (d.session.create(u, e, 1) for u, e in (("s-1", ann), ("s-1", ann), ("s-2", bob)))
    # ids are opaque (SQLite spends one on an ignored insert): which are the same, not their values
    out += [s1 == again, s1 == s2, d.session.read("s-2") == s2, d.session.read("nothing")]
    c = d.conversation.create(1, 30)
    other = d.conversation.create(2, 30)
    out += [d.conversation.create(1, 30) == c, d.conversation.create(1, 0) == c, other == c]
    out += [d.conversation.read_id_by_session_id(1) == c, d.conversation.read_id_by_session_id(9)]
    for role, text in (("user", "hello"), ("assistant", "hi"), ("user", "bye")):
        d.conversation.message.create(c, role, "text", text)
    adapter.commit()
    out.append(d.conversation.messages.read(c))
    d.conversation.update(c, "Ann said hello")
    d.conversation.update(c, None)
    row = d.conversation.read(c)
    out.append((row["id"], row["session_id"], row["summary"]))
    out.append(d.conversation.read(99))
    d.entity_fact.create(ann, ["a", "b"], [[1.0, 0.0], [0.0, 1.0]], conversation_id=c)
    d.entity_fact.create(ann, ["a"], [[1.0, 0.0]])  # again: the same fact, seen twice
    d.entity_fact.create(bob, ["c"], [[1.0, 1.0]])
    d.entity_fact.create(ann, [], None)
    embeddings = d.entity_fact.get_embeddings(ann)
    out.append(sorted(r["id"] for r in embeddings))
    top = d.entity_fact.get_embeddings(ann, limit=1)
    out.append([r["id"] for r in top])  # the one written last
    ids = [r["id"] for r in embeddings]
    facts = d.entity_fact.get_facts_by_ids([*sorted(ids), 999])
    out.append([(f["id"], f["content"], [s["content"] for s in f["summaries"]]) for f in facts])
    out.append(d.entity_fact.get_facts_by_ids([]))
    d.knowledge_graph.create(ann, [triple("ann", "likes", "tea"), triple("ann", "likes", "tea")])
    d.knowledge_graph.create(ann, [])
    d.process_attribute.create(1, ["polite", "polite"])
    d.knowledge_graph.delete_by_entity(ann)
    d.entity_fact.delete_by_entity(ann)
    out.append(list(d.entity_fact.get_embeddings(ann)))
    out.append(d.entity_fact.get_facts_by_ids(ids))
    out.append(len(d.entity_fact.get_embeddings(bob)))
    out.append(d.schema.version.read())
    return out


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class DriverAgainstSqlite(unittest.TestCase):
    def test_same_results(self) -> None:
        db = tempfile.mkdtemp() + "/m.db"
        want = script(Memori(conn=lambda: sqlite3.connect(db)))
        got = script(Memori(conn=connection(uuid.uuid4().hex)))
        # The last value is each driver's own schema revision.
        self.assertEqual(got[:-1], want[:-1])
        self.assertEqual(got[-1], 1)

    def test_parallel_writers_lose_nothing(self) -> None:
        m = Memori(conn=connection(uuid.uuid4().hex))
        d = m.config.storage.driver
        e = d.entity.create("ann")
        ids: list[int] = []
        errors: list[BaseException] = []

        def work(n: int) -> None:
            try:
                ids.append(d.entity.create("zed"))
                d.entity_fact.create(e, [f"fact {n}", "shared"], [[1.0], [1.0]])
            except BaseException as err:  # a thread's exception would not fail the test
                errors.append(err)

        ts = [threading.Thread(target=work, args=(n,)) for n in range(6)]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        self.assertEqual(["".join(traceback.format_exception(e)) for e in errors], [])
        self.assertEqual(len(set(ids)), 1)
        facts = d.entity_fact.get_facts_by_ids([r["id"] for r in d.entity_fact.get_embeddings(e)])
        self.assertEqual(sorted(f["content"] for f in facts), sorted([f"fact {n}" for n in range(6)] + ["shared"]))

    def test_two_roots_share_nothing(self) -> None:
        a, b = (Memori(conn=connection(uuid.uuid4().hex)).config.storage.driver for _ in range(2))
        a.entity_fact.create(a.entity.create("ann"), ["x"], [[1.0]])
        self.assertEqual(list(b.entity_fact.get_embeddings(b.entity.create("ann"))), [])


class Model(BaseHTTPRequestHandler):
    """Chat completions that records what it was sent."""

    seen: ClassVar[list[list[dict[str, Any]]]] = []

    def do_POST(self) -> None:
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if not self.path.endswith("/chat/completions"):  # Memori's augmentation service
            self.send_response(404)
            self.end_headers()
            return
        Model.seen.append(body["messages"])
        answer = {
            "id": "1",
            "object": "chat.completion",
            "created": 0,
            "model": body["model"],
            "choices": [{"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": "Noted."}}],
        }
        data = json.dumps(answer).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args: Any) -> None:
        pass


TURN = """
import os, sys
from test_memori import Memori, OpenAI, connection
client = OpenAI(base_url=sys.argv[1] + "/v1", api_key="unused")
mem = Memori(conn=connection(sys.argv[2])).llm.register(client)
mem.attribution(entity_id="ann", process_id="assistant")
mem.set_session("visit-1")
mem.config.storage.build()
client.chat.completions.create(model="m", messages=[{"role": "user", "content": sys.argv[3]}])
"""


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class ThroughMemori(unittest.TestCase):
    def test_a_second_process_resumes_the_conversation_and_recalls(self) -> None:
        server = ThreadingHTTPServer(("127.0.0.1", 0), Model)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.shutdown)
        base, root = f"http://127.0.0.1:{server.server_port}", uuid.uuid4().hex
        env = {
            **os.environ,
            "MEMORI_API_URL_BASE": base,  # nothing of the test leaves this host
            "MEMORI_TEST_MODE": "1",
            "PYTHONPATH": os.pathsep.join([str(Path(__file__).parent), os.environ.get("PYTHONPATH", "")]),
        }

        def turn(text: str) -> None:
            subprocess.run([sys.executable, "-c", TURN, base, root, text], env=env, check=True, timeout=600)

        Model.seen.clear()
        turn("I am allergic to peanuts.")
        # A fact as Memori's augmentation would store it.
        mem = Memori(conn=connection(root))
        d = mem.config.storage.driver
        d.entity_fact.create(
            d.entity.create("ann"), ["Ann is allergic to peanuts"], mem.embed_texts("Ann is allergic to peanuts")
        )
        turn("Which food allergy do I have?")
        sent = json.dumps(Model.seen[-1])
        self.assertIn("I am allergic to peanuts.", sent)  # the history of the first process
        self.assertIn("Ann is allergic to peanuts", sent)  # the recalled fact
        stored = d.conversation.messages.read(d.conversation.read_id_by_session_id(d.session.read(str(_session()))))
        self.assertEqual([m["role"] for m in stored], ["user", "assistant", "user", "assistant"])


def _session() -> uuid.UUID:
    mem = Memori(conn=connection("x"))
    mem.set_session("visit-1")
    return mem.config.session_id


if __name__ == "__main__":
    unittest.main()
