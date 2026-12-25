# SPDX-License-Identifier: Apache-2.0
"""Against a real oliviadb-server (OLIVIADB_SERVER_URL, OLIVIADB_API_KEY).

The expected behaviour is Agno's own: `OliviaDb` is Agno's `JsonDb` with the table files replaced,
so every scenario is run on `JsonDb` (a directory, no server: the reference) and on `OliviaDb`, and
what the `BaseDb` methods return must be the same. The rest is what a file cannot show: a second
process, a second client, rows larger than a document, concurrent writers of different rows."""

import json
import os
import subprocess
import sys
import tempfile
import textwrap
import unittest
import uuid
from datetime import datetime
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
URL = os.environ.get("OLIVIADB_SERVER_URL")
VOLATILE = {"updated_at"}


def client():
    from oliviadb import OliviaDbClient

    return OliviaDbClient(URL, api_key=os.environ["OLIVIADB_API_KEY"])


def plain(x):
    """Results as comparable JSON: Agno objects by their dict, volatile clocks dropped."""
    if hasattr(x, "to_dict"):
        x = x.to_dict()
    elif hasattr(x, "__dict__") and not isinstance(x, type):
        x = vars(x)
    if isinstance(x, dict):
        return {k: plain(v) for k, v in sorted(x.items()) if k not in VOLATILE}
    if isinstance(x, (list, tuple)):
        return [plain(i) for i in x]
    if isinstance(x, tuple):
        return list(x)
    return x if isinstance(x, (int, float, str, bool, type(None))) else str(x)


def session(sid, user, n_runs=2, text="hello", **kw):
    from agno.run.agent import RunOutput
    from agno.session import AgentSession

    runs = [
        RunOutput(
            run_id=f"{sid}-r{i}",
            agent_id="agent-1",
            session_id=sid,
            user_id=user,
            content=f"{text} {i}",
            created_at=1_700_000_000 + i,
        )
        for i in range(n_runs)
    ]
    return AgentSession(
        session_id=sid,
        agent_id="agent-1",
        user_id=user,
        runs=runs,
        created_at=1_700_000_000,
        updated_at=1_700_000_100,
        **kw,
    )


def scenario_sessions(db):
    from agno.db.base import SessionType
    from agno.run.agent import RunOutput

    out = []
    db.upsert_session(session("s1", "u1"))
    db.upsert_session(session("s2", "u1", text="second"))
    db.upsert_session(session("s3", "u2", text="third \u2603 0.1"))
    out.append(plain(db.get_session("s1", SessionType.AGENT)))
    out.append(plain(db.get_sessions(SessionType.AGENT, user_id="u1")))
    out.append(plain(db.get_sessions(SessionType.AGENT)))
    db.upsert_session(session("s1", "u1", n_runs=3, text="changed"))  # an update keeps its place
    out.append(plain(db.get_sessions(SessionType.AGENT, sort_by="created_at")))
    db.rename_session("s2", SessionType.AGENT, "A name")
    out.append(plain(db.get_session("s2", SessionType.AGENT)))
    for i in range(3):
        db.upsert_run(
            RunOutput(
                run_id=f"x{i}",
                agent_id="agent-1",
                session_id="s2",
                user_id="u1",
                content=f"run {i} 0.{i}",
                created_at=1_700_000_000 + i,
            ),
            session_id="s2",
            user_id="u1",
        )
    out.append(plain(db.get_runs("s2")))
    out.append(plain(db.get_run("x1")))
    out.append(db.delete_run("x0"))
    out.append(plain(db.get_runs("s2")))
    out.append(db.delete_session("s3"))
    out.append(db.delete_session("nope"))
    out.append(plain(db.get_session("s3", SessionType.AGENT)))
    db.delete_sessions(["s1"])
    out.append(plain(db.get_sessions(SessionType.AGENT)))
    return out


def scenario_memories(db):
    from agno.db.schemas.memory import UserMemory

    out = []
    for i, (u, topics) in enumerate([("u1", ["tea"]), ("u1", ["cats", "tea"]), ("u2", ["dogs"])]):
        db.upsert_user_memory(
            UserMemory(
                memory_id=f"m{i}",
                memory=f"memory {i}",
                topics=topics,
                user_id=u,
                created_at=1_700_000_000 + i,
                updated_at=1_700_000_000 + i,
            )
        )
    out.append(plain(db.get_user_memories(user_id="u1")))
    out.append(plain(db.get_user_memory("m2")))
    out.append(sorted(db.get_all_memory_topics()))
    out.append(plain(db.get_user_memory_stats()))
    db.delete_user_memory("m0")
    out.append(plain(db.get_user_memories()))
    db.clear_memories()
    out.append(plain(db.get_user_memories()))
    return out


def scenario_knowledge_and_evals(db):
    from agno.db.schemas.evals import EvalRunRecord, EvalType
    from agno.db.schemas.knowledge import KnowledgeRow

    out = []
    db.upsert_knowledge_content(
        KnowledgeRow(
            id="k1",
            name="manual",
            description="d",
            metadata={"x": 1.5},
            created_at=1_700_000_000,
            updated_at=1_700_000_000,
        )
    )
    db.upsert_knowledge_content(
        KnowledgeRow(id="k2", name="faq", description="d2", created_at=1_700_000_001, updated_at=1_700_000_001)
    )
    out.append(plain(db.get_knowledge_content("k1")))
    out.append(plain(db.get_knowledge_contents()))
    db.delete_knowledge_content("k1")
    out.append(plain(db.get_knowledge_contents()))
    db.create_eval_run(
        EvalRunRecord(
            run_id="e1",
            eval_type=EvalType.ACCURACY,
            eval_data={"score": 0.1 + 0.2},
            name="e",
            created_at=1_700_000_000,
            updated_at=1_700_000_000,
        )
    )
    out.append(plain(db.get_eval_run("e1")))
    out.append(plain(db.get_eval_runs()))
    db.delete_eval_runs(["e1"])
    out.append(plain(db.get_eval_runs()))
    return out


def scenario_metrics(db):
    import time

    from agno.db.base import SessionType

    out = []
    now = int(time.time())
    db.upsert_session(
        session("m1", "u1", text="metrics", created_at=now) if False else session("m1", "u1", text="metrics")
    )
    days = db.calculate_metrics()
    out.append(None if days is None else len(days) > 0)
    metrics, _latest = db.get_metrics()
    # The rows of a calculation: which day and user, how many sessions (their clocks are the run's).
    out.append(
        [(m["id"], m["aggregation_period"], m["user_id"], m["agent_sessions_count"], m["completed"]) for m in metrics]
    )
    db.delete_session("m1")
    out.append(plain(db.get_sessions(SessionType.AGENT)))
    return out


def scenario_traces(db):
    from agno.tracing.schemas import Span, Trace

    out = []
    for i in range(2):
        db.upsert_trace(
            Trace(
                trace_id=f"t{i}",
                name="run",
                status="OK",
                start_time=datetime.fromisoformat(f"2024-05-01T10:00:0{i}+00:00"),
                end_time=datetime.fromisoformat(f"2024-05-01T10:00:0{i + 1}+00:00"),
                duration_ms=1000 + i,
                total_spans=1,
                error_count=0,
                run_id=f"r{i}",
                session_id="s1",
                user_id="u1",
                agent_id="agent-1",
                team_id=None,
                workflow_id=None,
                created_at=datetime.fromisoformat(f"2024-05-01T10:00:0{i}+00:00"),
            )
        )
    db.create_spans(
        [
            Span(
                span_id="sp1",
                parent_span_id=None,
                trace_id="t0",
                name="model",
                span_kind="INTERNAL",
                status_code="OK",
                status_message="",
                start_time=datetime.fromisoformat("2024-05-01T10:00:00+00:00"),
                end_time=datetime.fromisoformat("2024-05-01T10:00:01+00:00"),
                duration_ms=1000,
                attributes={"cost": 0.1 + 0.2},
                created_at=datetime.fromisoformat("2024-05-01T10:00:00+00:00"),
            )
        ]
    )
    out.append(plain(db.get_trace("t0")))
    out.append(plain(db.get_traces()))
    out.append(plain(db.get_spans(trace_id="t0")))
    out.append(plain(db.get_span("sp1")))
    return out


SCENARIOS = [scenario_sessions, scenario_memories, scenario_knowledge_and_evals, scenario_metrics, scenario_traces]


class Reference(unittest.TestCase):
    def test_the_reference_scenarios_run_on_jsondb(self):
        from agno.db.json import JsonDb

        for sc in SCENARIOS:
            with tempfile.TemporaryDirectory() as d:
                self.assertTrue(sc(JsonDb(db_path=d)), sc.__name__)


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class Same(unittest.TestCase):
    """What Agno's file database returns, `OliviaDb` returns."""

    def check(self, sc):
        from agno.db.json import JsonDb
        from oliviadb_agno import OliviaDb

        # Both runs at one instant: Agno stamps writes with the clock, and the two runs are compared
        # (a second boundary between them made `last_memory_updated_at` differ).
        with mock.patch("time.time", return_value=1_700_000_500.0):
            with tempfile.TemporaryDirectory() as d:
                expected = json.loads(json.dumps(sc(JsonDb(db_path=d)), default=str))
            with tempfile.TemporaryDirectory() as lock:
                got = json.loads(
                    json.dumps(sc(OliviaDb(client(), root=("agno-test", uuid.uuid4().hex), lock_dir=lock)), default=str)
                )
        self.assertEqual(got, expected)


def _make(sc):
    def t(self):
        self.check(sc)

    return t


for _sc in SCENARIOS:
    setattr(Same, "test_" + _sc.__name__, _make(_sc))


KEEP = ("agno-test", "keep")


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class Specifics(unittest.TestCase):
    def db(self, root=None, **kw):
        from oliviadb_agno import OliviaDb

        self.lock = tempfile.TemporaryDirectory()
        self.addCleanup(self.lock.cleanup)
        return OliviaDb(client(), root=root or ("agno-test", uuid.uuid4().hex), lock_dir=self.lock.name, **kw)

    def test_a_second_database_object_sees_what_the_first_wrote(self):
        from agno.db.base import SessionType

        root = ("agno-test", uuid.uuid4().hex)
        a, b = self.db(root), self.db(root)
        a.upsert_session(session("s1", "u1"))
        got = b.get_session("s1", SessionType.AGENT)
        self.assertEqual(plain(got), plain(a.get_session("s1", SessionType.AGENT)))
        self.assertEqual(got.session_id, "s1")
        other = self.db()  # another root shares nothing
        self.assertIsNone(other.get_session("s1", SessionType.AGENT))

    def test_rows_larger_than_a_document_and_floats_survive(self):
        from agno.db.base import SessionType

        db = self.db()
        big = "x" * 2_700_000
        db.upsert_session(session("big", "u1", n_runs=0, metadata={"big": big}))
        got = db.get_session("big", SessionType.AGENT)
        self.assertEqual(got.metadata["big"], big)
        db.upsert_session(session("big", "u1", n_runs=0, metadata={"big": "small"}))  # the chunks of the old row go
        self.assertEqual(db.get_session("big", SessionType.AGENT).metadata["big"], "small")
        from agno.db.schemas.memory import UserMemory

        db.upsert_user_memory(UserMemory(memory_id="f", memory="m", user_id="u", updated_at=1_700_000_000, topics=[]))
        for i in range(30):
            v = 0.1 * i + 1 / 3
            db.upsert_knowledge_content(
                __import__("agno.db.schemas.knowledge", fromlist=["KnowledgeRow"]).KnowledgeRow(
                    id=f"k{i}", name="n", description="d", metadata={"v": v}, created_at=1, updated_at=1
                )
            )
        rows, _ = db.get_knowledge_contents(limit=100)
        self.assertEqual(sorted(r.metadata["v"] for r in rows), sorted(0.1 * i + 1 / 3 for i in range(30)))

    def test_two_writers_of_different_rows_keep_both(self):
        from agno.db.schemas.memory import UserMemory

        root = ("agno-test", uuid.uuid4().hex)
        a, b = self.db(root), self.db(root)
        a.get_user_memories()  # both read the empty table first
        b.get_user_memories()
        a.upsert_user_memory(UserMemory(memory_id="from-a", memory="a", user_id="u", updated_at=1))
        b.upsert_user_memory(UserMemory(memory_id="from-b", memory="b", user_id="u", updated_at=2))
        got = self.db(root).get_user_memories(user_id="u")
        self.assertEqual(sorted(m.memory_id for m in got), ["from-a", "from-b"])

    def test_a_conditional_write_goes_only_while_the_table_is_where_it_was_read(self):
        db = self.db()
        rows, gen = db._read_json_file_with_generation(db.metrics_refreshes_table_name, create_table_if_not_found=False)
        self.assertTrue(
            db._write_json_file(db.metrics_refreshes_table_name, [{"id": "r", "n": 1}], if_generation_match=gen)
        )
        self.assertFalse(
            db._write_json_file(db.metrics_refreshes_table_name, [{"id": "r", "n": 2}], if_generation_match=gen)
        )
        rows, gen = db._read_json_file_with_generation(db.metrics_refreshes_table_name)
        self.assertEqual(rows, [{"id": "r", "n": 1}])
        self.assertTrue(
            db._write_json_file(db.metrics_refreshes_table_name, [{"id": "r", "n": 3}], if_generation_match=gen)
        )

    def test_the_database_is_not_serialisable_without_its_client(self):
        from oliviadb_agno import OliviaDb

        db = self.db(("agno-test", "x"))
        self.assertEqual(db.to_dict()["root"], ["agno-test", "x"])
        with self.assertRaises(NotImplementedError):
            OliviaDb.from_dict(db.to_dict())


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class Agents(unittest.TestCase):
    def test_a_session_continues_in_a_new_agent_and_in_a_second_process(self):
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "examples"))
        from assistant import agent

        root = ("agno-test", uuid.uuid4().hex)
        sid = "ticket-" + uuid.uuid4().hex
        self.assertTrue(agent(client(), sid, root).run("first").content.startswith("1 user messages"))
        self.assertTrue(agent(client(), sid, root).run("second").content.startswith("2 user messages"))
        self.assertTrue(agent(client(), "other", root).run("alone").content.startswith("1 user messages"))
        script = textwrap.dedent(
            """
            import os, sys
            sys.path.insert(0, sys.argv[1]); sys.path.insert(0, sys.argv[2])
            from oliviadb import OliviaDbClient
            from assistant import agent
            c = OliviaDbClient(os.environ["OLIVIADB_SERVER_URL"], api_key=os.environ["OLIVIADB_API_KEY"])
            print(agent(c, sys.argv[4], tuple(sys.argv[3].split("/"))).run("third").content)
            """
        )
        here = os.path.dirname(__file__)
        r = subprocess.run(
            [
                sys.executable,
                "-W",
                "ignore",
                "-c",
                script,
                os.path.join(here, "..", "src"),
                os.path.join(here, "..", "examples"),
                "/".join(root),
                sid,
            ],
            capture_output=True,
            text=True,
            timeout=180,
        )
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertTrue(r.stdout.strip().startswith("3 user messages"), r.stdout + r.stderr)


if __name__ == "__main__":
    unittest.main()
