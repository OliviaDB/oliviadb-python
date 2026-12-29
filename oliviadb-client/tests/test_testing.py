# SPDX-License-Identifier: Apache-2.0
"""oliviadb.testing: the container module. Needs Docker and OLIVIADB_IMAGE (an image of the core
server); skipped without."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any, ClassVar

from oliviadb import ForbiddenError
from oliviadb.testing import OliviaDbContainer, OliviaDbServer, _der_to_p1363, load_ndjson, ndjson_operations

IMAGE = os.environ.get("OLIVIADB_IMAGE", "")
SCHEMA = Path(__file__).resolve().parents[2] / "tools" / "sdk.olv"


class Config(unittest.TestCase):
    def test_a_key_is_needed_and_not_given_twice(self) -> None:
        db = OliviaDbContainer("img", schema=SCHEMA)
        with self.assertRaisesRegex(RuntimeError, "add_key"):
            db.start()
        db.add_key("a")
        with self.assertRaises(ValueError):
            db.add_key("a")
        self.assertNotEqual(db.add_key("b", attrs={"branch": "B1"}), db.key("a"))

    def test_the_configuration_has_the_digests_not_the_keys(self) -> None:
        db = OliviaDbContainer("img", schema=SCHEMA, keys={"teller": {}, "support": {"branch": "B1"}})
        cfg = db._config().decode()
        self.assertNotIn(db.key("teller"), cfg)
        self.assertIn('"schema": "schema.olv"', cfg)
        self.assertIn('"branch": "B1"', cfg)

    def test_the_configuration_trusts_the_test_issuer_and_forwards_the_attributes(self) -> None:
        db = OliviaDbContainer("img", keys={"support": {"branch": "B1"}})
        db.jwt_attr_claims("region")
        jwt = json.loads(db._config())["jwt"]
        self.assertEqual(jwt["issuer"], "oliviadb-test")
        self.assertEqual(jwt["jwks_file"], "jwks.json")
        self.assertEqual(jwt["attr_claims"], {"branch": "branch", "region": "region"})

    def test_a_der_signature_becomes_the_fixed_form_of_a_jwt(self) -> None:
        # r = 0x80 00..00 (33 bytes with the sign byte), s = 1 (one byte): RFC 7518 section 3.4 wants 32 + 32.
        r = b"\x00\x80" + b"\x00" * 31
        der = bytes([0x30, 2 + len(r) + 3, 0x02, len(r)]) + r + bytes([0x02, 0x01, 0x01])
        raw = _der_to_p1363(der)
        self.assertEqual(raw, b"\x80" + b"\x00" * 31 + b"\x00" * 31 + b"\x01")
        with self.assertRaises(ValueError):
            _der_to_p1363(b"\x31\x00")

    def test_ndjson_skips_blank_and_comment_lines_and_names_a_bad_line(self) -> None:
        text = '# seed\n\n{"op":"insert","path":"Shelf/a"}\n  \n{"op":"insert","path":"Shelf/b"}\n'
        self.assertEqual([n for n, _ in ndjson_operations(text)], [3, 5])
        with self.assertRaisesRegex(ValueError, "line 2"):
            ndjson_operations('{"a":1}\n{oops\n')
        with self.assertRaisesRegex(ValueError, "line 1.*object"):
            ndjson_operations("[1]\n")


class RecordingClient:
    """A server whose profile has ``txn scope aggregate``: a transaction of two roots is 403."""

    def __init__(self, scope_aggregate: bool = True) -> None:
        self.txns: list[list[str]] = []
        self.scope_aggregate = scope_aggregate

    def request(self, method: str, path: str, body: dict[str, list[dict[str, str]]]) -> None:
        paths = [op["path"] for op in body["ops"]]
        roots = {"/".join(p.split("/")[:2]) for p in paths}
        self.txns.append(paths)
        if self.scope_aggregate and len(roots) > 1:
            raise ForbiddenError(
                403, {"type": "forbidden", "detail": "one transaction writes " + " and ".join(sorted(roots))}
            )


class FixtureBatches(unittest.TestCase):
    LINES: ClassVar[list[str]] = [
        '{"op":"insert","path":"Customer/C1","fields":{}}',
        '{"op":"insert","path":"Customer/C1/Account/A1","fields":{}}',
        '{"op":"insert","path":"Customer/C1/Account/A2","fields":{}}',
        '{"op":"insert","path":"Customer/C2","fields":{}}',
        '{"op":"insert","path":"Customer/C2/Account/B1","fields":{}}',
        '{"op":"insert","path":"Customer/C1/Account/A3","fields":{}}',
    ]

    def test_a_fixture_of_several_roots_loads_under_txn_scope_aggregate(self) -> None:
        # Issue 269: the default `txn scope aggregate` refused a transaction that writes two roots
        # (403, nothing applied), so a fixture of several roots was refused whole.
        c = RecordingClient()
        self.assertEqual(load_ndjson(c, "\n".join(self.LINES) + "\n"), 6)  # type: ignore[arg-type]
        self.assertEqual(
            c.txns[1:],  # the whole batch was tried first, and refused
            [
                ["Customer/C1", "Customer/C1/Account/A1", "Customer/C1/Account/A2"],
                ["Customer/C2", "Customer/C2/Account/B1"],
                ["Customer/C1/Account/A3"],
            ],
        )

    def test_batches_stay_whole_where_the_scope_allows_it_and_are_at_most_batch_size(self) -> None:
        c = RecordingClient(scope_aggregate=False)
        load_ndjson(c, "\n".join(self.LINES) + "\n", batch_size=4)  # type: ignore[arg-type]
        self.assertEqual([len(t) for t in c.txns], [4, 2])
        c = RecordingClient()
        load_ndjson(c, "\n".join(self.LINES[:3]) + "\n", batch_size=2)  # type: ignore[arg-type]
        self.assertEqual([len(t) for t in c.txns], [2, 1])

    def test_once_refused_the_later_batches_are_cut_by_root_at_once(self) -> None:
        c = RecordingClient()
        load_ndjson(c, "\n".join(self.LINES) + "\n", batch_size=3)  # type: ignore[arg-type]
        # batch 1 (C1 x3) fits; batch 2 (C2, C2, C1) is refused once and split; no more refusals.
        self.assertEqual([len(t) for t in c.txns], [3, 3, 2, 1])

    def test_a_refusal_that_is_not_about_the_scope_is_raised(self) -> None:
        class Denied:
            def request(self, method: str, path: str, body: object) -> None:
                raise ForbiddenError(403, {"type": "forbidden", "detail": "no grant"})

        with self.assertRaisesRegex(RuntimeError, "fixture lines from 1: .*no grant"):
            load_ndjson(Denied(), "\n".join(self.LINES) + "\n")  # type: ignore[arg-type]


@unittest.skipUnless(IMAGE, "OLIVIADB_IMAGE not set")
class FreshTenant(unittest.TestCase):
    def test_tenants_are_isolated_and_the_fixture_seeds_one(self) -> None:
        fixture = (
            "# two shelves\n"
            '{"op":"insert","path":"Shelf/s1","fields":{"label":"one","count":1}}\n'
            '{"op":"insert","path":"Shelf/s2","fields":{"label":"two","count":2}}\n'
        )
        with OliviaDbContainer(IMAGE, schema=SCHEMA, keys={"sdk-agent": {}}) as db:
            a = db.fresh_tenant("sdk-agent")
            b = db.fresh_tenant("sdk-agent")
            self.assertNotEqual(a.tenant, b.tenant)
            self.assertEqual(a.load_ndjson(fixture, batch_size=1), 2)
            with a.http() as ha, b.http() as hb:
                self.assertEqual(len(ha.request("GET", "/v1/aggregates/Shelf?limit=10", None)["nodes"]), 2)
                self.assertEqual(hb.request("GET", "/v1/aggregates/Shelf?limit=10", None)["nodes"], [])
            with a.connect() as native:
                native.get("/Shelf", {})
            with self.assertRaisesRegex(RuntimeError, "fixture lines from 1"):
                a.load_ndjson('{"op":"insert","path":"Shelf/s1","fields":{"label":"dup","count":1}}\n')


class PortsAndName(unittest.TestCase):
    """OliviaDB/oliviadb#119: the host ports and the Docker name can be given. `docker create` takes
    `--name` and `-p host:container` (Docker CLI reference, `docker container create`); no Docker needed."""

    def test_the_ports_and_the_name_reach_docker_create(self) -> None:
        plain = OliviaDbContainer("img", keys={"a": {}})._create_args()
        self.assertNotIn("--name", plain)
        db = OliviaDbContainer("img", keys={"a": {}}, ports=(21100, 21101), name="ledger-it-1")
        args = db._create_args()
        self.assertEqual(args[args.index("--name") : args.index("--name") + 2], ["--name", "ledger-it-1"])
        self.assertIn("127.0.0.1:21100:8443", args)
        self.assertIn("127.0.0.1:21101:7655", args)
        self.assertEqual((db.http_url, db.native_port), ("https://localhost:21100", 21101))

    def test_both_ports_come_from_the_given_range(self) -> None:
        for _ in range(20):
            db = OliviaDbContainer("img", keys={"a": {}}, port_range=(21100, 21200))
            self.assertTrue(21100 <= db._http_port <= 21200 and 21100 <= db.native_port <= 21200)
            self.assertNotEqual(db._http_port, db.native_port)
        # Both bounds included (#947), matching OliviaDbServer: a 2-port range (low, low+1) works.
        db2 = OliviaDbContainer("img", keys={"a": {}}, port_range=(21100, 21101))
        self.assertEqual({db2._http_port, db2.native_port}, {21100, 21101})

    def test_bad_ports_ranges_and_names_are_refused(self) -> None:
        for kw in (
            {"ports": (0, 1)},
            {"ports": (8000, 8000)},
            {"port_range": (21100, 21100)},
            {"ports": (21100, 21101), "port_range": (21100, 21200)},
            {"name": "/bad name"},
        ):
            with self.assertRaises(ValueError, msg=str(kw)):
                OliviaDbContainer("img", keys={"a": {}}, **kw)  # type: ignore[arg-type]


class Pointers(unittest.TestCase):
    def test_the_module_names_no_module_that_does_not_exist(self) -> None:
        """`testing.py` pointed at `oliviadb.pytest_plugin`, which the package does not ship."""
        import importlib.util
        import re

        import oliviadb.testing as testing

        for name in set(re.findall(r"``(oliviadb\.[a-z_.]+)``", testing.__doc__ or "")):
            self.assertIsNotNone(importlib.util.find_spec(name), f"{name} is named in the module's docstring")


class EphemeralConfig(unittest.TestCase):
    def test_the_configuration_asks_for_the_ephemeral_store(self) -> None:
        cfg = json.loads(OliviaDbContainer("img", keys={"a": {}}, ephemeral=True)._config())
        self.assertEqual((cfg["dir"], cfg["ephemeral"]), (":memory:", True))
        cfg = json.loads(OliviaDbContainer("img", keys={"a": {}})._config())
        self.assertEqual((cfg["dir"], "ephemeral" in cfg), ("store", False))

    def test_a_restart_is_refused_before_anything_runs(self) -> None:
        with self.assertRaisesRegex(RuntimeError, "forgets its data"):
            OliviaDbContainer("img", keys={"a": {}}, ephemeral=True).restart_with(SCHEMA)


@unittest.skipUnless(IMAGE, "OLIVIADB_IMAGE not set")
class Ephemeral(unittest.TestCase):
    """The ephemeral container needs an image of OliviaDB 0.5.0 or newer."""

    def test_works_and_forgets_its_data_at_a_restart(self) -> None:
        with OliviaDbContainer(IMAGE, schema=SCHEMA, keys={"sdk-agent": {}}, ephemeral=True) as db:
            self.assertIn("EPHEMERAL mode", db.logs())
            with db.http("sdk-agent") as http:
                http.state_put(["tc"], "k", {"a": 1})
                self.assertEqual((http.state_get(["tc"], "k") or {})["value"], {"a": 1})
            s = db.fresh_tenant("sdk-agent")
            self.assertEqual(s.load_ndjson('{"op":"insert","path":"Shelf/s1","fields":{"label":"one","count":1}}\n'), 1)
            # The same container, the same configuration: the server is started again (docker restart).
            assert db._id is not None
            from oliviadb.testing import _docker

            _docker("restart", "-t", "10", db._id)
            db._wait()
            with db.http("sdk-agent") as http:
                self.assertIsNone(http.state_get(["tc"], "k"))
            with self.assertRaisesRegex(RuntimeError, "forgets its data"):
                db.restart_with()


@unittest.skipUnless(IMAGE, "OLIVIADB_IMAGE not set")
class ReadyWithoutCurl(unittest.TestCase):
    """The core image holds no curl (its health check is ``oliviadb-server --health``): readiness must not
    run anything in the image. Run with OLIVIADB_IMAGE set to such an image (built from the core)."""

    def test_ready_on_an_image_without_curl(self) -> None:
        with (
            OliviaDbContainer(IMAGE, schema=SCHEMA, keys={"sdk-agent": {}}) as db,
            db.http("sdk-agent") as http,
        ):
            http.state_put(["tc"], "ready", {"a": 1})
            self.assertEqual((http.state_get(["tc"], "ready") or {})["value"], {"a": 1})


@unittest.skipUnless(IMAGE, "OLIVIADB_IMAGE not set")
class Live(unittest.TestCase):
    def test_http_native_restart_and_cli(self) -> None:
        with OliviaDbContainer(IMAGE, schema=SCHEMA, keys={"sdk-agent": {}}) as db:
            with db.http("sdk-agent") as http:
                http.state_put(["tc"], "k", {"a": 1})
                self.assertEqual((http.state_get(["tc"], "k") or {})["value"], {"a": 1})
            with db.connect("sdk-agent") as native:
                native.get("/Shelf", {})
            before = (db.http_url, db.native_port, db.key("sdk-agent"))
            v2 = Path(db._dir or ".")  # a copy of the schema with one more field
            v2 = v2 / "sdk2.olv"
            v2.write_text(
                SCHEMA.read_text()
                .replace("version 1", "version 2")
                .replace("  1 label: string(40)\n", "  1 label: string(40)\n  3 note: string(20)\n")
            )
            db.restart_with(v2)
            self.assertEqual(before, (db.http_url, db.native_port, db.key("sdk-agent")))
            with db.http("sdk-agent") as http:
                self.assertEqual((http.state_get(["tc"], "k") or {})["value"], {"a": 1})
            r = db.cli("schema", "check", "/data/schema.olv")
            self.assertEqual(r.returncode, 0, r.stderr)
            self.assertIn("note", Path(v2).read_text())


SERVER_BIN = os.environ.get("OLIVIADB_SERVER_BIN", "")


class ServerProcess(unittest.TestCase):
    """OliviaDB/oliviadb#119: the process harness, no Docker."""

    def test_bad_ranges_names_and_a_missing_binary_are_refused_before_anything_starts(self) -> None:
        for kw in ({"port_range": (30, 20)}, {"port_range": (0, 10)}, {"name": "/bad name"}):
            with self.assertRaises(ValueError, msg=str(kw)):
                OliviaDbServer("bin", **kw)  # type: ignore[arg-type]
        with self.assertRaisesRegex(RuntimeError, "OLIVIADB_SERVER_BIN|binary="):
            saved = os.environ.pop("OLIVIADB_SERVER_BIN", None)
            try:
                OliviaDbServer()
            finally:
                if saved is not None:
                    os.environ["OLIVIADB_SERVER_BIN"] = saved
        srv = OliviaDbServer("/nonexistent/oliviadb-server", name="olv-missing")
        with self.assertRaises((OSError, subprocess.CalledProcessError)):
            srv.start()
        self.assertIsNone(srv._dir, "the directory of a failed start is removed")

    def test_a_port_range_of_two_ports_includes_its_upper_bound(self) -> None:
        # OliviaDB/oliviadb#571: the range's bounds are both candidates; the start then fails only because
        # the binary does not exist, not because "no free port" was found.
        import socket

        low = 18400
        while True:
            with socket.socket() as a, socket.socket() as b:
                try:
                    a.bind(("127.0.0.1", low))
                    b.bind(("127.0.0.1", low + 1))
                    break
                except OSError:
                    low += 2
        srv = OliviaDbServer("/nonexistent/oliviadb-server", name="olv-range", port_range=(low, low + 1))
        with self.assertRaises((OSError, subprocess.CalledProcessError)):
            srv.start()
        self.assertEqual({srv._http_port, srv._native_port}, {low, low + 1})
        # a relative path to the binary is made absolute: the server starts in its own directory
        self.assertTrue(os.path.isabs(OliviaDbServer("./bin/oliviadb-server")._binary))
        self.assertEqual(OliviaDbServer("oliviadb-server")._binary, "oliviadb-server")

    def test_keys_use_the_0_6_scope_names_not_the_deprecated_profiles(self) -> None:
        # Names: docs/identity-access.md of the core (scopes read, write, admin; `profiles`, `memory` deprecated).
        key = json.loads(OliviaDbServer("bin")._config())["api_keys"][0]
        self.assertEqual(key["scopes"], ["read", "write"])
        self.assertNotIn("profiles", key)
        self.assertEqual(
            json.loads(OliviaDbServer("bin", scopes=["read"])._config())["api_keys"][0]["scopes"], ["read"]
        )
        db = OliviaDbContainer("img")
        db.add_key("a", scopes=("read", "write", "admin"))
        db.add_key("b")
        keys = json.loads(db._config())["api_keys"]
        self.assertEqual([k["scopes"] for k in keys], [["read", "write", "admin"], ["read", "write"]])
        self.assertTrue(all("profiles" not in k for k in keys))

    def test_the_readiness_wait_is_an_option(self) -> None:
        srv = OliviaDbServer("bin")
        self.assertEqual(srv._ready_timeout, 20.0)
        self.assertEqual(OliviaDbServer("bin", ready_timeout=90)._ready_timeout, 90)

    def test_the_configuration_is_ephemeral_with_the_digest_of_the_key(self) -> None:
        srv = OliviaDbServer("bin", schema=SCHEMA)
        cfg = json.loads(srv._config())
        self.assertEqual((cfg["dir"], cfg["ephemeral"]), (":memory:", True))
        self.assertNotIn(srv.key, json.dumps(cfg))
        self.assertEqual(cfg["api_keys"][0]["principal"], "tester")
        self.assertEqual(json.loads(OliviaDbServer("bin", principal="p")._config())["api_keys"][0]["principal"], "p")

    @unittest.skipUnless(SERVER_BIN, "OLIVIADB_SERVER_BIN not set")
    def test_starts_in_the_given_range_answers_and_leaves_nothing_behind(self) -> None:
        with OliviaDbServer(
            name="olv-server-it", port_range=(21100, 21200), schema=SCHEMA, principal="sdk-agent"
        ) as srv:
            self.assertTrue(21100 <= srv.native_port <= 21200)  # both ends included
            directory = Path(srv.ca_file).parent
            self.assertTrue(directory.name.startswith("olv-server-it-"))
            with srv.http() as http:
                self.assertEqual(http.request("GET", "/v1/aggregates/Shelf?limit=10", None)["nodes"], [])
            with srv.connect() as native:
                native.get("/Shelf", {})
        self.assertFalse(directory.exists(), "the directory is removed at close")

    @unittest.skipUnless(SERVER_BIN, "OLIVIADB_SERVER_BIN not set")
    def test_connect_async_is_the_asyncio_native_client(self) -> None:
        import asyncio

        async def go() -> None:
            with OliviaDbServer(port_range=(21200, 21300), schema=SCHEMA, principal="sdk-agent") as srv:
                client = await srv.connect_async()
                try:
                    await client.get("/Shelf", {})
                finally:
                    await client.aclose()

        asyncio.run(go())


class Backfill(unittest.TestCase):
    """examples/backfill.py (the recipe of the core's design-pitfalls.md) on a server whose schema
    has the new field, with nodes that lack its value: every node copied once, a second run does
    nothing, and a node a writer changed between the read and the write (the check fails) is read
    again (OliviaDB/oliviadb#947)."""

    def test_copies_once_and_rereads_a_changed_node(self) -> None:
        import importlib.util

        cli = os.environ.get("OLIVIADB_CLI")
        if not cli or not SERVER_BIN:
            self.skipTest("OLIVIADB_CLI / OLIVIADB_SERVER_BIN not set")
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        v2 = Path(work.name) / "v2.olv"
        v2.write_text(
            SCHEMA.read_text()
            .replace("version 1", "version 2")
            .replace("  2 count: int32\n", "  2 count: int32\n  4 title: string(40)\n")
            .replace("fields(label, count)", "fields(label, count, title)")
        )
        gen = str(Path(work.name) / "gen")
        r = subprocess.run(
            [cli, "codegen", str(v2), "--lang", "python", "--profile", "sdk", "--api", "2", "--out", gen],
            capture_output=True,
            text=True,
        )
        self.assertEqual(r.returncode, 0, r.stderr)
        sys.path.insert(0, gen)
        self.addCleanup(sys.path.remove, gen)
        self.addCleanup(sys.modules.pop, "sdk_sdk_v2", None)
        spec = importlib.util.spec_from_file_location("backfill", SCHEMA.parents[1] / "examples" / "backfill.py")
        assert spec is not None and spec.loader is not None
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        mod.PAGE = 2  # three pages: the checkpoint is written after each
        with OliviaDbServer(SERVER_BIN, schema=v2, principal="sdk-agent") as srv, srv.http() as http:
            for i in range(5):
                body = {"fields": {"label": f"L{i}", "count": i, "title": ""}}
                self.assertEqual(http.request("POST", f"/v1/aggregates/Shelf/s{i}", body).get("replayed", False), False)

            class Writer(mod.Db):  # type: ignore[misc,name-defined]
                """Changes s1 after the page that holds it was read."""

                pages = 0

                def list(self, listing: Any) -> Any:
                    page = super().list(listing)
                    if self.pages == 0:
                        http.request("PATCH", "/v1/aggregates/Shelf/s1", {"fields": {"label": "changed"}})
                    self.pages += 1
                    return page

            mod.Db = Writer
            self.assertEqual(mod.backfill(http), 5)
            self.assertEqual(mod.backfill(http), 0)
            nodes = http.request("GET", "/v1/aggregates/Shelf?limit=10", None)["nodes"]
            want = [("L0", "L0"), ("changed", "changed"), ("L2", "L2"), ("L3", "L3"), ("L4", "L4")]
            self.assertEqual([(n["fields"]["label"], n["fields"]["title"]) for n in nodes], want)


if __name__ == "__main__":
    unittest.main()
