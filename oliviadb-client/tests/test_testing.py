# SPDX-License-Identifier: Apache-2.0
"""oliviadb.testing: the container module. Needs Docker and OLIVIADB_IMAGE (an image of the core
server); skipped without."""

from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path

from oliviadb.testing import OliviaDbContainer, _der_to_p1363, ndjson_operations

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


@unittest.skipUnless(IMAGE, "OLIVIADB_IMAGE not set")
class Backfill(unittest.TestCase):
    """examples/backfill.py (the recipe of the core's design-pitfalls.md) on a server whose schema
    gained the field: every node copied once, a second run does nothing, a node the writer changed
    between the read and the write (check fails) is read again."""

    def test_copies_once_and_resumes(self) -> None:
        import importlib.util

        spec = importlib.util.spec_from_file_location("backfill", SCHEMA.parents[1] / "examples" / "backfill.py")
        assert spec is not None and spec.loader is not None
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        v1 = SCHEMA.read_text()
        v2 = (
            v1.replace("version 1", "version 2")
            .replace("  1 label: string(40)\n", "  1 label: string(40)\n  4 title: string(60)\n")
            .replace("fields(label, count)", "fields(label, count, title)")
        )
        with OliviaDbContainer(IMAGE, schema=SCHEMA, keys={"sdk-agent": {}}) as db:
            with db.connect("sdk-agent") as c:
                for i in range(5):
                    self.assertEqual(c.write("POST", f"Shelf/s{i}", {"fields": {"label": f"L{i}", "count": i}})[0], 201)
            v2_file = Path(tempfile.mkdtemp()) / "v2.olv"
            v2_file.write_text(v2)
            db.restart_with(v2_file)
            with db.http("sdk-agent") as h:
                mod.PAGE = 2  # three pages: the checkpoint is written after each
                self.assertEqual(mod.backfill(h), 5)
                self.assertEqual(mod.backfill(h), 0)
                nodes = h.request("GET", "/v1/aggregates/Shelf?limit=10", None)["nodes"]
                self.assertEqual(
                    [(n["fields"]["label"], n["fields"]["title"]) for n in nodes],
                    [(f"L{i}", f"L{i}") for i in range(5)],
                )


if __name__ == "__main__":
    unittest.main()
