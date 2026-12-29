# SPDX-License-Identifier: Apache-2.0
"""Verifies every deprecated Python API emits a ``DeprecationWarning`` at the caller's file and line."""

from __future__ import annotations

import asyncio
import importlib.util
import inspect
import pathlib
import sys
import tempfile
import unittest
import warnings
from typing import Any, cast

from oliviadb import OliviaDbClient
from oliviadb.aio import AsyncDb
from oliviadb.dsl import Db, Twin
from oliviadb.testing import OliviaDbContainer, OliviaDbServer
from oliviadb.v2 import Attempt, RetryBudget, run_retry, run_retry_async


class _StubClient:
    def _post(self, path: str, body: dict[str, Any]) -> dict[str, Any]:
        return {"revision": 1, "version": 1}


class DeprecationWarningsTest(unittest.TestCase):
    def _assert_warns_here(self, fn: Any, needle: str) -> None:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            frame = inspect.currentframe()
            assert frame is not None
            call_line = frame.f_lineno + 1
            fn()
        deps = [w for w in caught if issubclass(w.category, DeprecationWarning)]
        self.assertEqual(len(deps), 1, f"expected 1 DeprecationWarning, got {deps!r}")
        self.assertIn(needle, str(deps[0].message))
        self.assertEqual(deps[0].filename, __file__)
        # `fn()` invokes the lambda defined by the caller; verify the caller file matches and test direct calls below.
        self.assertGreater(call_line, 0)

    def test_dsl_db_warns_at_caller_line(self) -> None:
        stub = cast(OliviaDbClient, _StubClient())
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            line = inspect.currentframe().f_lineno + 1  # type: ignore[union-attr]
            Db(stub)
        deps = [w for w in caught if issubclass(w.category, DeprecationWarning)]
        self.assertEqual(len(deps), 1, deps)
        self.assertIn("EntityDb", str(deps[0].message))
        self.assertIn("--api 2", str(deps[0].message))
        self.assertEqual((deps[0].filename, deps[0].lineno), (__file__, line))

    def test_aio_async_db_warns_at_caller_line(self) -> None:
        stub = cast(OliviaDbClient, _StubClient())
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            line = inspect.currentframe().f_lineno + 1  # type: ignore[union-attr]
            AsyncDb(stub)
        deps = [w for w in caught if issubclass(w.category, DeprecationWarning)]
        self.assertEqual(len(deps), 1, deps)
        self.assertIn("AsyncEntityDb", str(deps[0].message))
        self.assertIn("--api 2", str(deps[0].message))
        self.assertEqual((deps[0].filename, deps[0].lineno), (__file__, line))

    def test_twin_at_warns_at_caller_line(self) -> None:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            line = inspect.currentframe().f_lineno + 1  # type: ignore[union-attr]
            Twin(at=0)
        deps = [w for w in caught if issubclass(w.category, DeprecationWarning)]
        self.assertEqual(len(deps), 1, deps)
        self.assertIn("ord", str(deps[0].message))
        self.assertEqual((deps[0].filename, deps[0].lineno), (__file__, line))

    def test_state_put_expected_version_warns_at_caller_line(self) -> None:
        client = OliviaDbClient("http://127.0.0.1:1", api_key="k")

        def _fake_post(
            path: str, body: dict[str, Any], headers: dict[str, str] | None = None, resend: bool | None = None
        ) -> dict[str, Any]:
            return {"revision": 1, "version": 1}

        client._post = _fake_post  # type: ignore[method-assign]
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            line = inspect.currentframe().f_lineno + 1  # type: ignore[union-attr]
            client.state_put(["ns"], "k", {"a": 1}, expected_version=0)
        deps = [w for w in caught if issubclass(w.category, DeprecationWarning)]
        self.assertEqual(len(deps), 1, deps)
        self.assertIn("expected_revision", str(deps[0].message))
        self.assertEqual((deps[0].filename, deps[0].lineno), (__file__, line))

    def test_v2_run_retry_and_run_retry_async_warn_at_caller_line(self) -> None:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            line = inspect.currentframe().f_lineno + 1  # type: ignore[union-attr]
            self.assertEqual(run_retry("read", RetryBudget(), lambda _a: 42), 42)
        deps = [w for w in caught if issubclass(w.category, DeprecationWarning)]
        self.assertEqual(len(deps), 1, deps)
        self.assertIn("deprecated", str(deps[0].message).lower())
        self.assertEqual((deps[0].filename, deps[0].lineno), (__file__, line))

        async def _call() -> tuple[int, int]:
            async def _ok(_a: Attempt) -> int:
                return 7

            ln = inspect.currentframe().f_lineno + 1  # type: ignore[union-attr]
            res = await run_retry_async("read", RetryBudget(), _ok)
            return res, ln

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            res, line = asyncio.run(_call())
        self.assertEqual(res, 7)
        deps = [w for w in caught if issubclass(w.category, DeprecationWarning)]
        self.assertEqual(len(deps), 1, deps)
        self.assertIn("deprecated", str(deps[0].message).lower())
        self.assertEqual((deps[0].filename, deps[0].lineno), (__file__, line))

    def test_testing_profiles_warns_at_caller_line(self) -> None:
        ctr = OliviaDbContainer("oliviadb:test")
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            line = inspect.currentframe().f_lineno + 1  # type: ignore[union-attr]
            ctr.add_key("app", profiles=["read"])
        deps = [w for w in caught if issubclass(w.category, DeprecationWarning)]
        self.assertEqual(len(deps), 1, deps)
        self.assertIn("scopes=", str(deps[0].message))
        self.assertEqual((deps[0].filename, deps[0].lineno), (__file__, line))

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            line = inspect.currentframe().f_lineno + 1  # type: ignore[union-attr]
            OliviaDbServer(binary="/bin/true", profiles=["read"])
        deps = [w for w in caught if issubclass(w.category, DeprecationWarning)]
        self.assertEqual(len(deps), 1, deps)
        self.assertIn("scopes=", str(deps[0].message))
        self.assertEqual((deps[0].filename, deps[0].lineno), (__file__, line))

    def test_070_generated_api1_imports_and_runs_against_071(self) -> None:
        fixture = pathlib.Path(__file__).parent / "fixtures" / "compat_070_api1.py.txt"
        src = fixture.read_text(encoding="utf-8")
        with tempfile.TemporaryDirectory(prefix="olv-compat-070-") as td:
            pkg = pathlib.Path(td) / "compat_070_app"
            pkg.mkdir()
            init = pkg / "__init__.py"
            init.write_text(src, encoding="utf-8")
            spec = importlib.util.spec_from_file_location("compat_070_app", init)
            assert spec is not None and spec.loader is not None
            mod = importlib.util.module_from_spec(spec)
            sys.modules["compat_070_app"] = mod
            try:
                spec.loader.exec_module(mod)
                layout = mod._T_Note.layout
                store: dict[str, str] = {}

                class _FakeHttp(OliviaDbClient):
                    def __init__(self) -> None:
                        super().__init__("http://127.0.0.1:1", api_key="k")

                    def request(
                        self,
                        method: str,
                        path: str,
                        body: dict[str, Any] | None = None,
                        *,
                        headers: dict[str, str] | None = None,
                        timeout: float | None = None,
                    ) -> Any:
                        if method == "POST" and path.startswith("/v1/aggregates/Note/"):
                            key = path.removeprefix("/v1/aggregates/Note/")
                            store[key] = (body or {})["fields"]["body"]
                            return {"path": f"Note/{key}", "version": "1"}
                        if method == "GET" and path.startswith("/v1/aggregates/Note/"):
                            key = path.removeprefix("/v1/aggregates/Note/")
                            return {
                                "path": f"Note/{key}",
                                "type": "Note",
                                "key": {"id": key},
                                "fields": {"body": store[key]},
                                "layout": layout,
                                "version": "1",
                            }
                        if method == "GET" and path.startswith("/v1/aggregates/Note"):
                            return {
                                "nodes": [
                                    {
                                        "path": f"Note/{k}",
                                        "type": "Note",
                                        "key": {"id": k},
                                        "fields": {"body": v},
                                        "layout": layout,
                                    }
                                    for k, v in store.items()
                                ],
                                "next": None,
                                "version": "1",
                            }
                        raise AssertionError(f"unexpected {method} {path}")

                with warnings.catch_warnings(record=True) as caught:
                    warnings.simplefilter("always")
                    db = mod.Db(_FakeHttp())
                self.assertTrue(any(issubclass(w.category, DeprecationWarning) for w in caught), caught)
                db.insert(mod.Note.all(), mod.Note.New(id="n1", body="hello from 0.7.0"))
                got = db.get(mod.Note.key("n1"))
                self.assertEqual((got.id, got.body), ("n1", "hello from 0.7.0"))
                page = db.list(mod.Note.all())
                self.assertEqual([(n.id, n.body) for n in page.nodes], [("n1", "hello from 0.7.0")])
            finally:
                sys.modules.pop("compat_070_app", None)


if __name__ == "__main__":
    unittest.main()
