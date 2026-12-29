#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests for tools/check_api_docs.py."""

from __future__ import annotations

import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from check_api_docs import check_repo, main


class ApiDocsCheckTest(unittest.TestCase):
    def test_missing_docstrings_fail(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            (root / "mod.py").write_text(
                '"""Module doc."""\n'
                "\n"
                "def undocumented():\n"
                "    return 1\n"
                "\n"
                "class Thing:\n"
                '    """A thing."""\n'
                "    def bare(self):\n"
                "        return 2\n",
                encoding="utf-8",
            )
            res = check_repo(root)
            self.assertEqual(len(res.missing), 2)
            self.assertIn("mod.py:3: undocumented", res.missing)
            self.assertIn("mod.py:8: Thing.bare", res.missing)
            self.assertEqual(main(["--root", str(root), "--no-doctest"]), 1)

    def test_documented_hidden_and_overloads_pass(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            (root / "mod.py").write_text(
                '"""Module doc."""\n'
                "from typing import overload\n"
                "\n"
                '__all__ = ["Thing", "Hidden", "fn"]\n'
                "\n"
                "def not_exported():\n"
                "    return 0\n"
                "\n"
                "@overload\n"
                "def fn(x: int) -> int: ...\n"
                "\n"
                "def fn(x: object) -> object:\n"
                '    """Return ``x`` unchanged.\n'
                "\n"
                "    >>> fn(1)\n"
                "    1\n"
                '    """\n'
                "    return x\n"
                "\n"
                "class Thing:\n"
                '    """A documented class."""\n'
                "    @property\n"
                "    def value(self) -> int:\n"
                '        """Current value."""\n'
                "        return 1\n"
                "\n"
                "    @value.setter\n"
                "    def value(self, v: int) -> None:\n"
                "        pass\n"
                "\n"
                "class Hidden:\n"
                '    """Internal: hook for generated code."""\n'
                "    def detail(self) -> None:\n"
                "        pass\n",
                encoding="utf-8",
            )
            res = check_repo(root)
            self.assertEqual(res.missing, [])
            self.assertEqual(res.syntax_errors, [])
            self.assertEqual(res.hidden, ["mod.py: Hidden"])
            self.assertEqual(res.example_count, 1)
            self.assertEqual(main(["--root", str(root), "--no-doctest"]), 0)

    def test_bad_doctest_syntax_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            (root / "bad.py").write_text(
                '"""Module doc.\n\n>>> def broken(\n"""\n',
                encoding="utf-8",
            )
            res = check_repo(root)
            self.assertEqual(res.missing, [])
            self.assertEqual(len(res.syntax_errors), 1)
            self.assertEqual(main(["--root", str(root), "--no-doctest"]), 1)


if __name__ == "__main__":
    unittest.main()
