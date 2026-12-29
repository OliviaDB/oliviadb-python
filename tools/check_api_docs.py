#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check that every exported Python name has a docstring and that docstring examples work.

Walks the public modules of ``oliviadb-client``, ``oliviadb-dli`` and ``adapters/*``:
  - every public module, exported class, exported function, and public method or property
    must carry a non-empty docstring (``@overload`` stubs and property setters/deleters are
    exempt; names marked with a leading ``Internal:`` note or ``:meta private:`` are treated
    as intentionally hidden from the API reference).
  - every ``>>>`` doctest snippet across all checked docstrings is syntax-checked.
  - with ``--doctest`` (enabled by default when checking the repository), pure modules'
    doctests are executed with ``doctest``.
  - ``--doctest-live``, ``--doctest-embedded`` and ``--doctest-dli`` execute the doctests
    that require a running server, the embedded engine library or the DL/I library.

Usage:
    python3 tools/check_api_docs.py [--root DIR] [--stats] [--no-doctest]
    python3 tools/check_api_docs.py --doctest-live
    python3 tools/check_api_docs.py --doctest-embedded
    python3 tools/check_api_docs.py --doctest-dli
"""

from __future__ import annotations

import argparse
import ast
import doctest
import importlib
import pathlib
import sys
from dataclasses import dataclass, field

ROOT = pathlib.Path(__file__).resolve().parent.parent

PURE_DOCTEST_MODULES = (
    "oliviadb.constraints",
    "oliviadb.dsl",
    "oliviadb.schema",
    "oliviadb.txnid",
    "oliviadb.v2",
)

LIVE_DOCTEST_MODULES = (
    "oliviadb",
    "oliviadb.aio",
    "oliviadb.model",
    "oliviadb.native",
    "oliviadb.native_async",
)


@dataclass
class CheckResult:
    """Aggregated findings from walking exported Python symbols."""

    total: int = 0
    described: int = 0
    hidden: list[str] = field(default_factory=list)
    missing: list[str] = field(default_factory=list)
    syntax_errors: list[str] = field(default_factory=list)
    example_count: int = 0


def _is_overload(node: ast.FunctionDef | ast.AsyncFunctionDef) -> bool:
    for dec in node.decorator_list:
        if isinstance(dec, ast.Name) and dec.id == "overload":
            return True
        if isinstance(dec, ast.Attribute) and dec.attr == "overload":
            return True
    return False


def _is_property_accessor(node: ast.FunctionDef | ast.AsyncFunctionDef) -> bool:
    return any(isinstance(dec, ast.Attribute) and dec.attr in ("setter", "deleter") for dec in node.decorator_list)


def _is_hidden_doc(doc: str) -> bool:
    first = doc.lstrip().splitlines()[0].strip() if doc.strip() else ""
    return first.lower().startswith("internal:") or ":meta private:" in doc


def _extract_all(tree: ast.Module) -> set[str] | None:
    for node in tree.body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if (
                    isinstance(target, ast.Name)
                    and target.id == "__all__"
                    and isinstance(node.value, (ast.List, ast.Tuple))
                ):
                    return {
                        elt.value
                        for elt in node.value.elts
                        if isinstance(elt, ast.Constant) and isinstance(elt.value, str)
                    }
    return None


def _check_doctest_syntax(doc: str, label: str, result: CheckResult) -> None:
    parser = doctest.DocTestParser()
    examples = parser.get_examples(doc, name=label)
    if not examples:
        return
    result.example_count += len(examples)
    for ex in examples:
        try:
            compile(ex.source, f"<{label}>", "single")
        except SyntaxError as exc:
            result.syntax_errors.append(f"{label}: doctest syntax error on line {ex.lineno}: {exc.msg}")


def check_file(path: pathlib.Path, rel: str, result: CheckResult) -> None:
    """Check one Python module file and record results into ``result``."""
    src = path.read_text(encoding="utf-8")
    tree = ast.parse(src, filename=str(path))
    all_names = _extract_all(tree)

    result.total += 1
    mod_doc = ast.get_docstring(tree)
    if not mod_doc or not mod_doc.strip():
        result.missing.append(f"{rel}:1: <module>")
    elif _is_hidden_doc(mod_doc):
        result.hidden.append(f"{rel}: <module>")
        return
    else:
        result.described += 1
        _check_doctest_syntax(mod_doc, f"{rel}:<module>", result)

    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            if node.name.startswith("_") or _is_overload(node):
                continue
            if all_names is not None and node.name not in all_names:
                continue
            result.total += 1
            doc = ast.get_docstring(node)
            label = f"{rel}:{node.lineno}: {node.name}"
            if not doc or not doc.strip():
                result.missing.append(label)
            elif _is_hidden_doc(doc):
                result.hidden.append(f"{rel}: {node.name}")
            else:
                result.described += 1
                _check_doctest_syntax(doc, label, result)
        elif isinstance(node, ast.ClassDef):
            if node.name.startswith("_"):
                continue
            if all_names is not None and node.name not in all_names:
                continue
            result.total += 1
            doc = ast.get_docstring(node)
            label = f"{rel}:{node.lineno}: {node.name}"
            if not doc or not doc.strip():
                result.missing.append(label)
            elif _is_hidden_doc(doc):
                result.hidden.append(f"{rel}: {node.name}")
                continue
            else:
                result.described += 1
                _check_doctest_syntax(doc, label, result)
            for item in node.body:
                if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    if item.name.startswith("_") or _is_overload(item) or _is_property_accessor(item):
                        continue
                    result.total += 1
                    mdoc = ast.get_docstring(item)
                    mlabel = f"{rel}:{item.lineno}: {node.name}.{item.name}"
                    if not mdoc or not mdoc.strip():
                        result.missing.append(mlabel)
                    elif _is_hidden_doc(mdoc):
                        result.hidden.append(f"{rel}: {node.name}.{item.name}")
                    else:
                        result.described += 1
                        _check_doctest_syntax(mdoc, mlabel, result)


def iter_public_files(root: pathlib.Path) -> list[pathlib.Path]:
    """Return all public Python source files across the packages in ``root``."""
    src_roots: list[pathlib.Path] = []
    for rel in ("oliviadb-client/src/oliviadb", "oliviadb-dli/src/oliviadb_dli"):
        p = root / rel
        if p.is_dir():
            src_roots.append(p)
    adapters_dir = root / "adapters"
    if adapters_dir.is_dir():
        for src in sorted(adapters_dir.glob("*/src/*")):
            if src.is_dir() and not src.name.startswith("_"):
                src_roots.append(src)
    # Single-package root fallback (used by unit tests with synthetic directories).
    if not src_roots:
        src_roots.append(root)

    files: list[pathlib.Path] = []
    for base in src_roots:
        for path in sorted(base.rglob("*.py")):
            parts = path.relative_to(base).parts
            if any(part.startswith("_") and part != "__init__.py" for part in parts):
                continue
            files.append(path)
    return files


def check_repo(root: pathlib.Path) -> CheckResult:
    """Walk all public modules under ``root`` and return the aggregated result."""
    result = CheckResult()
    for path in iter_public_files(root):
        rel = str(path.relative_to(root))
        check_file(path, rel, result)
    return result


def run_doctests(modules: tuple[str, ...], root: pathlib.Path, *, use_installed: bool = False) -> tuple[int, int]:
    """Run ``doctest`` on the named modules and return ``(failures, attempted)``."""
    if not use_installed:
        for rel in ("oliviadb-client/src", "oliviadb-dli/src"):
            p = str(root / rel)
            if pathlib.Path(p).is_dir() and p not in sys.path:
                sys.path.insert(0, p)

    total_fail = 0
    total_tried = 0
    for name in modules:
        mod = importlib.import_module(name)
        res = doctest.testmod(mod, optionflags=doctest.ELLIPSIS | doctest.NORMALIZE_WHITESPACE)
        total_fail += res.failed
        total_tried += res.attempted
    return total_fail, total_tried


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Check Python API docstrings and doctests.")
    parser.add_argument("--root", type=pathlib.Path, default=ROOT, help="Repository root to walk.")
    parser.add_argument("--stats", action="store_true", help="Print summary statistics.")
    parser.add_argument("--no-doctest", action="store_true", help="Skip executing pure-module doctests.")
    parser.add_argument("--doctest-live", action="store_true", help="Run doctests that need a live OliviaDB server.")
    parser.add_argument("--doctest-embedded", action="store_true", help="Run doctests for oliviadb.embedded.")
    parser.add_argument("--doctest-dli", action="store_true", help="Run doctests for oliviadb_dli.")
    args = parser.parse_args(argv)

    if args.doctest_live:
        fail, tried = run_doctests(LIVE_DOCTEST_MODULES, args.root)
        print(f"check_api_docs: live doctests: {tried} run, {fail} failed")
        return 1 if fail else 0
    if args.doctest_embedded:
        fail, tried = run_doctests(("oliviadb.embedded",), args.root, use_installed=True)
        print(f"check_api_docs: embedded doctests: {tried} run, {fail} failed")
        return 1 if fail else 0
    if args.doctest_dli:
        fail, tried = run_doctests(("oliviadb_dli",), args.root, use_installed=True)
        print(f"check_api_docs: dli doctests: {tried} run, {fail} failed")
        return 1 if fail else 0

    res = check_repo(args.root)
    for item in res.missing:
        print(f"missing docstring: {item}")
    for err in res.syntax_errors:
        print(f"invalid example: {err}")
    if args.stats or res.missing or res.syntax_errors:
        print(
            f"check_api_docs: {res.total} public names, {res.described} described, "
            f"{len(res.hidden)} hidden, {len(res.missing)} missing, "
            f"{res.example_count} doctest examples, {len(res.syntax_errors)} syntax errors"
        )
    if res.missing or res.syntax_errors:
        return 1

    if not args.no_doctest and (args.root / "oliviadb-client/src/oliviadb").is_dir():
        fail, tried = run_doctests(PURE_DOCTEST_MODULES, args.root)
        if args.stats or fail:
            print(f"check_api_docs: pure doctests: {tried} run, {fail} failed")
        if fail:
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
