#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Write the API reference page of the ``oliviadb`` package from its docstrings.

The names are those ``check_api_docs.py`` checks: the public modules of ``oliviadb-client`` with
their exported classes, functions, methods and properties.

Usage: python3 tools/build_api_reference.py OUTPUT.md
"""

from __future__ import annotations

import ast
import pathlib
import re
import sys

import check_api_docs as check

ROOT = pathlib.Path(__file__).resolve().parent.parent
SRC = ROOT / "oliviadb-client" / "src"

HEAD = """<!-- SPDX-License-Identifier: Apache-2.0 -->
# Python: API reference

Every public name of the `oliviadb` package, by module, made from its docstrings (`help()` shows the
same text). Start with the [guide](start.md); this page is for looking a name up. The DL/I packages
are in [DL/I by language](../../dli-api-by-language.md), the framework adapters on
[their pages](../../framework-adapters.md).
"""

Func = ast.FunctionDef | ast.AsyncFunctionDef


def prose(doc: str) -> str:
    """A docstring as Markdown: doctest runs become code blocks, HTML and link brackets are text."""
    out: list[str] = []
    code = fence = False
    doc = re.sub(r":(?:class|meth|func|attr|exc|data|mod|obj):`~?([^`]+)`", r"`\1`", doc)
    for line in doc.splitlines():
        if line.lstrip().startswith("```"):
            fence = not fence
            out.append(line.strip())
            continue
        if fence:
            out.append(line)
            continue
        if line.lstrip().startswith(">>>") and not code:
            code = True
            out += ["", "```pycon"]
        elif code and not line.strip():
            code = False
            out.append("```")
        if code:
            out.append(line.strip())
            continue
        parts = re.split(r"(``[^`]+``|`[^`]+`)", line)
        for i in range(0, len(parts), 2):
            parts[i] = parts[i].replace("&", "&amp;").replace("<", "&lt;").replace("[", "\\[")
        text = "".join(parts)
        out.append("\\" + text if text.startswith("#") else text)
    if code or fence:
        out.append("```")
    return "\n".join(out)


def signature(node: Func) -> str:
    a = node.args
    if a.posonlyargs + a.args and (a.posonlyargs + a.args)[0].arg in ("self", "cls"):
        (a.posonlyargs or a.args).pop(0)
    head = "async def " if isinstance(node, ast.AsyncFunctionDef) else "def "
    returns = f" -> {ast.unparse(node.returns)}" if node.returns else ""
    return f"{head}{node.name}({ast.unparse(a)}){returns}"


def decorators(node: Func) -> list[str]:
    return [ast.unparse(d).split("(")[0].rsplit(".", 1)[-1] for d in node.decorator_list]


def entry(level: str, name: str, code: str, doc: str) -> str:
    return f"{level} `{name}`\n\n```python\n{code}\n```\n\n{prose(doc)}\n"


def shown(doc: str | None) -> str | None:
    return doc if doc and doc.strip() and not check._is_hidden_doc(doc) else None


def module_page(path: pathlib.Path) -> tuple[str, int]:
    parts = path.relative_to(SRC).with_suffix("").parts
    module = ".".join(parts[:-1] if parts[-1] == "__init__" else parts)
    tree = ast.parse(path.read_text(encoding="utf-8"))
    doc = shown(ast.get_docstring(tree))
    if doc is None:
        return "", 0
    exported = check._extract_all(tree)
    out, count = [f"## Module `{module}`\n\n{prose(doc)}\n"], 1
    for node in tree.body:
        if not isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        if node.name.startswith("_") or (exported is not None and node.name not in exported):
            continue
        if not isinstance(node, ast.ClassDef):
            if check._is_overload(node) or (d := shown(ast.get_docstring(node))) is None:
                continue
            out.append(entry("###", f"{module}.{node.name}", signature(node), d))
            count += 1
            continue
        if (d := shown(ast.get_docstring(node))) is None:
            continue
        bases = f"({', '.join(ast.unparse(b) for b in node.bases)})" if node.bases else ""
        out.append(entry("###", f"{module}.{node.name}", f"class {node.name}{bases}", d))
        count += 1
        for item in node.body:
            if not isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)) or item.name.startswith("_"):
                continue
            if check._is_overload(item) or check._is_property_accessor(item):
                continue
            if (d := shown(ast.get_docstring(item))) is None:
                continue
            marks = decorators(item)
            if "property" in marks or "cached_property" in marks:
                kind = f": {ast.unparse(item.returns)}" if item.returns else ""
                code = f"{item.name}{kind}  # property"
            else:
                code = "".join(f"@{m}\n" for m in marks if m in ("classmethod", "staticmethod")) + signature(item)
            out.append(entry("####", f"{node.name}.{item.name}", code, d))
            count += 1
    return "\n".join(out), count


def main(argv: list[str]) -> int:
    if len(argv) != 1:
        print(__doc__, file=sys.stderr)
        return 2
    pages, total = [HEAD], 0
    for path in check.iter_public_files(ROOT):
        if path.is_relative_to(SRC):
            page, n = module_page(path)
            pages.append(page)
            total += n
    pathlib.Path(argv[0]).write_text("\n".join(p for p in pages if p).rstrip() + "\n", encoding="utf-8")
    # Every described name of these modules is on the page: the same walk the check counts.
    want = check.CheckResult()
    for path in check.iter_public_files(ROOT):
        if path.is_relative_to(SRC):
            check.check_file(path, str(path.relative_to(ROOT)), want)
    print(f"{total} names written, {want.described} described names in the package")
    return 0 if total == want.described else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
