#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Run the first example of each adapter README as written, after its own install line
(OliviaDB/oliviadb#1187).

    . tools/test-server.sh && python3 tools/readme_examples.py [adapter ...] [--keep]

For each adapter a new virtual environment gets exactly what the README's first ``pip install``
line names (the adapter and the client from this checkout instead of the index), then the
README's first Python block runs as a script. The only changes to the block are the server's
address; the CA file is put where the block names it. The model APIs are answered by
tools/stand_in_model.py, and the example sees no file and no variable of the person running it.
Exit status: the number of adapters that failed.
"""

import argparse
import os
import pathlib
import re
import shlex
import shutil
import subprocess
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parent.parent
ADAPTERS = sorted(p.parent.name for p in ROOT.glob("adapters/*/README.md") if (p.parent / "pyproject.toml").exists())


def first_block(text: str, language: str) -> str:
    found = re.search(rf"^```{language}\n(.*?)^```", text, re.M | re.S)
    if not found:
        raise SystemExit(f"no ```{language} block")
    return found[1]


def install_line(text: str) -> list[str]:
    """The arguments of the README's first ``pip install``."""
    for line in text.splitlines():
        if line.startswith("pip install "):
            return shlex.split(line, comments=True)[2:]
    raise SystemExit("no line that starts with `pip install`")


def local(name: str, args: list[str], tree: pathlib.Path) -> list[str]:
    """``args`` with the packages of this checkout taken from a copy of it in ``tree`` (building a
    package writes into its directory)."""
    skip = shutil.ignore_patterns("build", "*.egg-info", "__pycache__", ".*")
    for part in (f"adapters/{name}", "oliviadb-client"):
        shutil.copytree(ROOT / part, tree / part, ignore=skip)
    out = []
    package = re.search(r'^name\s*=\s*"([^"]+)"', (ROOT / "adapters" / name / "pyproject.toml").read_text(), re.M)
    assert package
    for a in args:
        base = re.match(r"[A-Za-z0-9_.-]+", a)
        if base and base[0] == package[1]:
            out.append(str(tree / "adapters" / name) + a[len(base[0]) :])
        else:
            out.append(a)
    return [*out, str(tree / "oliviadb-client")]


def run_one(name: str, work: pathlib.Path, model: str) -> bool:
    readme = (ROOT / "adapters" / name / "README.md").read_text()
    venv = work / "venv"
    python = venv / "bin" / "python"
    # A framework that does not run on the newest Python (see adapters/run_tests.py).
    meta = (ROOT / "adapters" / name / "pyproject.toml").read_text()
    want = re.search(r'\[tool\.oliviadb\][^\[]*?python\s*=\s*"([0-9.]+)"', meta, re.S)
    made = (
        ["uv", "venv", "-q", "--seed", "--python", want[1], str(venv)]
        if want
        else [sys.executable, "-m", "venv", str(venv)]
    )
    installed = {k: v for k, v in os.environ.items() if k not in ("SSL_CERT_FILE", "REQUESTS_CA_BUNDLE")}
    for command in (
        made,
        [str(python), "-m", "pip", "install", "-q", *local(name, install_line(readme), work / "tree")],
    ):
        if subprocess.run(command, env=installed).returncode:
            return False
    example = first_block(readme, "python").replace("https://localhost:8443", os.environ["OLIVIADB_SERVER_URL"])
    (work / "example.py").write_text(example)
    shutil.copy(os.environ["OLIVIADB_CA_FILE"], work / "oliviadb-ca.pem")
    (work / "src").mkdir()
    env = {
        "PATH": f"{venv / 'bin'}{os.pathsep}{os.environ['PATH']}",
        "HOME": str(work),
        "TMPDIR": str(work),
        "OLIVIADB_API_KEY": os.environ["OLIVIADB_API_KEY"],
        "OPENAI_BASE_URL": f"{model}/v1",
        "OPENAI_API_KEY": "stand-in",
        "ANTHROPIC_BASE_URL": model,
        "ANTHROPIC_API_KEY": "stand-in",
        "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1",
        "GOOGLE_GEMINI_BASE_URL": model,
        "GOOGLE_API_KEY": "stand-in",
        "ADK_MODEL": "gemini-2.5-flash",
        "CREWAI_DISABLE_TELEMETRY": "true",
        "OTEL_SDK_DISABLED": "true",
        # Memori's hosted fact extraction: the conversation does not leave the machine.
        "MEMORI_API_URL_BASE": model,
        "MEMORI_COLLECTOR_URL_BASE": model,
    }
    try:
        return subprocess.run([str(python), "example.py"], cwd=work, env=env, timeout=300).returncode == 0
    except subprocess.TimeoutExpired:
        print(f"{name}: the example did not end within 300 s")
        return False


def main() -> int:
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("adapter", nargs="*")
    args.add_argument("--keep", action="store_true", help="keep the working directories")
    opts = args.parse_args()
    stand_in = subprocess.Popen(
        [sys.executable, str(ROOT / "tools" / "stand_in_model.py")], stdout=subprocess.PIPE, text=True
    )
    failed = []
    try:
        assert stand_in.stdout
        model = stand_in.stdout.readline().strip()
        for name in opts.adapter or ADAPTERS:
            print(f"== {name}", flush=True)
            work = pathlib.Path(tempfile.mkdtemp(prefix=f"readme-{name}-"))
            ok = run_one(name, work, model)
            print(f"== {name}: {'ran' if ok else 'FAILED'}", flush=True)
            if not ok:
                failed.append(name)
            if opts.keep:
                print(work)
            else:
                shutil.rmtree(work, ignore_errors=True)
    finally:
        stand_in.terminate()
        stand_in.wait()
    print(f"ran {len(opts.adapter or ADAPTERS) - len(failed)}, failed {len(failed)}: {' '.join(failed)}")
    return len(failed)


if __name__ == "__main__":
    sys.exit(main())
