#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Run the framework adapters' tests against a running oliviadb-server.

    OLIVIADB_SERVER_URL=http://127.0.0.1:8080 OLIVIADB_API_KEY=... OLIVIADB_ADMIN_KEY=... \
        python3 adapters/run_tests.py [adapter ...] [--venvs DIR]

Python adapters get one virtual environment each (created once under --venvs, default
target-sdk/venvs), with the local oliviadb-client and the adapter installed with its pinned
framework versions; TypeScript adapters run with node --test after npm install; Java
adapters with mvn test after the local oliviadb-client is installed into ~/.m2.
Exit status: the number of adapters whose tests failed.
"""

import os
import pathlib
import re
import subprocess
import sys

HERE = pathlib.Path(__file__).resolve().parent
SDK = HERE.parent
PY = sorted(p.name for p in HERE.iterdir() if (p / "pyproject.toml").exists())
TS = sorted(p.name for p in HERE.iterdir() if (p / "package.json").exists())
JAVA = sorted(p.name for p in HERE.iterdir() if (p / "pom.xml").exists())


def run(cmd, cwd=None, env=None):
    print("+", " ".join(map(str, cmd)), flush=True)
    return subprocess.run(cmd, cwd=cwd, env=env).returncode


# Installing reaches the package index: not with the test server's CA as the only trusted one
# (tools/test-server.sh sets these for the clients under test).
INSTALL_ENV = {k: v for k, v in os.environ.items() if k not in ("SSL_CERT_FILE", "REQUESTS_CA_BUNDLE")}


def python(name, venvs):
    v = venvs / name
    py = v / "bin" / "python"
    meta = (HERE / name / "pyproject.toml").read_text()
    # [tool.oliviadb] python = "3.13": a framework that does not run on the default Python gets
    # that version through uv.
    want = re.search(r'\[tool\.oliviadb\][^\[]*?python\s*=\s*"([0-9.]+)"', meta, re.S)
    if not py.exists():
        cmd = (
            ["uv", "venv", "-q", "-p", want.group(1), str(v)]
            if want
            else [os.environ.get("OLIVIADB_PYTHON", sys.executable), "-m", "venv", str(v)]
        )
        if run(cmd, env=INSTALL_ENV):
            return 1
    extras = "[test]" if "optional-dependencies" in meta and "test =" in meta else ""
    pkgs = ["-e", str(SDK / "oliviadb-client"), "-e", f"{HERE / name}{extras}"]
    inst = ["uv", "pip", "install", "-q", "-p", str(py)] if want else [str(py), "-m", "pip", "install", "-q"]
    # An adapter with requirements-test.txt runs on exactly those versions (every hash
    # checked); the adapter and the client then go in without dependencies of their own.
    pinned = HERE / name / "requirements-test.txt"
    if pinned.exists():
        if run([*inst, "--require-hashes", "-r", str(pinned)], env=INSTALL_ENV):
            return 1
        pkgs = ["--no-deps", *pkgs]
    if run(inst + pkgs, env=INSTALL_ENV):
        return 1
    # An adapter whose standard tests are pytest classes (langchain-tests) says so in its pyproject.
    if "[tool.pytest.ini_options]" in meta:
        return run([str(py), "-m", "pytest", "tests", "-v"], cwd=HERE / name)
    return run([str(py), "-m", "unittest", "discover", "-s", "tests", "-v"], cwd=HERE / name)


def typescript(name):
    d = HERE / name
    if run(["npm", "install", "--no-audit", "--no-fund", "-s"], cwd=d, env=INSTALL_ENV):
        return 1
    return run(["npm", "test", "-s"], cwd=d)


def java(name):
    if run(["mvn", "-q", "-B", "install", "-DskipTests"], cwd=SDK / "oliviadb-client"):
        return 1
    return run(["mvn", "-q", "-B", "test"], cwd=HERE / name)


def main():
    args = sys.argv[1:]
    venvs = pathlib.Path("target-sdk/venvs")
    if "--venvs" in args:
        i = args.index("--venvs")
        venvs = pathlib.Path(args[i + 1])
        del args[i : i + 2]
    venvs = venvs.resolve()
    venvs.mkdir(parents=True, exist_ok=True)
    want = args or PY + TS + JAVA
    failed = []
    for name in want:
        if name in PY:
            rc = python(name, venvs)
        elif name in TS:
            rc = typescript(name)
        elif name in JAVA:
            rc = java(name)
        else:
            print(f"unknown adapter {name}")
            rc = 1
        print(f"== {name}: {'ok' if rc == 0 else 'FAILED'}", flush=True)
        if rc:
            failed.append(name)
    print("failed:", failed or "none")
    sys.exit(len(failed))


if __name__ == "__main__":
    main()
